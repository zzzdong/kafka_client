//! Background reactor task that drives one broker socket and correlates
//! responses back to their callers.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, warn};

use super::handle::ConnectionHandle;
use super::versions::NegotiatedVersions;
use crate::error::{KafkaError, ProtocolFailureKind, Result};
use crate::wire::KafkaFramed;

// ---------------------------------------------------------------------------
// Commands sent from ConnectionHandle to ConnectionReactor
// ---------------------------------------------------------------------------

pub(super) enum Command {
    SendRequest {
        data: Bytes,
        correlation_id: i32,
        response_tx: oneshot::Sender<Result<Bytes>>,
    },
    /// Write a frame and acknowledge only the write, without registering a
    /// pending response. Used by `acks=0` produces, where the broker never
    /// sends a response.
    SendOnly {
        data: Bytes,
        done_tx: oneshot::Sender<Result<()>>,
    },
    Shutdown {
        done_tx: oneshot::Sender<()>,
    },
}

// ---------------------------------------------------------------------------
// ConnectionReactor — background task driving the TCP socket
// ---------------------------------------------------------------------------

struct ConnectionReactor {
    framed: KafkaFramed,
    cmd_rx: mpsc::UnboundedReceiver<Command>,
    pending: HashMap<i32, oneshot::Sender<Result<Bytes>>>,
}

impl ConnectionReactor {
    fn new(framed: KafkaFramed, cmd_rx: mpsc::UnboundedReceiver<Command>) -> Self {
        Self {
            framed,
            cmd_rx,
            pending: HashMap::new(),
        }
    }

    /// Run the reactor loop until shutdown or connection error.
    async fn run(&mut self) {
        loop {
            tokio::select! {
                cmd = self.cmd_rx.recv() => {
                    match cmd {
                        Some(Command::SendRequest { data, correlation_id, response_tx }) => {
                            match self.framed.send_frame(data).await {
                                Ok(()) => {
                                    self.pending.insert(correlation_id, response_tx);
                                }
                                Err(e) => {
                                    // The caller may already have timed out and dropped
                                    // its receiver; sending the error is best-effort.
                                    let _ = response_tx.send(Err(e));
                                    self.fail_pending(KafkaError::ConnectionClosed);
                                    return;
                                }
                            }
                        }
                        Some(Command::Shutdown { done_tx }) => {
                            debug!("ConnectionReactor received shutdown signal");
                            self.fail_pending(KafkaError::ConnectionClosed);
                            // `close()` may have been cancelled before awaiting; a
                            // dropped acknowledgement receiver is not an error.
                            let _ = done_tx.send(());
                            return;
                        }
                        Some(Command::SendOnly { data, done_tx }) => {
                            match self.framed.send_frame(data).await {
                                Ok(()) => {
                                    // The caller may already have timed out and dropped
                                    // its receiver; the write itself succeeded.
                                    let _ = done_tx.send(Ok(()));
                                }
                                Err(e) => {
                                    // Best-effort delivery of the write error; the caller
                                    // may have dropped its receiver after a timeout.
                                    let _ = done_tx.send(Err(e.clone()));
                                    self.fail_pending(KafkaError::ConnectionClosed);
                                    return;
                                }
                            }
                        }
                        None => {
                            // All senders dropped — exit
                            self.fail_pending(KafkaError::ConnectionClosed);
                            return;
                        }
                    }
                }
                frame = self.framed.recv_frame() => {
                    match frame {
                        Ok(data) => {
                            let Some(corr_id) = extract_correlation_id(&data) else {
                                warn!(
                                    "Received response frame too short to contain a correlation id ({} bytes), closing connection",
                                    data.len()
                                );
                                self.fail_pending(KafkaError::protocol_kind(
                                    ProtocolFailureKind::Framing,
                                    "response frame too short to contain a correlation id",
                                ));
                                return;
                            };
                            if let Some(tx) = self.pending.remove(&corr_id) {
                                // The waiter may have timed out and dropped its receiver;
                                // a dropped response is expected in that case.
                                let _ = tx.send(Ok(data));
                            } else {
                                debug!(
                                    "Dropping unmatched response corr_id={}, pending_count={}, data_len={}",
                                    corr_id,
                                    self.pending.len(),
                                    data.len(),
                                );
                            }
                        }
                        Err(e) => {
                            self.fail_pending(e);
                            return;
                        }
                    }
                }
            }
        }
    }

    fn fail_pending(&mut self, err: KafkaError) {
        for (_, tx) in self.pending.drain() {
            // Some waiters may have already timed out and dropped their
            // receivers; delivery is best-effort for the rest.
            let _ = tx.send(Err(err.clone()));
        }
    }
}

/// Spawn a reactor and return a handle to it.
pub(super) fn spawn_reactor(
    framed: KafkaFramed,
    negotiated: Arc<NegotiatedVersions>,
    client_id: Option<String>,
    request_timeout: Duration,
) -> ConnectionHandle {
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    let mut reactor = ConnectionReactor::new(framed, cmd_rx);
    tokio::spawn(async move {
        reactor.run().await;
    });
    ConnectionHandle::new(cmd_tx, negotiated, client_id, request_timeout)
}

/// Extract the correlation_id from a Kafka **response** frame.
///
/// The correlation_id is the first 4 bytes of the response data
/// (the frame length prefix has already been stripped by KafkaCodec).
///
/// Note the asymmetry with [`request_correlation_id`](super::handle::request_correlation_id):
/// response headers begin directly with the correlation ID, whereas request
/// headers are prefixed by `api_key` and `api_version`.
fn extract_correlation_id(data: &Bytes) -> Option<i32> {
    use bytes::Buf;
    if data.len() < 4 {
        return None;
    }
    Some((&data[..]).get_i32())
}

#[cfg(test)]
mod tests {
    use super::super::handle::request_correlation_id;
    use super::*;
    use crate::transport::NetworkStream;
    use crate::wire::{KafkaCodec, KafkaFrame};
    use bytes::{BufMut, BytesMut};
    use futures::{SinkExt, StreamExt};
    use std::io;
    use std::net::SocketAddr;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf};
    use tokio_util::codec::Framed;

    #[test]
    fn request_correlation_id_reads_bytes_4_to_8() {
        // api_key=3 (Metadata), api_version=12, correlation_id=0x0A0B0C0D
        let frame = Bytes::from_static(&[
            0x00, 0x03, // api_key
            0x00, 0x0C, // api_version
            0x0A, 0x0B, 0x0C, 0x0D, // correlation_id
            0xFF, 0xFF, // trailing payload
        ]);
        assert_eq!(request_correlation_id(&frame), Some(0x0A0B0C0D));
    }

    #[test]
    fn request_correlation_id_handles_negative_ids() {
        let frame = Bytes::from_static(&[
            0x00, 0x12, // api_key = 18 (ApiVersions)
            0x00, 0x03, // api_version
            0xFF, 0xFF, 0xFF, 0xFF, // correlation_id = -1
        ]);
        assert_eq!(request_correlation_id(&frame), Some(-1));
    }

    #[test]
    fn request_correlation_id_rejects_short_frames() {
        // 7 bytes: one short of a complete correlation ID.
        assert_eq!(
            request_correlation_id(&Bytes::from_static(&[0, 3, 0, 12, 0, 0, 0])),
            None
        );
        assert_eq!(request_correlation_id(&Bytes::new()), None);
    }

    /// Request and response headers put the correlation ID at different
    /// offsets; a mix-up silently misroutes responses.
    #[test]
    fn request_and_response_offsets_differ() {
        let request = Bytes::from_static(&[
            0x00, 0x03, // api_key
            0x00, 0x0C, // api_version
            0x00, 0x00, 0x00, 0x07, // correlation_id = 7
        ]);
        let response = Bytes::from_static(&[
            0x00, 0x00, 0x00, 0x07, // correlation_id = 7, no api_key/version
        ]);
        assert_eq!(request_correlation_id(&request), Some(7));
        assert_eq!(extract_correlation_id(&response), Some(7));
        // Reading a request with the response helper picks up api_key/version.
        assert_eq!(extract_correlation_id(&request), Some(0x0003_000C));
    }

    #[test]
    fn request_correlation_id_matches_encoded_frame() {
        // Guard against drift from the real encoder.
        use kafka_client_protocol::{MetadataRequest, Request};

        let correlation_id = 0x1234_5678;
        let encoded = MetadataRequest {
            topics: None,
            allow_auto_topic_creation: false,
            include_cluster_authorized_operations: false,
            include_topic_authorized_operations: false,
        }
        .encode_frame(12, correlation_id, Some("test-client".to_string()))
        .expect("encode should succeed");

        assert_eq!(request_correlation_id(&encoded), Some(correlation_id));
    }

    // --- send_request_frame (structured header + raw body) ---

    /// An in-memory [`NetworkStream`] backed by a `tokio` duplex channel.
    struct DuplexNetwork {
        inner: DuplexStream,
    }

    impl AsyncRead for DuplexNetwork {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Pin::new(&mut self.inner).poll_read(cx, buf)
        }
    }

    impl AsyncWrite for DuplexNetwork {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Pin::new(&mut self.inner).poll_write(cx, buf)
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.inner).poll_flush(cx)
        }

        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }

    impl NetworkStream for DuplexNetwork {
        fn peer_addr(&self) -> io::Result<SocketAddr> {
            Ok("127.0.0.1:9092".parse().unwrap())
        }

        fn local_addr(&self) -> io::Result<SocketAddr> {
            Ok("127.0.0.1:0".parse().unwrap())
        }

        fn is_secure(&self) -> bool {
            false
        }
    }

    /// Build a `ConnectionHandle` whose reactor is fed from the client end of a
    /// duplex channel; the test drives the server end directly.
    fn duplex_handle() -> (ConnectionHandle, DuplexStream) {
        duplex_handle_with_timeout(Duration::from_secs(5))
    }

    /// Like [`duplex_handle`], with a caller-chosen request timeout so the
    /// timeout paths can be exercised in milliseconds instead of seconds.
    fn duplex_handle_with_timeout(request_timeout: Duration) -> (ConnectionHandle, DuplexStream) {
        let (client, server) = tokio::io::duplex(64 * 1024);
        let framed = KafkaFramed::new(Framed::new(
            Box::new(DuplexNetwork { inner: client }),
            KafkaCodec::new(),
        ));
        let handle = spawn_reactor(
            framed,
            Arc::new(NegotiatedVersions::new()),
            None,
            request_timeout,
        );
        (handle, server)
    }

    /// A traditional (non-flexible) request header with the given correlation
    /// id, suitable for `send_request_frame`.
    fn traditional_header(correlation_id: i32) -> kafka_client_protocol::RequestHeader {
        kafka_client_protocol::RequestHeader::new_v1(
            3, // api_key = Metadata
            12,
            correlation_id,
            Some("test-client".to_string()),
        )
    }

    /// Broker-side helper: read one request frame and return its correlation
    /// id (bytes `[4..8]` of the request header).
    async fn read_request_correlation_id(framed: &mut Framed<DuplexStream, KafkaCodec>) -> i32 {
        let req = framed
            .next()
            .await
            .expect("request frame")
            .expect("no error");
        assert!(req.data.len() >= 8, "request too short for correlation id");
        i32::from_be_bytes([req.data[4], req.data[5], req.data[6], req.data[7]])
    }

    /// Broker-side helper: write a traditional response frame carrying
    /// `correlation_id` and `body`.
    async fn send_response(
        framed: &mut Framed<DuplexStream, KafkaCodec>,
        correlation_id: i32,
        body: Bytes,
    ) {
        let mut resp = BytesMut::with_capacity(4 + body.len());
        resp.put_i32(correlation_id);
        resp.extend_from_slice(&body);
        framed
            .send(KafkaFrame::new(resp.freeze()))
            .await
            .expect("send response");
        framed.flush().await.expect("flush response");
    }

    /// Broker-side helper: read one request frame, then write a response built
    /// from the request's correlation ID (bytes `[4..8]`) plus `body`. When
    /// `flexible` is set the response header carries an empty tagged-fields set.
    async fn broker_respond(server: DuplexStream, flexible: bool, body: Bytes) {
        let mut framed = Framed::new(server, KafkaCodec::new());
        let req = framed
            .next()
            .await
            .expect("request frame")
            .expect("no error");
        assert!(req.data.len() >= 8, "request too short for correlation id");
        let corr_id = i32::from_be_bytes([req.data[4], req.data[5], req.data[6], req.data[7]]);
        let mut resp = BytesMut::with_capacity(4 + body.len());
        resp.put_i32(corr_id);
        if flexible {
            resp.put_u8(0); // empty tagged-fields set (varint count = 0)
        }
        resp.extend_from_slice(&body);
        framed
            .send(KafkaFrame::new(resp.freeze()))
            .await
            .expect("send response");
        framed.flush().await.expect("flush response");
    }

    #[tokio::test]
    async fn send_request_frame_traditional_header_roundtrips() {
        let (handle, server) = duplex_handle();
        let body = Bytes::from_static(&[0xAA, 0xBB, 0xCC]);
        let broker = tokio::spawn(broker_respond(server, false, body.clone()));

        let header = kafka_client_protocol::RequestHeader::new_v1(
            3,          // api_key = Metadata
            12,         // api_version
            0x0A0B0C0D, // correlation_id
            Some("test-client".to_string()),
        );

        let (response_header, response_body) = handle
            .send_request_frame(header, body.clone())
            .await
            .expect("send_request_frame should succeed");

        assert_eq!(
            response_header.correlation_id(),
            0x0A0B0C0D,
            "traditional response must carry the request correlation id"
        );
        assert!(
            matches!(
                response_header,
                kafka_client_protocol::ResponseHeader::V0(_)
            ),
            "traditional header must decode to ResponseHeader::V0"
        );
        assert_eq!(response_body, body, "response body must round-trip");

        broker.await.expect("broker task");
    }

    #[tokio::test]
    async fn send_request_frame_flexible_header_roundtrips() {
        let (handle, server) = duplex_handle();
        let body = Bytes::from_static(&[0x01, 0x02, 0x03]);
        let broker = tokio::spawn(broker_respond(server, true, body.clone()));

        let header = kafka_client_protocol::RequestHeader::new_v2(
            3,           // api_key = Metadata
            12,          // api_version
            0x0102_0304, // correlation_id
            Some("test-client".to_string()),
        );

        let (response_header, response_body) = handle
            .send_request_frame(header, body.clone())
            .await
            .expect("send_request_frame should succeed");

        assert_eq!(
            response_header.correlation_id(),
            0x0102_0304,
            "flexible response must carry the request correlation id"
        );
        assert!(
            matches!(
                response_header,
                kafka_client_protocol::ResponseHeader::V1(_)
            ),
            "flexible header must decode to ResponseHeader::V1"
        );
        assert_eq!(response_body, body, "response body must round-trip");

        broker.await.expect("broker task");
    }

    #[tokio::test]
    async fn send_request_frame_concurrent_out_of_order() {
        // Two requests with distinct correlation IDs; the broker replies in
        // reverse order. Because the reactor matches by correlation ID, each
        // caller still receives the response for its own request.
        let (handle, server) = duplex_handle();
        let body = Bytes::from_static(&[0x99, 0x88]);

        let broker = tokio::spawn(async move {
            let mut framed = Framed::new(server, KafkaCodec::new());
            let req1 = framed
                .next()
                .await
                .expect("request frame")
                .expect("no error");
            let corr1 =
                i32::from_be_bytes([req1.data[4], req1.data[5], req1.data[6], req1.data[7]]);
            let req2 = framed
                .next()
                .await
                .expect("request frame")
                .expect("no error");
            let corr2 =
                i32::from_be_bytes([req2.data[4], req2.data[5], req2.data[6], req2.data[7]]);

            // Reply to the second request first (out-of-order).
            let mut r2 = BytesMut::new();
            r2.put_i32(corr2);
            framed
                .send(KafkaFrame::new(r2.freeze()))
                .await
                .expect("send response");
            framed.flush().await.expect("flush response");

            let mut r1 = BytesMut::new();
            r1.put_i32(corr1);
            framed
                .send(KafkaFrame::new(r1.freeze()))
                .await
                .expect("send response");
            framed.flush().await.expect("flush response");
        });

        let h1 = kafka_client_protocol::RequestHeader::new_v1(
            3,
            12,
            100,
            Some("test-client".to_string()),
        );
        let h2 = kafka_client_protocol::RequestHeader::new_v1(
            3,
            12,
            101,
            Some("test-client".to_string()),
        );

        // Poll both requests concurrently so they are dispatched to the broker
        // before either response is awaited; the reactor then routes each
        // response back by correlation ID regardless of arrival order.
        let f1 = handle.send_request_frame(h1, body.clone());
        let f2 = handle.send_request_frame(h2, body.clone());
        let (res1, res2) = tokio::join!(f1, f2);
        let (r1_header, _r1_body) = res1.expect("request 1");
        let (r2_header, _r2_body) = res2.expect("request 2");
        assert_eq!(
            r1_header.correlation_id(),
            100,
            "request 1 must get its own response (corr_id 100)"
        );
        assert_eq!(
            r2_header.correlation_id(),
            101,
            "request 2 must get its own response (corr_id 101)"
        );

        broker.await.expect("broker task");
    }

    // --- fault injection: silent broker / timeouts ---

    /// A broker that receives the request but never answers must make the
    /// caller fail with `RequestTimeout` instead of hanging forever. Both the
    /// structured (`send_request_frame`) and raw (`send_raw_frame`) entry
    /// points share the same reactor and timeout policy.
    #[tokio::test]
    async fn silent_broker_times_out_request_frame_and_raw_frame() {
        let timeout = Duration::from_millis(100);

        // --- structured header + body path ---
        let (handle, server) = duplex_handle_with_timeout(timeout);
        let mut framed = Framed::new(server, KafkaCodec::new());
        let err = tokio::time::timeout(
            Duration::from_secs(2),
            handle.send_request_frame(traditional_header(70), Bytes::from_static(&[0xAA])),
        )
        .await
        .expect("send_request_frame must not hang against a silent broker")
        .expect_err("a silent broker must not produce a response");
        assert!(
            matches!(err, KafkaError::RequestTimeout),
            "expected RequestTimeout, got {err:?}"
        );
        // The request did reach the broker; it was the response that never came.
        assert_eq!(
            read_request_correlation_id(&mut framed).await,
            70,
            "the timed-out request must still have been written to the broker"
        );
        drop(framed);
        drop(handle);

        // --- raw frame path ---
        let (handle, server) = duplex_handle_with_timeout(timeout);
        let mut framed = Framed::new(server, KafkaCodec::new());
        // Hand-built request: api_key=3, api_version=12, correlation_id=71.
        let raw = Bytes::from_static(&[
            0x00, 0x03, // api_key
            0x00, 0x0C, // api_version
            0x00, 0x00, 0x00, 0x47, // correlation_id = 71
            0xCA, 0xFE, // trailing payload
        ]);
        let err = tokio::time::timeout(Duration::from_secs(2), handle.send_raw_frame(raw))
            .await
            .expect("send_raw_frame must not hang against a silent broker")
            .expect_err("a silent broker must not produce a response");
        assert!(
            matches!(err, KafkaError::RequestTimeout),
            "expected RequestTimeout, got {err:?}"
        );
        assert_eq!(
            read_request_correlation_id(&mut framed).await,
            71,
            "the timed-out raw request must still have been written to the broker"
        );
    }

    // --- fault injection: truncated frame then disconnect ---

    /// A broker that writes a length prefix plus only part of the frame and
    /// then disconnects must fail the in-flight request with a transport error
    /// (not panic, not hang), and later requests must fail fast with
    /// `ConnectionClosed` because the reactor is gone.
    #[tokio::test]
    async fn half_frame_then_disconnect_fails_request_and_closes_connection() {
        let (handle, server) = duplex_handle();
        let broker = tokio::spawn(async move {
            let mut framed = Framed::new(server, KafkaCodec::new());
            let corr_id = read_request_correlation_id(&mut framed).await;

            // Promise a 16-byte frame, write the correlation id and two more
            // bytes (6 of 16), then close the socket.
            let mut raw = BytesMut::new();
            raw.put_i32(16);
            raw.put_i32(corr_id);
            raw.put_slice(&[0xDE, 0xAD]);
            let mut inner = framed.into_inner();
            inner.write_all(&raw).await.expect("write partial frame");
            inner.flush().await.expect("flush partial frame");
            drop(inner);
        });

        let err = tokio::time::timeout(
            Duration::from_secs(2),
            handle.send_request_frame(traditional_header(80), Bytes::new()),
        )
        .await
        .expect("a half frame must not hang the caller")
        .expect_err("a truncated frame must fail the in-flight request");
        assert!(
            matches!(err, KafkaError::Io { .. } | KafkaError::ConnectionClosed),
            "expected a transport error for a truncated frame, got {err:?}"
        );

        // The reactor has exited; a later request must fail immediately rather
        // than wait out the request timeout.
        let next = tokio::time::timeout(
            Duration::from_secs(2),
            handle.send_request_frame(traditional_header(81), Bytes::new()),
        )
        .await
        .expect("a request after the reactor exited must not hang")
        .expect_err("a request on a closed connection must fail");
        assert!(
            matches!(next, KafkaError::ConnectionClosed),
            "expected ConnectionClosed after reactor exit, got {next:?}"
        );

        broker.await.expect("broker task");
    }

    // --- fault injection: disconnect with multiple requests in flight ---

    /// When the broker disconnects while several requests are in flight, every
    /// pending caller must be resolved with an error — none may leak or hang.
    #[tokio::test]
    async fn broker_disconnect_fails_all_in_flight_requests() {
        let (handle, server) = duplex_handle();
        let broker = tokio::spawn(async move {
            let mut framed = Framed::new(server, KafkaCodec::new());
            // Read all three requests, then drop the socket without replying.
            for _ in 0..3 {
                let _ = read_request_correlation_id(&mut framed).await;
            }
        });

        let f1 = handle.send_request_frame(traditional_header(90), Bytes::new());
        let f2 = handle.send_request_frame(traditional_header(91), Bytes::new());
        let f3 = handle.send_request_frame(traditional_header(92), Bytes::new());
        let (r1, r2, r3) =
            tokio::time::timeout(Duration::from_secs(2), async { tokio::join!(f1, f2, f3) })
                .await
                .expect("all in-flight requests must resolve when the broker disconnects");

        for (index, result) in [r1, r2, r3].into_iter().enumerate() {
            let err = result.expect_err("in-flight request must fail on disconnect");
            assert!(
                matches!(err, KafkaError::ConnectionClosed | KafkaError::Io { .. }),
                "request {index}: expected a transport error, got {err:?}"
            );
        }

        broker.await.expect("broker task");

        // And the connection stays closed for later callers.
        let after = tokio::time::timeout(
            Duration::from_secs(2),
            handle.send_request_frame(traditional_header(93), Bytes::new()),
        )
        .await
        .expect("a request after disconnect must not hang")
        .expect_err("a request after disconnect must fail");
        assert!(
            matches!(after, KafkaError::ConnectionClosed),
            "expected ConnectionClosed, got {after:?}"
        );
    }

    // --- fault injection: wrong correlation ids ---

    /// A response whose correlation id matches no pending request must be
    /// dropped without disturbing the requests that are waiting; the valid
    /// responses still reach their own callers even when they arrive out of
    /// order and after the stray frame.
    #[tokio::test]
    async fn mismatched_correlation_id_response_is_dropped_without_affecting_others() {
        let (handle, server) = duplex_handle();
        let broker = tokio::spawn(async move {
            let mut framed = Framed::new(server, KafkaCodec::new());
            let c1 = read_request_correlation_id(&mut framed).await;
            let c2 = read_request_correlation_id(&mut framed).await;

            // A frame nobody asked for: must be discarded.
            send_response(&mut framed, 0x7FFF_0000, Bytes::from_static(&[0xEE])).await;
            // Then the real responses, deliberately out of order.
            send_response(&mut framed, c2, Bytes::from_static(&[0xBB])).await;
            send_response(&mut framed, c1, Bytes::from_static(&[0xAA])).await;
        });

        let f1 = handle.send_request_frame(traditional_header(200), Bytes::new());
        let f2 = handle.send_request_frame(traditional_header(201), Bytes::new());
        let (r1, r2) = tokio::time::timeout(Duration::from_secs(2), async { tokio::join!(f1, f2) })
            .await
            .expect("valid responses must not be blocked by a stray correlation id");

        let (h1, b1) = r1.expect("request 200 must still get its response");
        let (h2, b2) = r2.expect("request 201 must still get its response");
        assert_eq!(h1.correlation_id(), 200);
        assert_eq!(h2.correlation_id(), 201);
        assert_eq!(b1, Bytes::from_static(&[0xAA]));
        assert_eq!(b2, Bytes::from_static(&[0xBB]));

        broker.await.expect("broker task");
    }

    /// If the broker answers with the wrong correlation id and nothing else,
    /// the request must time out — the stray frame must never resolve the
    /// waiting caller with another request's payload.
    #[tokio::test]
    async fn wrong_correlation_id_response_does_not_resolve_the_request() {
        let (handle, server) = duplex_handle_with_timeout(Duration::from_millis(100));
        let broker = tokio::spawn(async move {
            let mut framed = Framed::new(server, KafkaCodec::new());
            let corr_id = read_request_correlation_id(&mut framed).await;
            send_response(
                &mut framed,
                corr_id.wrapping_add(1),
                Bytes::from_static(&[0x55]),
            )
            .await;
            // Hold the connection open so the only possible outcome is a
            // timeout, not a disconnect error.
            tokio::time::sleep(Duration::from_millis(300)).await;
        });

        let err = tokio::time::timeout(
            Duration::from_secs(2),
            handle.send_request_frame(traditional_header(300), Bytes::new()),
        )
        .await
        .expect("a wrong-correlation response must not hang the caller")
        .expect_err("a wrong-correlation response must not resolve the request");
        assert!(
            matches!(err, KafkaError::RequestTimeout),
            "expected RequestTimeout when only a mismatched response arrives, got {err:?}"
        );

        broker.await.expect("broker task");
    }
}
