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
    use tokio::io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf};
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
        let (client, server) = tokio::io::duplex(64 * 1024);
        let framed = KafkaFramed::new(Framed::new(
            Box::new(DuplexNetwork { inner: client }),
            KafkaCodec::new(),
        ));
        let handle = spawn_reactor(
            framed,
            Arc::new(NegotiatedVersions::new()),
            None,
            Duration::from_secs(5),
        );
        (handle, server)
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
}
