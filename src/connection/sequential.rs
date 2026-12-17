//! One-request-at-a-time connection used during handshake and authentication.

use std::sync::Arc;
use std::time::Duration;

use tracing::debug;

use super::ConnectionHandle;
use super::reactor::spawn_reactor;
use super::versions::NegotiatedVersions;
use crate::error::{KafkaError, Result};
use crate::wire::KafkaFramed;
use kafka_client_protocol::{Request, Response};

/// Sequential connection for the initialisation phase.
///
/// One request → one response. Used only during connection establishment
/// (version negotiation, SASL authentication). Not shared between tasks.
pub struct SequentialConnection {
    framed: KafkaFramed,
    client_id: Option<String>,
    negotiated: NegotiatedVersions,
    request_timeout: Duration,
}

impl SequentialConnection {
    pub fn new(framed: KafkaFramed, client_id: Option<String>, request_timeout: Duration) -> Self {
        SequentialConnection {
            framed,
            client_id,
            negotiated: NegotiatedVersions::new(),
            request_timeout,
        }
    }

    pub async fn send_request<Req, Resp>(&mut self, request: &Req) -> Result<Resp>
    where
        Req: Request,
        Resp: Response,
    {
        let api_key = request.api_key();
        // Before version negotiation has run (the `ApiVersions` round itself)
        // the map is empty, and v0 is the only wire format for those exchange
        // messages. Once negotiation succeeds, later requests (`SaslHandshake`,
        // `SaslAuthenticate`, ...) resolve through the negotiated map.
        let version = self.negotiated.get_version(api_key).unwrap_or(0);
        let correlation_id = rand::random();

        let request_data = request.encode_frame(version, correlation_id, self.client_id.clone())?;

        debug!(
            api_key = api_key,
            version = version,
            correlation_id = correlation_id,
            "sending sequential request"
        );

        self.framed.send_frame(request_data).await?;

        let frame = tokio::time::timeout(self.request_timeout, self.framed.recv_frame())
            .await
            .map_err(|_| KafkaError::RequestTimeout)??;

        debug!(response_len = frame.len(), "received sequential response");

        let (header, response) = Resp::decode_frame(frame, version)?;

        if header.correlation_id() != correlation_id {
            return Err(KafkaError::CorrelationIdMismatch {
                expected: correlation_id,
                actual: header.correlation_id(),
            });
        }

        Ok(response)
    }

    pub fn negotiated(&self) -> &NegotiatedVersions {
        &self.negotiated
    }

    pub fn set_negotiated(&mut self, negotiated: NegotiatedVersions) {
        self.negotiated = negotiated;
    }

    /// RFC 5929 `tls-server-end-point` channel binding data for this
    /// connection, if it is a TLS stream with a peer certificate.
    pub(crate) fn tls_server_end_point(&self) -> Option<Vec<u8>> {
        self.framed.tls_server_end_point()
    }

    /// Convert to a pipelining handle backed by a reactor task.
    pub fn into_pipeline(self) -> ConnectionHandle {
        spawn_reactor(
            self.framed,
            Arc::new(self.negotiated),
            self.client_id,
            self.request_timeout,
        )
    }

    /// Unwrap into the raw framed stream, discarding negotiated versions.
    ///
    /// Prefer [`into_framed_parts`](Self::into_framed_parts) unless the
    /// negotiated API versions are genuinely not needed — recovering them
    /// afterwards requires a second `ApiVersions` round-trip.
    pub fn into_framed(self) -> KafkaFramed {
        self.framed
    }

    /// Unwrap into the raw framed stream plus the negotiated API versions.
    ///
    /// See [`Builder::build_framed`](super::Builder::build_framed) for the
    /// intended proxy/relay use case and its important caveat about
    /// already-completed authentication.
    pub fn into_framed_parts(self) -> (KafkaFramed, NegotiatedVersions) {
        (self.framed, self.negotiated)
    }
}
