use ferrite_amqp_protocol::ProtocolError;
use thiserror::Error;

/// Errors returned by the async Tokio / TLS AMQP transport layer.
#[derive(Debug, Error)]
pub enum TransportError {
    /// Underlying I/O error on the socket or TLS stream.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// Protocol state machine or codec error.
    #[error("protocol error: {0}")]
    Protocol(#[from] ProtocolError),

    /// TLS configuration or handshake error.
    #[error("TLS error: {0}")]
    Tls(#[from] rustls::Error),

    /// DNS server name parsing error for TLS client connections.
    #[error("invalid TLS server name '{0}'")]
    InvalidServerName(String),

    /// Connection driver task closed unexpectedly.
    #[error("connection closed")]
    ConnectionClosed,

    /// Session or link handle was closed before the operation completed.
    #[error("handle closed")]
    HandleClosed,

    /// Remote peer rejected an attach request or closed the link with an error.
    #[error("remote link error: {0}")]
    RemoteError(String),

    /// Self-signed certificate generation error.
    #[cfg(feature = "self-signed")]
    #[error("certificate generation error: {0}")]
    CertGen(String),
}
