use std::net::SocketAddr;

use ferrite_amqp_protocol::EngineConfig;
use tokio::net::{TcpListener, TcpStream, ToSocketAddrs};
use tokio_rustls::{TlsAcceptor, TlsConnector};

use crate::driver::spawn_driver;
use crate::error::TransportError;
use crate::handles::{ClientConnection, ServerConnection};
use crate::tls::parse_server_name;

/// Standard unencrypted AMQP 1.0 TCP port (`5672`).
pub const DEFAULT_AMQP_PORT: u16 = 5672;
/// Standard TLS-encrypted AMQP 1.0 TCP port (`5671`).
pub const DEFAULT_AMQPS_PORT: u16 = 5671;

/// Async AMQP 1.0 server listener supporting plain TCP (`5672`) and TLS (`5671`).
pub struct AmqpListener {
    listener: TcpListener,
    tls: Option<TlsAcceptor>,
}

impl AmqpListener {
    /// Binds a plain-TCP AMQP listener on `addr` (typically port `5672`).
    pub async fn bind(addr: impl ToSocketAddrs) -> Result<Self, TransportError> {
        let listener = TcpListener::bind(addr).await?;
        Ok(Self {
            listener,
            tls: None,
        })
    }

    /// Binds a TLS-enabled AMQP listener on `addr` (typically port `5671`).
    pub async fn bind_tls(
        addr: impl ToSocketAddrs,
        acceptor: TlsAcceptor,
    ) -> Result<Self, TransportError> {
        let listener = TcpListener::bind(addr).await?;
        Ok(Self {
            listener,
            tls: Some(acceptor),
        })
    }

    /// Returns the local socket address this listener is bound to.
    pub fn local_addr(&self) -> Result<SocketAddr, TransportError> {
        Ok(self.listener.local_addr()?)
    }

    /// Accepts an incoming connection, performs any TLS/SASL/Open handshake, and returns a [`ServerConnection`].
    pub async fn accept(&self, config: EngineConfig) -> Result<ServerConnection, TransportError> {
        let (tcp, _peer_addr) = self.listener.accept().await?;
        tcp.set_nodelay(true)?;

        let channels = if let Some(acceptor) = &self.tls {
            let tls_stream = acceptor.accept(tcp).await?;
            spawn_driver(tls_stream, config)
        } else {
            spawn_driver(tcp, config)
        };

        let info = channels
            .opened_rx
            .await
            .map_err(|_| TransportError::ConnectionClosed)??;
        Ok(ServerConnection::new(
            info,
            channels.cmd_tx,
            channels.incoming_sessions_rx,
            channels.clean_closed,
        ))
    }
}

/// Async AMQP 1.0 client connector supporting plain TCP and TLS.
pub struct AmqpClient;

impl AmqpClient {
    /// Connects over plain TCP to `addr` and completes the SASL + AMQP `Open` handshake.
    pub async fn connect(
        addr: impl ToSocketAddrs,
        config: EngineConfig,
    ) -> Result<ClientConnection, TransportError> {
        let tcp = TcpStream::connect(addr).await?;
        tcp.set_nodelay(true)?;

        let channels = spawn_driver(tcp, config);
        let info = channels
            .opened_rx
            .await
            .map_err(|_| TransportError::ConnectionClosed)??;
        Ok(ClientConnection::new(
            info,
            channels.cmd_tx,
            channels.incoming_sessions_rx,
            channels.clean_closed,
        ))
    }

    /// Connects over TLS to `addr` using `server_name` for SNI/verification and completes the handshake.
    pub async fn connect_tls(
        addr: impl ToSocketAddrs,
        server_name: &str,
        connector: &TlsConnector,
        config: EngineConfig,
    ) -> Result<ClientConnection, TransportError> {
        let tcp = TcpStream::connect(addr).await?;
        tcp.set_nodelay(true)?;
        let domain = parse_server_name(server_name)?;
        let tls_stream = connector.connect(domain, tcp).await?;

        let channels = spawn_driver(tls_stream, config);
        let info = channels
            .opened_rx
            .await
            .map_err(|_| TransportError::ConnectionClosed)??;
        Ok(ClientConnection::new(
            info,
            channels.cmd_tx,
            channels.incoming_sessions_rx,
            channels.clean_closed,
        ))
    }
}
