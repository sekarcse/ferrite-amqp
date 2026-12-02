use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use ferrite_amqp_protocol::{
    AmqpError, AmqpMessage, DeliveryState, Fields, LinkConfig, Role, Source, Target,
};
use tokio::sync::{mpsc, oneshot};

use crate::driver::{
    ConnectionInfo, DriverCommand, IncomingLinkInfo, ReceivedDelivery, SessionInit,
};
use crate::error::TransportError;

/// Async handle to an accepted server-side AMQP 1.0 connection.
pub struct ServerConnection {
    info: ConnectionInfo,
    cmd_tx: mpsc::Sender<DriverCommand>,
    incoming_sessions_rx: mpsc::Receiver<SessionInit>,
    clean_closed: Arc<AtomicBool>,
}

impl ServerConnection {
    pub(crate) fn new(
        info: ConnectionInfo,
        cmd_tx: mpsc::Sender<DriverCommand>,
        incoming_sessions_rx: mpsc::Receiver<SessionInit>,
        clean_closed: Arc<AtomicBool>,
    ) -> Self {
        Self {
            info,
            cmd_tx,
            incoming_sessions_rx,
            clean_closed,
        }
    }

    /// Returns the remote peer's AMQP container ID.
    pub fn peer_container_id(&self) -> &str {
        &self.info.container_id
    }

    /// Returns the hostname requested by the peer in `Open`, if any.
    pub fn peer_hostname(&self) -> Option<&str> {
        self.info.hostname.as_deref()
    }

    /// Waits for the next client-initiated session (`Begin`).
    ///
    /// Returns `Ok(None)` when the connection closes.
    pub async fn accept_session(&mut self) -> Result<Option<SessionHandle>, TransportError> {
        match self.incoming_sessions_rx.recv().await {
            Some(init) => Ok(Some(SessionHandle::new(
                init.channel,
                self.cmd_tx.clone(),
                init.incoming_links_rx,
            ))),
            None => Ok(None),
        }
    }

    /// Opens a new server-initiated session (`Begin`).
    pub async fn begin_session(&self) -> Result<SessionHandle, TransportError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(DriverCommand::BeginSession { reply })
            .await
            .map_err(|_| TransportError::ConnectionClosed)?;
        let init = rx.await.map_err(|_| TransportError::ConnectionClosed)??;
        Ok(SessionHandle::new(
            init.channel,
            self.cmd_tx.clone(),
            init.incoming_links_rx,
        ))
    }

    /// Gracefully closes the AMQP connection.
    pub async fn close(self, error: Option<AmqpError>) -> Result<(), TransportError> {
        close_connection(&self.cmd_tx, &self.clean_closed, error).await
    }
}

/// Async handle to a client-side AMQP 1.0 connection.
pub struct ClientConnection {
    info: ConnectionInfo,
    cmd_tx: mpsc::Sender<DriverCommand>,
    incoming_sessions_rx: mpsc::Receiver<SessionInit>,
    clean_closed: Arc<AtomicBool>,
}

impl ClientConnection {
    pub(crate) fn new(
        info: ConnectionInfo,
        cmd_tx: mpsc::Sender<DriverCommand>,
        incoming_sessions_rx: mpsc::Receiver<SessionInit>,
        clean_closed: Arc<AtomicBool>,
    ) -> Self {
        Self {
            info,
            cmd_tx,
            incoming_sessions_rx,
            clean_closed,
        }
    }

    /// Returns the remote broker's AMQP container ID.
    pub fn peer_container_id(&self) -> &str {
        &self.info.container_id
    }

    /// Begins a new AMQP session on this connection.
    pub async fn begin_session(&self) -> Result<SessionHandle, TransportError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(DriverCommand::BeginSession { reply })
            .await
            .map_err(|_| TransportError::ConnectionClosed)?;
        let init = rx.await.map_err(|_| TransportError::ConnectionClosed)??;
        Ok(SessionHandle::new(
            init.channel,
            self.cmd_tx.clone(),
            init.incoming_links_rx,
        ))
    }

    /// Waits for a peer-initiated session (`Begin`).
    pub async fn accept_session(&mut self) -> Result<Option<SessionHandle>, TransportError> {
        match self.incoming_sessions_rx.recv().await {
            Some(init) => Ok(Some(SessionHandle::new(
                init.channel,
                self.cmd_tx.clone(),
                init.incoming_links_rx,
            ))),
            None => Ok(None),
        }
    }

    /// Gracefully closes the AMQP connection.
    pub async fn close(self, error: Option<AmqpError>) -> Result<(), TransportError> {
        close_connection(&self.cmd_tx, &self.clean_closed, error).await
    }
}

async fn close_connection(
    cmd_tx: &mpsc::Sender<DriverCommand>,
    clean_closed: &AtomicBool,
    error: Option<AmqpError>,
) -> Result<(), TransportError> {
    if clean_closed.load(Ordering::Acquire) {
        return Ok(());
    }
    let (reply, rx) = oneshot::channel();
    if cmd_tx
        .send(DriverCommand::Close { error, reply })
        .await
        .is_err()
    {
        return if clean_closed.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(TransportError::ConnectionClosed)
        };
    }
    match rx.await {
        Ok(res) => res,
        Err(_) if clean_closed.load(Ordering::Acquire) => Ok(()),
        Err(_) => Err(TransportError::ConnectionClosed),
    }
}

/// Async handle to an active AMQP 1.0 session.
pub struct SessionHandle {
    channel: u16,
    cmd_tx: mpsc::Sender<DriverCommand>,
    incoming_links_rx: mpsc::Receiver<IncomingLinkInfo>,
}

impl SessionHandle {
    pub(crate) fn new(
        channel: u16,
        cmd_tx: mpsc::Sender<DriverCommand>,
        incoming_links_rx: mpsc::Receiver<IncomingLinkInfo>,
    ) -> Self {
        Self {
            channel,
            cmd_tx,
            incoming_links_rx,
        }
    }

    /// Returns the local channel ID of this session.
    pub fn channel(&self) -> u16 {
        self.channel
    }

    /// Waits for the next peer-initiated link `Attach` on this session.
    ///
    /// Returns `Ok(None)` when the session or connection closes.
    pub async fn accept_link(&mut self) -> Result<Option<IncomingLink>, TransportError> {
        match self.incoming_links_rx.recv().await {
            Some(info) => Ok(Some(IncomingLink {
                info,
                cmd_tx: self.cmd_tx.clone(),
            })),
            None => Ok(None),
        }
    }

    /// Initiates a new link `Attach` and waits for the peer's `Attach` response.
    pub async fn attach_link(&self, config: LinkConfig) -> Result<LinkHandle, TransportError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(DriverCommand::AttachLink {
                channel: self.channel,
                config: Box::new(config),
                reply,
            })
            .await
            .map_err(|_| TransportError::ConnectionClosed)?;
        let ready = rx.await.map_err(|_| TransportError::ConnectionClosed)??;
        Ok(LinkHandle {
            channel: ready.channel,
            handle: ready.handle,
            name: ready.name,
            role: ready.role,
            source: ready.source,
            target: ready.target,
            cmd_tx: self.cmd_tx.clone(),
            msg_rx: ready.msg_rx,
        })
    }

    /// Ends this session cleanly.
    pub async fn end(self, error: Option<AmqpError>) -> Result<(), TransportError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(DriverCommand::EndSession {
                channel: self.channel,
                error,
                reply,
            })
            .await
            .map_err(|_| TransportError::ConnectionClosed)?;
        rx.await.map_err(|_| TransportError::ConnectionClosed)?
    }
}

/// Pending peer-initiated link `Attach` awaiting acceptance or rejection by the application.
pub struct IncomingLink {
    info: IncomingLinkInfo,
    cmd_tx: mpsc::Sender<DriverCommand>,
}

impl IncomingLink {
    /// Returns the link name requested by the peer.
    pub fn name(&self) -> &str {
        &self.info.name
    }

    /// Returns the remote peer's role (`Sender` if peer sends to us, `Receiver` if peer reads from us).
    pub fn remote_role(&self) -> Role {
        self.info.remote_role
    }

    /// Returns our local link role (opposite of [`Self::remote_role`]).
    pub fn local_role(&self) -> Role {
        self.info.local_role
    }

    /// Returns the source terminus proposed by the peer.
    pub fn source(&self) -> Option<&Source> {
        self.info.source.as_ref()
    }

    /// Returns the target terminus proposed by the peer.
    pub fn target(&self) -> Option<&Target> {
        self.info.target.as_ref()
    }

    /// Returns the link properties proposed by the peer.
    pub fn properties(&self) -> Option<&Fields> {
        self.info.properties.as_ref()
    }

    /// Accepts the incoming link and returns an active [`LinkHandle`].
    pub async fn accept(
        self,
        source: Option<Source>,
        target: Option<Target>,
    ) -> Result<LinkHandle, TransportError> {
        let eff_source = source.clone().or_else(|| self.info.source.clone());
        let eff_target = target.clone().or_else(|| self.info.target.clone());
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(DriverCommand::AcceptLink {
                channel: self.info.channel,
                handle: self.info.handle,
                source,
                target,
                reply,
            })
            .await
            .map_err(|_| TransportError::ConnectionClosed)?;
        rx.await.map_err(|_| TransportError::ConnectionClosed)??;
        Ok(LinkHandle {
            channel: self.info.channel,
            handle: self.info.handle,
            name: self.info.name,
            role: self.info.local_role,
            source: eff_source,
            target: eff_target,
            cmd_tx: self.cmd_tx,
            msg_rx: self.info.msg_rx,
        })
    }

    /// Rejects the incoming link with an AMQP error by detaching it.
    pub async fn reject(self, error: AmqpError) -> Result<(), TransportError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(DriverCommand::DetachLink {
                channel: self.info.channel,
                handle: self.info.handle,
                closed: true,
                error: Some(error),
                reply,
            })
            .await
            .map_err(|_| TransportError::ConnectionClosed)?;
        rx.await.map_err(|_| TransportError::ConnectionClosed)?
    }
}

/// Async handle to an attached AMQP 1.0 sender or receiver link.
pub struct LinkHandle {
    channel: u16,
    handle: u32,
    name: String,
    role: Role,
    source: Option<Source>,
    target: Option<Target>,
    cmd_tx: mpsc::Sender<DriverCommand>,
    msg_rx: mpsc::Receiver<ReceivedDelivery>,
}

impl LinkHandle {
    /// Returns the session channel ID for this link.
    pub fn channel(&self) -> u16 {
        self.channel
    }

    /// Returns the local link handle ID.
    pub fn handle(&self) -> u32 {
        self.handle
    }

    /// Returns the link name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the local endpoint role of this link.
    pub fn role(&self) -> Role {
        self.role
    }

    /// Returns the link's source terminus.
    pub fn source(&self) -> Option<&Source> {
        self.source.as_ref()
    }

    /// Returns the link's target terminus.
    pub fn target(&self) -> Option<&Target> {
        self.target.as_ref()
    }

    /// Grants `credit` deliveries to the remote sender via a `Flow` performative.
    pub async fn grant_credit(&self, credit: u32) -> Result<(), TransportError> {
        self.send_flow(credit, false).await
    }

    /// Requests the remote sender to drain remaining `credit` via `Flow(drain=true)`.
    pub async fn drain(&self, credit: u32) -> Result<(), TransportError> {
        self.send_flow(credit, true).await
    }

    async fn send_flow(&self, credit: u32, drain: bool) -> Result<(), TransportError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(DriverCommand::GrantCredit {
                channel: self.channel,
                handle: self.handle,
                credit,
                drain,
                reply,
            })
            .await
            .map_err(|_| TransportError::ConnectionClosed)?;
        rx.await.map_err(|_| TransportError::ConnectionClosed)?
    }

    /// Receives the next incoming message delivery on this link.
    ///
    /// Returns `Ok(None)` when the link is detached or the connection closes.
    pub async fn recv(&mut self) -> Result<Option<Delivery>, TransportError> {
        match self.msg_rx.recv().await {
            Some(d) => Ok(Some(Delivery {
                channel: self.channel,
                delivery_id: d.delivery_id,
                delivery_tag: d.delivery_tag,
                settled: d.settled,
                message: d.message,
                cmd_tx: self.cmd_tx.clone(),
            })),
            None => Ok(None),
        }
    }

    /// Sends an AMQP message unsettled, waiting for link credit if needed and awaiting the peer's disposition.
    pub async fn send(&self, message: &AmqpMessage) -> Result<DeliveryState, TransportError> {
        self.send_with_options(message, None, false).await
    }

    /// Sends a pre-settled AMQP message, waiting for link credit if needed.
    pub async fn send_settled(&self, message: &AmqpMessage) -> Result<(), TransportError> {
        let _ = self.send_with_options(message, None, true).await?;
        Ok(())
    }

    /// Sends an AMQP message with explicit delivery tag and settlement flag.
    pub async fn send_with_options(
        &self,
        message: &AmqpMessage,
        delivery_tag: Option<Bytes>,
        settled: bool,
    ) -> Result<DeliveryState, TransportError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(DriverCommand::SendMessage {
                channel: self.channel,
                handle: self.handle,
                delivery_tag,
                message: message.clone(),
                settled,
                reply,
            })
            .await
            .map_err(|_| TransportError::ConnectionClosed)?;
        rx.await.map_err(|_| TransportError::ConnectionClosed)?
    }

    /// Detaches this link cleanly.
    pub async fn detach(self, closed: bool, error: Option<AmqpError>) -> Result<(), TransportError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(DriverCommand::DetachLink {
                channel: self.channel,
                handle: self.handle,
                closed,
                error,
                reply,
            })
            .await
            .map_err(|_| TransportError::ConnectionClosed)?;
        rx.await.map_err(|_| TransportError::ConnectionClosed)?
    }
}

/// An incoming AMQP message delivery awaiting settlement by the receiver.
pub struct Delivery {
    channel: u16,
    delivery_id: u32,
    delivery_tag: Option<Bytes>,
    settled: bool,
    message: AmqpMessage,
    cmd_tx: mpsc::Sender<DriverCommand>,
}

impl Delivery {
    /// Returns the session-scoped delivery ID.
    pub fn delivery_id(&self) -> u32 {
        self.delivery_id
    }

    /// Returns the link-scoped delivery tag, if provided.
    pub fn delivery_tag(&self) -> Option<&Bytes> {
        self.delivery_tag.as_ref()
    }

    /// Returns `true` if the sender already pre-settled this delivery.
    pub fn is_settled(&self) -> bool {
        self.settled
    }

    /// Returns a reference to the decoded [`AmqpMessage`].
    pub fn message(&self) -> &AmqpMessage {
        &self.message
    }

    /// Consumes this [`Delivery`] and returns the inner [`AmqpMessage`].
    pub fn into_message(self) -> AmqpMessage {
        self.message
    }

    /// Settles the delivery with [`DeliveryState::Accepted`].
    pub async fn accept(self) -> Result<(), TransportError> {
        self.settle(DeliveryState::Accepted).await
    }

    /// Settles the delivery with [`DeliveryState::Rejected`].
    pub async fn reject(self, error: Option<AmqpError>) -> Result<(), TransportError> {
        self.settle(DeliveryState::Rejected { error }).await
    }

    /// Settles the delivery with [`DeliveryState::Released`].
    pub async fn release(self) -> Result<(), TransportError> {
        self.settle(DeliveryState::Released).await
    }

    /// Settles the delivery with [`DeliveryState::Modified`].
    pub async fn modify(
        self,
        delivery_failed: bool,
        undeliverable_here: bool,
    ) -> Result<(), TransportError> {
        self.settle(DeliveryState::Modified {
            delivery_failed: Some(delivery_failed),
            undeliverable_here: Some(undeliverable_here),
            message_annotations: None,
        })
        .await
    }

    async fn settle(self, state: DeliveryState) -> Result<(), TransportError> {
        if self.settled {
            return Ok(());
        }
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(DriverCommand::Settle {
                channel: self.channel,
                delivery_id: self.delivery_id,
                state,
                reply,
            })
            .await
            .map_err(|_| TransportError::ConnectionClosed)?;
        rx.await.map_err(|_| TransportError::ConnectionClosed)?
    }
}
