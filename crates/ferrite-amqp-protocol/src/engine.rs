use std::collections::HashMap;

use bytes::{Bytes, BytesMut};

use crate::error::ProtocolError;
use crate::frame::{Frame, FrameType, ProtocolHeader};
use crate::message::AmqpMessage;
use crate::performative::{
    AmqpError, Attach, Begin, Close, DeliveryState, Detach, Disposition, End, Fields, Flow, Open,
    Performative, ReceiverSettleMode, Role, SenderSettleMode, Source, Target, Transfer,
};
use crate::sasl::{
    SaslCode, SaslFrame, SaslInit, SaslMechanisms, SaslOutcome, decode_sasl_plain_response,
    encode_sasl_plain_response, sasl_mechanism,
};

const DEFAULT_MAX_FRAME_SIZE: u32 = 65_536;
const DEFAULT_CHANNEL_MAX: u16 = 255;
const DEFAULT_SESSION_WINDOW: u32 = 2048;

/// Role of a [`ConnectionEngine`] endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionRole {
    /// Initiates the TCP/AMQP connection.
    Client,
    /// Accepts an incoming TCP/AMQP connection.
    Server,
}

/// SASL configuration for a client [`ConnectionEngine`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SaslClientConfig {
    /// Skip SASL and start directly with `AMQP\x00\x01\x00\x00`.
    None,
    /// Authenticate with SASL `ANONYMOUS`.
    Anonymous,
    /// Authenticate with SASL `PLAIN`.
    Plain {
        /// Optional authorization identity (`authzid`).
        authzid: Option<String>,
        /// Authentication username (`authcid`).
        username: String,
        /// Authentication password.
        password: String,
    },
    /// Authenticate with SASL `MSSBCBS` (tokens sent later via `$cbs`).
    MssbCbs,
}

/// SASL policy for a server [`ConnectionEngine`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SaslServerPolicy {
    /// Do not use SASL; expect `AMQP\x00\x01\x00\x00` directly.
    Disabled,
    /// Require SASL negotiation before AMQP framing.
    Required {
        /// Supported SASL mechanisms advertised to clients.
        mechanisms: Vec<String>,
        /// Optional expected `(username, password)` pair for `PLAIN` auth; `None` accepts any valid `PLAIN` frame.
        plain_credentials: Option<(String, String)>,
    },
    /// Accept either SASL (`AMQP\x03`) or plain AMQP (`AMQP\x00`) headers.
    Optional {
        /// Supported SASL mechanisms advertised if the client selects SASL.
        mechanisms: Vec<String>,
        /// Optional expected `(username, password)` pair for `PLAIN` auth.
        plain_credentials: Option<(String, String)>,
    },
}

impl Default for SaslServerPolicy {
    fn default() -> Self {
        Self::Required {
            mechanisms: vec![
                sasl_mechanism::ANONYMOUS.to_owned(),
                sasl_mechanism::PLAIN.to_owned(),
                sasl_mechanism::MSSBCBS.to_owned(),
            ],
            plain_credentials: None,
        }
    }
}

/// Configuration for constructing a [`ConnectionEngine`].
#[derive(Debug, Clone)]
pub struct EngineConfig {
    /// Endpoint role (`Client` or `Server`).
    pub role: ConnectionRole,
    /// Local AMQP container identifier.
    pub container_id: String,
    /// Optional target hostname.
    pub hostname: Option<String>,
    /// Maximum frame size in bytes.
    pub max_frame_size: u32,
    /// Maximum session channel index.
    pub channel_max: u16,
    /// Optional idle timeout in milliseconds.
    pub idle_time_out: Option<u32>,
    /// Default incoming/outgoing session flow window.
    pub session_window: u32,
    /// Offered connection capabilities.
    pub offered_capabilities: Vec<String>,
    /// Desired connection capabilities.
    pub desired_capabilities: Vec<String>,
    /// Optional connection properties.
    pub properties: Option<Fields>,
    /// Client SASL configuration (used when `role == ConnectionRole::Client`).
    pub client_sasl: SaslClientConfig,
    /// Server SASL policy (used when `role == ConnectionRole::Server`).
    pub server_sasl: SaslServerPolicy,
}

impl EngineConfig {
    /// Creates a client configuration with sensible defaults.
    pub fn client(container_id: impl Into<String>) -> Self {
        Self {
            role: ConnectionRole::Client,
            container_id: container_id.into(),
            hostname: None,
            max_frame_size: DEFAULT_MAX_FRAME_SIZE,
            channel_max: DEFAULT_CHANNEL_MAX,
            idle_time_out: None,
            session_window: DEFAULT_SESSION_WINDOW,
            offered_capabilities: Vec::new(),
            desired_capabilities: Vec::new(),
            properties: None,
            client_sasl: SaslClientConfig::Anonymous,
            server_sasl: SaslServerPolicy::Disabled,
        }
    }

    /// Creates a server configuration with sensible defaults.
    pub fn server(container_id: impl Into<String>) -> Self {
        Self {
            role: ConnectionRole::Server,
            container_id: container_id.into(),
            hostname: None,
            max_frame_size: DEFAULT_MAX_FRAME_SIZE,
            channel_max: DEFAULT_CHANNEL_MAX,
            idle_time_out: None,
            session_window: DEFAULT_SESSION_WINDOW,
            offered_capabilities: Vec::new(),
            desired_capabilities: Vec::new(),
            properties: None,
            client_sasl: SaslClientConfig::None,
            server_sasl: SaslServerPolicy::default(),
        }
    }
}

/// Parameters for attaching a new link via [`ConnectionEngine::attach_link`].
#[derive(Debug, Clone)]
pub struct LinkConfig {
    /// Unique link name.
    pub name: String,
    /// Local link role (`Sender` or `Receiver`).
    pub role: Role,
    /// Source terminus.
    pub source: Option<Source>,
    /// Target terminus.
    pub target: Option<Target>,
    /// Sender settlement mode.
    pub snd_settle_mode: Option<SenderSettleMode>,
    /// Receiver settlement mode.
    pub rcv_settle_mode: Option<ReceiverSettleMode>,
    /// Initial delivery count (defaults to `0` for sender links).
    pub initial_delivery_count: Option<u32>,
    /// Maximum message size.
    pub max_message_size: Option<u64>,
    /// Offered capabilities.
    pub offered_capabilities: Vec<String>,
    /// Desired capabilities.
    pub desired_capabilities: Vec<String>,
    /// Link properties.
    pub properties: Option<Fields>,
}

impl LinkConfig {
    /// Creates a sender link configuration targeting `address`.
    pub fn sender(name: impl Into<String>, address: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            role: Role::Sender,
            source: Some(Source::default()),
            target: Some(Target::with_address(address)),
            snd_settle_mode: Some(SenderSettleMode::Mixed),
            rcv_settle_mode: Some(ReceiverSettleMode::First),
            initial_delivery_count: Some(0),
            max_message_size: None,
            offered_capabilities: Vec::new(),
            desired_capabilities: Vec::new(),
            properties: None,
        }
    }

    /// Creates a receiver link configuration sourcing from `address`.
    pub fn receiver(name: impl Into<String>, address: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            role: Role::Receiver,
            source: Some(Source::with_address(address)),
            target: Some(Target::default()),
            snd_settle_mode: Some(SenderSettleMode::Mixed),
            rcv_settle_mode: Some(ReceiverSettleMode::First),
            initial_delivery_count: None,
            max_message_size: None,
            offered_capabilities: Vec::new(),
            desired_capabilities: Vec::new(),
            properties: None,
        }
    }
}

/// High-level protocol events emitted by [`ConnectionEngine::feed_bytes`].
#[derive(Debug, Clone, PartialEq)]
pub enum ProtocolEvent {
    /// SASL handshake completed successfully.
    SaslAuthenticated {
        /// Negotiated SASL mechanism name.
        mechanism: String,
        /// Authenticated identity (e.g. username for `PLAIN`), if any.
        identity: Option<String>,
    },
    /// Connection `Open` negotiation completed.
    ConnectionOpened {
        /// Peer's AMQP container ID.
        container_id: String,
        /// Peer's hostname, if provided.
        hostname: Option<String>,
        /// Capabilities offered by the peer.
        offered_capabilities: Vec<String>,
        /// Capabilities desired by the peer.
        desired_capabilities: Vec<String>,
        /// Peer connection properties.
        properties: Option<Fields>,
    },
    /// A session `Begin` completed on `channel`.
    SessionBegun {
        /// Local session channel index.
        channel: u16,
        /// Remote peer's channel index.
        remote_channel: u16,
    },
    /// A link was attached or its peer `Attach` arrived.
    LinkAttached {
        /// Local session channel index.
        channel: u16,
        /// Local link handle.
        handle: u32,
        /// Link name.
        name: String,
        /// Remote peer's link role (on Server incoming attach) or local link's peer role.
        role: Role,
        /// Source terminus from the peer's `Attach`.
        source: Option<Source>,
        /// Target terminus from the peer's `Attach`.
        target: Option<Target>,
        /// Properties from the peer's `Attach`.
        properties: Option<Fields>,
    },
    /// A `Flow` performative updated session or link flow control state.
    FlowUpdated {
        /// Local session channel index.
        channel: u16,
        /// Local link handle if link-scoped.
        handle: Option<u32>,
        /// Effective link credit after applying the flow update.
        link_credit: Option<u32>,
        /// Available messages reported by sender.
        available: Option<u32>,
        /// Whether drain was requested.
        drain: bool,
    },
    /// A complete AMQP message arrived on a link.
    MessageReceived {
        /// Local session channel index.
        channel: u16,
        /// Local link handle.
        handle: u32,
        /// Delivery ID assigned by the sender.
        delivery_id: u32,
        /// Delivery tag bytes, if present.
        delivery_tag: Option<Bytes>,
        /// Whether the delivery was pre-settled by the sender.
        settled: bool,
        /// Decoded AMQP message.
        message: AmqpMessage,
    },
    /// A `Disposition` performative updated delivery settlement/outcome state.
    DispositionUpdated {
        /// Local session channel index.
        channel: u16,
        /// Role of the deliveries referenced by this disposition.
        role: Role,
        /// First delivery ID in range.
        first: u32,
        /// Last delivery ID in range, if specified.
        last: Option<u32>,
        /// Whether the deliveries are settled.
        settled: bool,
        /// Delivery outcome state.
        state: Option<DeliveryState>,
    },
    /// A link was detached by the peer.
    LinkDetached {
        /// Local session channel index.
        channel: u16,
        /// Local link handle.
        handle: u32,
        /// Whether the link was permanently closed.
        closed: bool,
        /// Optional error details.
        error: Option<AmqpError>,
    },
    /// A session ended.
    SessionEnded {
        /// Local session channel index.
        channel: u16,
        /// Optional error details.
        error: Option<AmqpError>,
    },
    /// The AMQP connection closed.
    ConnectionClosed {
        /// Optional error details.
        error: Option<AmqpError>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EnginePhase {
    AwaitingSaslHeader,
    SaslMechanismsSent,
    SaslAwaitingMechanisms,
    SaslAwaitingOutcome,
    AwaitingAmqpHeader,
    HeaderExchanged,
    OpenSent,
    Opened,
    CloseSent,
    Closed,
}

#[derive(Debug, Clone)]
struct LinkState {
    remote_handle: Option<u32>,
    name: String,
    local_role: Role,
    local_attached: bool,
    remote_attached: bool,
    local_detached: bool,
    source: Option<Source>,
    target: Option<Target>,
    delivery_count: u32,
    link_credit: u32,
    available: u32,
    drain: bool,
    in_flight_delivery_id: Option<u32>,
    in_flight_delivery_tag: Option<Bytes>,
    in_flight_settled: bool,
    in_flight_payload: BytesMut,
}

#[derive(Debug, Clone)]
struct SessionState {
    remote_channel: Option<u16>,
    local_begun: bool,
    remote_begun: bool,
    local_ended: bool,
    next_outgoing_id: u32,
    next_incoming_id: u32,
    incoming_window: u32,
    outgoing_window: u32,
    remote_incoming_window: u32,
    remote_outgoing_window: u32,
    next_delivery_id: u32,
    next_local_handle: u32,
    links: HashMap<u32, LinkState>,
    remote_to_local_handle: HashMap<u32, u32>,
    name_to_local_handle: HashMap<String, u32>,
}

impl SessionState {
    fn new(window: u32) -> Self {
        Self {
            remote_channel: None,
            local_begun: false,
            remote_begun: false,
            local_ended: false,
            next_outgoing_id: 0,
            next_incoming_id: 0,
            incoming_window: window,
            outgoing_window: window,
            remote_incoming_window: 0,
            remote_outgoing_window: 0,
            next_delivery_id: 0,
            next_local_handle: 0,
            links: HashMap::new(),
            remote_to_local_handle: HashMap::new(),
            name_to_local_handle: HashMap::new(),
        }
    }

    fn alloc_handle(&mut self) -> Result<u32, ProtocolError> {
        let start = self.next_local_handle;
        let mut h = start;
        loop {
            if !self.links.contains_key(&h) {
                self.next_local_handle = h.wrapping_add(1);
                return Ok(h);
            }
            h = h.wrapping_add(1);
            if h == start {
                return Err(ProtocolError::DuplicateHandle(h));
            }
        }
    }
}

/// Sans-I/O AMQP 1.0 protocol state machine for both client and server endpoints.
pub struct ConnectionEngine {
    config: EngineConfig,
    phase: EnginePhase,
    negotiated_max_frame_size: u32,
    negotiated_channel_max: u16,
    tx_buf: BytesMut,
    sessions: HashMap<u16, SessionState>,
    remote_to_local_channel: HashMap<u16, u16>,
    next_local_channel: u16,
    pending_sasl_mechanism: Option<String>,
    pending_sasl_identity: Option<String>,
}

impl ConnectionEngine {
    /// Creates a new [`ConnectionEngine`] and queues any initial client handshake bytes.
    pub fn new(config: EngineConfig) -> Self {
        let mut tx_buf = BytesMut::new();
        let max_frame_size = config.max_frame_size.max(512);
        let channel_max = config.channel_max;

        let phase = match config.role {
            ConnectionRole::Client => match &config.client_sasl {
                SaslClientConfig::None => {
                    ProtocolHeader::AMQP.encode(&mut tx_buf);
                    EnginePhase::AwaitingAmqpHeader
                }
                _ => {
                    ProtocolHeader::SASL.encode(&mut tx_buf);
                    EnginePhase::AwaitingSaslHeader
                }
            },
            ConnectionRole::Server => match &config.server_sasl {
                SaslServerPolicy::Disabled => EnginePhase::AwaitingAmqpHeader,
                SaslServerPolicy::Required { .. } | SaslServerPolicy::Optional { .. } => {
                    EnginePhase::AwaitingSaslHeader
                }
            },
        };

        Self {
            config,
            phase,
            negotiated_max_frame_size: max_frame_size,
            negotiated_channel_max: channel_max,
            tx_buf,
            sessions: HashMap::new(),
            remote_to_local_channel: HashMap::new(),
            next_local_channel: 0,
            pending_sasl_mechanism: None,
            pending_sasl_identity: None,
        }
    }

    /// Returns `true` if the AMQP `Open` handshake has completed and the connection is active.
    pub fn is_opened(&self) -> bool {
        self.phase == EnginePhase::Opened
    }

    /// Returns `true` if the connection has completed closing.
    pub fn is_closed(&self) -> bool {
        self.phase == EnginePhase::Closed
    }

    /// Returns the negotiated maximum frame size in bytes.
    pub fn max_frame_size(&self) -> u32 {
        self.negotiated_max_frame_size
    }

    /// Drains all pending outbound bytes into `out`.
    pub fn poll_transmit(&mut self, out: &mut BytesMut) {
        if !self.tx_buf.is_empty() {
            out.extend_from_slice(&self.tx_buf);
            self.tx_buf.clear();
        }
    }

    /// Returns `true` if there are outbound bytes waiting to be transmitted.
    pub fn has_pending_transmit(&self) -> bool {
        !self.tx_buf.is_empty()
    }

    /// Feeds incoming bytes from the socket into the engine, returning any emitted [`ProtocolEvent`]s.
    ///
    /// Consumes complete protocol headers and frames from `buf`, leaving any partial trailing frame
    /// buffered for the next call.
    pub fn feed_bytes(&mut self, buf: &mut BytesMut) -> Result<Vec<ProtocolEvent>, ProtocolError> {
        let mut events = Vec::new();

        loop {
            match self.phase {
                EnginePhase::AwaitingSaslHeader => {
                    let Some(hdr) = ProtocolHeader::try_decode(buf)? else {
                        break;
                    };
                    self.handle_initial_header(hdr)?;
                }
                EnginePhase::AwaitingAmqpHeader => {
                    let Some(hdr) = ProtocolHeader::try_decode(buf)? else {
                        break;
                    };
                    self.handle_amqp_header(hdr)?;
                }
                EnginePhase::SaslMechanismsSent | EnginePhase::SaslAwaitingMechanisms | EnginePhase::SaslAwaitingOutcome => {
                    let Some(frame) = Frame::try_decode(buf, self.negotiated_max_frame_size)? else {
                        break;
                    };
                    self.handle_sasl_frame(frame, &mut events)?;
                }
                EnginePhase::HeaderExchanged
                | EnginePhase::OpenSent
                | EnginePhase::Opened
                | EnginePhase::CloseSent => {
                    let Some(frame) = Frame::try_decode(buf, self.negotiated_max_frame_size)? else {
                        break;
                    };
                    self.handle_amqp_frame(frame, &mut events)?;
                }
                EnginePhase::Closed => {
                    break;
                }
            }
        }

        Ok(events)
    }

    /// Begins a new local session and returns its assigned local `channel` ID.
    pub fn begin_session(&mut self) -> Result<u16, ProtocolError> {
        if self.phase != EnginePhase::Opened {
            return Err(ProtocolError::InvalidStateTransition {
                state: format!("{:?}", self.phase),
                event: "begin_session".to_owned(),
            });
        }
        let channel = self.alloc_channel()?;
        let mut session = SessionState::new(self.config.session_window);
        session.local_begun = true;

        let begin = Performative::Begin(Begin {
            remote_channel: None,
            next_outgoing_id: session.next_outgoing_id,
            incoming_window: session.incoming_window,
            outgoing_window: session.outgoing_window,
            handle_max: None,
            offered_capabilities: Vec::new(),
            desired_capabilities: Vec::new(),
            properties: None,
        });
        self.enqueue_performative(channel, &begin)?;
        self.sessions.insert(channel, session);
        Ok(channel)
    }

    /// Attaches a new local link on `channel` and returns its assigned local `handle`.
    pub fn attach_link(&mut self, channel: u16, cfg: LinkConfig) -> Result<u32, ProtocolError> {
        let session = self
            .sessions
            .get_mut(&channel)
            .ok_or(ProtocolError::UnknownChannel(channel))?;
        if session.name_to_local_handle.contains_key(&cfg.name) {
            return Err(ProtocolError::DuplicateLinkName(cfg.name));
        }
        let handle = session.alloc_handle()?;
        let initial_delivery_count = if cfg.role == Role::Sender {
            Some(cfg.initial_delivery_count.unwrap_or(0))
        } else {
            cfg.initial_delivery_count
        };

        let link = LinkState {
            remote_handle: None,
            name: cfg.name.clone(),
            local_role: cfg.role,
            local_attached: true,
            remote_attached: false,
            local_detached: false,
            source: cfg.source.clone(),
            target: cfg.target.clone(),
            delivery_count: initial_delivery_count.unwrap_or(0),
            link_credit: 0,
            available: 0,
            drain: false,
            in_flight_delivery_id: None,
            in_flight_delivery_tag: None,
            in_flight_settled: false,
            in_flight_payload: BytesMut::new(),
        };
        session.name_to_local_handle.insert(cfg.name.clone(), handle);
        session.links.insert(handle, link);

        let attach = Performative::Attach(Box::new(Attach {
            name: cfg.name,
            handle,
            role: cfg.role,
            snd_settle_mode: cfg.snd_settle_mode,
            rcv_settle_mode: cfg.rcv_settle_mode,
            source: cfg.source,
            target: cfg.target,
            unsettled: None,
            incomplete_unsettled: None,
            initial_delivery_count,
            max_message_size: cfg.max_message_size,
            offered_capabilities: cfg.offered_capabilities,
            desired_capabilities: cfg.desired_capabilities,
            properties: cfg.properties,
        }));
        self.enqueue_performative(channel, &attach)?;
        Ok(handle)
    }

    /// Accepts an incoming remote link on `channel`/`handle` by sending the complementary `Attach`.
    pub fn accept_link(
        &mut self,
        channel: u16,
        handle: u32,
        source: Option<Source>,
        target: Option<Target>,
    ) -> Result<(), ProtocolError> {
        let session = self
            .sessions
            .get_mut(&channel)
            .ok_or(ProtocolError::UnknownChannel(channel))?;
        let link = session
            .links
            .get_mut(&handle)
            .ok_or(ProtocolError::UnknownHandle(handle))?;

        let eff_source = source.or_else(|| link.source.clone());
        let eff_target = target.or_else(|| link.target.clone());
        link.source = eff_source.clone();
        link.target = eff_target.clone();
        link.local_attached = true;

        let initial_delivery_count = if link.local_role == Role::Sender {
            Some(link.delivery_count)
        } else {
            None
        };

        let attach = Performative::Attach(Box::new(Attach {
            name: link.name.clone(),
            handle,
            role: link.local_role,
            snd_settle_mode: Some(SenderSettleMode::Mixed),
            rcv_settle_mode: Some(ReceiverSettleMode::First),
            source: eff_source,
            target: eff_target,
            unsettled: None,
            incomplete_unsettled: None,
            initial_delivery_count,
            max_message_size: None,
            offered_capabilities: Vec::new(),
            desired_capabilities: Vec::new(),
            properties: None,
        }));
        self.enqueue_performative(channel, &attach)
    }

    /// Grants or updates link credit via an outbound `Flow` performative.
    pub fn send_flow(
        &mut self,
        channel: u16,
        handle: u32,
        link_credit: u32,
        drain: bool,
    ) -> Result<(), ProtocolError> {
        let session = self
            .sessions
            .get_mut(&channel)
            .ok_or(ProtocolError::UnknownChannel(channel))?;
        let link = session
            .links
            .get_mut(&handle)
            .ok_or(ProtocolError::UnknownHandle(handle))?;
        link.link_credit = link_credit;
        link.drain = drain;

        let flow = Performative::Flow(Flow {
            next_incoming_id: Some(session.next_incoming_id),
            incoming_window: session.incoming_window,
            next_outgoing_id: session.next_outgoing_id,
            outgoing_window: session.outgoing_window,
            handle: Some(handle),
            delivery_count: Some(link.delivery_count),
            link_credit: Some(link_credit),
            available: Some(link.available),
            drain: Some(drain),
            echo: Some(false),
            properties: None,
        });
        self.enqueue_performative(channel, &flow)
    }

    /// Sends an AMQP message on a local `Sender` link, splitting into multiple `Transfer` frames if needed.
    ///
    /// Returns the assigned session `delivery_id`.
    pub fn send_message(
        &mut self,
        channel: u16,
        handle: u32,
        delivery_tag: Option<Bytes>,
        message: &AmqpMessage,
        settled: bool,
    ) -> Result<u32, ProtocolError> {
        let raw = message.to_bytes()?;
        let max_payload = (self.negotiated_max_frame_size as usize).saturating_sub(128).max(256);
        let chunk_count = raw.len().div_ceil(max_payload).max(1);

        let session = self
            .sessions
            .get_mut(&channel)
            .ok_or(ProtocolError::UnknownChannel(channel))?;
        if session.remote_incoming_window < chunk_count as u32 {
            return Err(ProtocolError::SessionWindowExceeded { channel });
        }
        let link = session
            .links
            .get_mut(&handle)
            .ok_or(ProtocolError::UnknownHandle(handle))?;
        if link.local_role != Role::Sender {
            return Err(ProtocolError::InvalidStateTransition {
                state: "ReceiverLink".to_owned(),
                event: "send_message".to_owned(),
            });
        }
        if link.link_credit == 0 {
            return Err(ProtocolError::InsufficientCredit { handle });
        }

        let delivery_id = session.next_delivery_id;
        session.next_delivery_id = session.next_delivery_id.wrapping_add(1);
        link.link_credit -= 1;
        link.delivery_count = link.delivery_count.wrapping_add(1);

        let mut frames_to_queue = Vec::with_capacity(chunk_count);
        for idx in 0..chunk_count {
            let start = idx * max_payload;
            let end = ((idx + 1) * max_payload).min(raw.len());
            let slice = if raw.is_empty() { &[][..] } else { &raw[start..end] };
            let is_first = idx == 0;
            let is_last = idx + 1 == chunk_count;

            let transfer = Transfer {
                handle,
                delivery_id: is_first.then_some(delivery_id),
                delivery_tag: if is_first {
                    Some(
                        delivery_tag
                            .clone()
                            .unwrap_or_else(|| Bytes::copy_from_slice(&delivery_id.to_be_bytes())),
                    )
                } else {
                    None
                },
                message_format: is_first.then_some(0),
                settled: is_first.then_some(settled),
                more: Some(!is_last),
                rcv_settle_mode: None,
                state: None,
                resume: None,
                aborted: None,
                batchable: None,
            };
            session.next_outgoing_id = session.next_outgoing_id.wrapping_add(1);
            session.remote_incoming_window = session.remote_incoming_window.saturating_sub(1);
            frames_to_queue.push((transfer, slice));
        }

        for (transfer, slice) in frames_to_queue {
            let mut body = BytesMut::new();
            Performative::encode_transfer(&transfer, slice, &mut body)?;
            Frame::amqp(channel, body.freeze()).encode(&mut self.tx_buf)?;
        }

        Ok(delivery_id)
    }

    /// Sends a `Disposition` performative to settle or update deliveries on `channel`.
    pub fn send_disposition(
        &mut self,
        channel: u16,
        role: Role,
        first: u32,
        last: Option<u32>,
        settled: bool,
        state: Option<DeliveryState>,
    ) -> Result<(), ProtocolError> {
        if !self.sessions.contains_key(&channel) {
            return Err(ProtocolError::UnknownChannel(channel));
        }
        let disp = Performative::Disposition(Disposition {
            role,
            first,
            last,
            settled: Some(settled),
            state,
            batchable: None,
        });
        self.enqueue_performative(channel, &disp)
    }

    /// Detaches a link on `channel`/`handle`.
    pub fn detach_link(
        &mut self,
        channel: u16,
        handle: u32,
        closed: bool,
        error: Option<AmqpError>,
    ) -> Result<(), ProtocolError> {
        let session = self
            .sessions
            .get_mut(&channel)
            .ok_or(ProtocolError::UnknownChannel(channel))?;
        let link = session
            .links
            .get_mut(&handle)
            .ok_or(ProtocolError::UnknownHandle(handle))?;
        link.local_detached = true;
        let detach = Performative::Detach(Detach {
            handle,
            closed: Some(closed),
            error,
        });
        self.enqueue_performative(channel, &detach)
    }

    /// Ends a session on `channel`.
    pub fn end_session(&mut self, channel: u16, error: Option<AmqpError>) -> Result<(), ProtocolError> {
        let session = self
            .sessions
            .get_mut(&channel)
            .ok_or(ProtocolError::UnknownChannel(channel))?;
        session.local_ended = true;
        let end = Performative::End(End { error });
        self.enqueue_performative(channel, &end)
    }

    /// Initiates graceful connection closure by sending `Close`.
    pub fn close(&mut self, error: Option<AmqpError>) -> Result<(), ProtocolError> {
        if matches!(self.phase, EnginePhase::CloseSent | EnginePhase::Closed) {
            return Ok(());
        }
        let close = Performative::Close(Close { error });
        self.enqueue_performative(0, &close)?;
        self.phase = EnginePhase::CloseSent;
        Ok(())
    }

    fn handle_initial_header(&mut self, hdr: ProtocolHeader) -> Result<(), ProtocolError> {
        match self.config.role {
            ConnectionRole::Client => {
                if hdr != ProtocolHeader::SASL {
                    return Err(ProtocolError::UnsupportedProtocolId {
                        expected: 0x03,
                        actual: hdr.protocol_id,
                    });
                }
                self.phase = EnginePhase::SaslAwaitingMechanisms;
                Ok(())
            }
            ConnectionRole::Server => {
                if hdr == ProtocolHeader::SASL {
                    let mechanisms = match &self.config.server_sasl {
                        SaslServerPolicy::Required { mechanisms, .. }
                        | SaslServerPolicy::Optional { mechanisms, .. } => mechanisms.clone(),
                        SaslServerPolicy::Disabled => {
                            return Err(ProtocolError::UnsupportedProtocolId {
                                expected: 0x00,
                                actual: hdr.protocol_id,
                            });
                        }
                    };
                    ProtocolHeader::SASL.encode(&mut self.tx_buf);
                    let mechs = SaslFrame::Mechanisms(SaslMechanisms {
                        sasl_server_mechanisms: mechanisms,
                    });
                    let mut payload = BytesMut::new();
                    mechs.encode(&mut payload)?;
                    Frame::sasl(payload.freeze()).encode(&mut self.tx_buf)?;
                    self.phase = EnginePhase::SaslMechanismsSent;
                    Ok(())
                } else if hdr == ProtocolHeader::AMQP
                    && matches!(self.config.server_sasl, SaslServerPolicy::Optional { .. })
                {
                    ProtocolHeader::AMQP.encode(&mut self.tx_buf);
                    self.phase = EnginePhase::HeaderExchanged;
                    Ok(())
                } else {
                    Err(ProtocolError::UnsupportedProtocolId {
                        expected: 0x03,
                        actual: hdr.protocol_id,
                    })
                }
            }
        }
    }

    fn handle_amqp_header(&mut self, hdr: ProtocolHeader) -> Result<(), ProtocolError> {
        if hdr != ProtocolHeader::AMQP {
            return Err(ProtocolError::UnsupportedProtocolId {
                expected: 0x00,
                actual: hdr.protocol_id,
            });
        }
        match self.config.role {
            ConnectionRole::Client => {
                self.send_open()?;
                self.phase = EnginePhase::OpenSent;
            }
            ConnectionRole::Server => {
                ProtocolHeader::AMQP.encode(&mut self.tx_buf);
                self.phase = EnginePhase::HeaderExchanged;
            }
        }
        Ok(())
    }

    fn handle_sasl_frame(
        &mut self,
        frame: Frame,
        events: &mut Vec<ProtocolEvent>,
    ) -> Result<(), ProtocolError> {
        if frame.frame_type != FrameType::Sasl {
            return Err(ProtocolError::InvalidStateTransition {
                state: format!("{:?}", self.phase),
                event: "non-SASL frame during SASL phase".to_owned(),
            });
        }
        let mut payload = frame.payload;
        let sasl = SaslFrame::decode(&mut payload)?;

        match (self.config.role, self.phase, sasl) {
            (
                ConnectionRole::Client,
                EnginePhase::SaslAwaitingMechanisms,
                SaslFrame::Mechanisms(mechs),
            ) => {
                let (mechanism, initial_response) = match &self.config.client_sasl {
                    SaslClientConfig::Anonymous => {
                        (sasl_mechanism::ANONYMOUS.to_owned(), Some(Bytes::new()))
                    }
                    SaslClientConfig::Plain {
                        authzid,
                        username,
                        password,
                    } => {
                        self.pending_sasl_identity = Some(username.clone());
                        (
                            sasl_mechanism::PLAIN.to_owned(),
                            Some(encode_sasl_plain_response(
                                authzid.as_deref().unwrap_or(""),
                                username,
                                password,
                            )),
                        )
                    }
                    SaslClientConfig::MssbCbs => {
                        (sasl_mechanism::MSSBCBS.to_owned(), Some(Bytes::new()))
                    }
                    SaslClientConfig::None => unreachable!("None skips SASL"),
                };
                if !mechs.sasl_server_mechanisms.contains(&mechanism) {
                    return Err(ProtocolError::UnsupportedSaslMechanism(mechanism));
                }
                self.pending_sasl_mechanism = Some(mechanism.clone());

                let init = SaslFrame::Init(SaslInit {
                    mechanism,
                    initial_response,
                    hostname: self.config.hostname.clone(),
                });
                let mut body = BytesMut::new();
                init.encode(&mut body)?;
                Frame::sasl(body.freeze()).encode(&mut self.tx_buf)?;
                self.phase = EnginePhase::SaslAwaitingOutcome;
                Ok(())
            }
            (
                ConnectionRole::Client,
                EnginePhase::SaslAwaitingOutcome,
                SaslFrame::Outcome(outcome),
            ) => {
                if outcome.code != SaslCode::Ok {
                    return Err(ProtocolError::SaslFailed(outcome.code as u8));
                }
                let mechanism = self
                    .pending_sasl_mechanism
                    .take()
                    .unwrap_or_else(|| "UNKNOWN".to_owned());
                let identity = self.pending_sasl_identity.take();
                events.push(ProtocolEvent::SaslAuthenticated {
                    mechanism,
                    identity,
                });
                ProtocolHeader::AMQP.encode(&mut self.tx_buf);
                self.phase = EnginePhase::AwaitingAmqpHeader;
                Ok(())
            }
            (ConnectionRole::Server, EnginePhase::SaslMechanismsSent, SaslFrame::Init(init)) => {
                let (allowed_mechs, plain_creds) = match &self.config.server_sasl {
                    SaslServerPolicy::Required {
                        mechanisms,
                        plain_credentials,
                    }
                    | SaslServerPolicy::Optional {
                        mechanisms,
                        plain_credentials,
                    } => (mechanisms, plain_creds_ref(plain_credentials)),
                    SaslServerPolicy::Disabled => unreachable!("Disabled skips SASL"),
                };
                if !allowed_mechs.contains(&init.mechanism) {
                    let mut body = BytesMut::new();
                    SaslFrame::Outcome(SaslOutcome {
                        code: SaslCode::Auth,
                        additional_data: None,
                    })
                    .encode(&mut body)?;
                    Frame::sasl(body.freeze()).encode(&mut self.tx_buf)?;
                    return Err(ProtocolError::UnsupportedSaslMechanism(init.mechanism));
                }

                let (code, identity) = match init.mechanism.as_str() {
                    sasl_mechanism::ANONYMOUS | sasl_mechanism::MSSBCBS => (SaslCode::Ok, None),
                    sasl_mechanism::PLAIN => {
                        let resp = init.initial_response.as_deref().unwrap_or(&[]);
                        match decode_sasl_plain_response(resp) {
                            Some((_authzid, user, pass)) => {
                                if let Some((exp_user, exp_pass)) = plain_creds {
                                    if user == exp_user && pass == exp_pass {
                                        (SaslCode::Ok, Some(user))
                                    } else {
                                        (SaslCode::Auth, None)
                                    }
                                } else {
                                    (SaslCode::Ok, Some(user))
                                }
                            }
                            None => (SaslCode::Auth, None),
                        }
                    }
                    _ => (SaslCode::Auth, None),
                };

                let mut body = BytesMut::new();
                SaslFrame::Outcome(SaslOutcome {
                    code,
                    additional_data: None,
                })
                .encode(&mut body)?;
                Frame::sasl(body.freeze()).encode(&mut self.tx_buf)?;

                if code != SaslCode::Ok {
                    return Err(ProtocolError::SaslFailed(code as u8));
                }

                events.push(ProtocolEvent::SaslAuthenticated {
                    mechanism: init.mechanism,
                    identity,
                });
                self.phase = EnginePhase::AwaitingAmqpHeader;
                Ok(())
            }
            (_, phase, other) => Err(ProtocolError::InvalidStateTransition {
                state: format!("{phase:?}"),
                event: format!("{other:?}"),
            }),
        }
    }

    fn handle_amqp_frame(
        &mut self,
        frame: Frame,
        events: &mut Vec<ProtocolEvent>,
    ) -> Result<(), ProtocolError> {
        if frame.frame_type != FrameType::Amqp {
            return Err(ProtocolError::InvalidStateTransition {
                state: format!("{:?}", self.phase),
                event: "SASL frame after AMQP header".to_owned(),
            });
        }
        if frame.is_empty() {
            // Empty heartbeat frame; no state change required.
            return Ok(());
        }

        let (perf, trailing) = Performative::decode_frame_body(frame.payload)?;
        let remote_ch = frame.channel;

        match perf {
            Performative::Open(open) => {
                if !matches!(
                    self.phase,
                    EnginePhase::HeaderExchanged | EnginePhase::OpenSent
                ) {
                    return Err(ProtocolError::InvalidStateTransition {
                        state: format!("{:?}", self.phase),
                        event: "Open".to_owned(),
                    });
                }
                if let Some(remote_max) = open.max_frame_size {
                    self.negotiated_max_frame_size =
                        self.negotiated_max_frame_size.min(remote_max.max(512));
                }
                if let Some(remote_ch_max) = open.channel_max {
                    self.negotiated_channel_max = self.negotiated_channel_max.min(remote_ch_max);
                }

                if self.phase == EnginePhase::HeaderExchanged {
                    self.send_open()?;
                }
                self.phase = EnginePhase::Opened;
                events.push(ProtocolEvent::ConnectionOpened {
                    container_id: open.container_id,
                    hostname: open.hostname,
                    offered_capabilities: open.offered_capabilities,
                    desired_capabilities: open.desired_capabilities,
                    properties: open.properties,
                });
                Ok(())
            }
            Performative::Close(close) => {
                let was_close_sent = self.phase == EnginePhase::CloseSent;
                if !was_close_sent {
                    self.enqueue_performative(0, &Performative::Close(Close { error: None }))?;
                }
                self.phase = EnginePhase::Closed;
                events.push(ProtocolEvent::ConnectionClosed { error: close.error });
                Ok(())
            }
            Performative::Begin(begin) => {
                if self.phase != EnginePhase::Opened {
                    return Err(ProtocolError::InvalidStateTransition {
                        state: format!("{:?}", self.phase),
                        event: "Begin".to_owned(),
                    });
                }
                if let Some(local_ch) = begin.remote_channel {
                    let session = self
                        .sessions
                        .get_mut(&local_ch)
                        .ok_or(ProtocolError::UnknownChannel(local_ch))?;
                    session.remote_channel = Some(remote_ch);
                    session.remote_begun = true;
                    session.next_incoming_id = begin.next_outgoing_id;
                    session.remote_incoming_window = begin.incoming_window;
                    session.remote_outgoing_window = begin.outgoing_window;
                    self.remote_to_local_channel.insert(remote_ch, local_ch);
                    events.push(ProtocolEvent::SessionBegun {
                        channel: local_ch,
                        remote_channel: remote_ch,
                    });
                } else {
                    if self.remote_to_local_channel.contains_key(&remote_ch) {
                        return Err(ProtocolError::DuplicateChannel(remote_ch));
                    }
                    let local_ch = self.alloc_channel()?;
                    let mut session = SessionState::new(self.config.session_window);
                    session.remote_channel = Some(remote_ch);
                    session.remote_begun = true;
                    session.local_begun = true;
                    session.next_incoming_id = begin.next_outgoing_id;
                    session.remote_incoming_window = begin.incoming_window;
                    session.remote_outgoing_window = begin.outgoing_window;

                    let reply = Performative::Begin(Begin {
                        remote_channel: Some(remote_ch),
                        next_outgoing_id: session.next_outgoing_id,
                        incoming_window: session.incoming_window,
                        outgoing_window: session.outgoing_window,
                        handle_max: None,
                        offered_capabilities: Vec::new(),
                        desired_capabilities: Vec::new(),
                        properties: None,
                    });
                    self.enqueue_performative(local_ch, &reply)?;
                    self.remote_to_local_channel.insert(remote_ch, local_ch);
                    self.sessions.insert(local_ch, session);
                    events.push(ProtocolEvent::SessionBegun {
                        channel: local_ch,
                        remote_channel: remote_ch,
                    });
                }
                Ok(())
            }
            Performative::End(end) => {
                let local_ch = self.resolve_channel(remote_ch)?;
                let send_reply = match self.sessions.get(&local_ch) {
                    Some(s) => !s.local_ended,
                    None => false,
                };
                if send_reply {
                    self.enqueue_performative(local_ch, &Performative::End(End { error: None }))?;
                }
                self.sessions.remove(&local_ch);
                self.remote_to_local_channel.remove(&remote_ch);
                events.push(ProtocolEvent::SessionEnded {
                    channel: local_ch,
                    error: end.error,
                });
                Ok(())
            }
            Performative::Attach(attach) => {
                let local_ch = self.resolve_channel(remote_ch)?;
                let session = self
                    .sessions
                    .get_mut(&local_ch)
                    .ok_or(ProtocolError::UnknownChannel(local_ch))?;

                if let Some(&existing_local) = session.name_to_local_handle.get(&attach.name) {
                    let link = session
                        .links
                        .get_mut(&existing_local)
                        .ok_or(ProtocolError::UnknownHandle(existing_local))?;
                    link.remote_handle = Some(attach.handle);
                    link.remote_attached = true;
                    if let Some(init_dc) = attach.initial_delivery_count
                        && attach.role == Role::Sender
                    {
                        link.delivery_count = init_dc;
                    }
                    session
                        .remote_to_local_handle
                        .insert(attach.handle, existing_local);
                    events.push(ProtocolEvent::LinkAttached {
                        channel: local_ch,
                        handle: existing_local,
                        name: attach.name,
                        role: attach.role,
                        source: attach.source,
                        target: attach.target,
                        properties: attach.properties,
                    });
                } else {
                    if session.remote_to_local_handle.contains_key(&attach.handle) {
                        return Err(ProtocolError::DuplicateHandle(attach.handle));
                    }
                    let local_handle = session.alloc_handle()?;
                    let link = LinkState {
                        remote_handle: Some(attach.handle),
                        name: attach.name.clone(),
                        local_role: attach.role.opposite(),
                        local_attached: false,
                        remote_attached: true,
                        local_detached: false,
                        source: attach.source.clone(),
                        target: attach.target.clone(),
                        delivery_count: attach.initial_delivery_count.unwrap_or(0),
                        link_credit: 0,
                        available: 0,
                        drain: false,
                        in_flight_delivery_id: None,
                        in_flight_delivery_tag: None,
                        in_flight_settled: false,
                        in_flight_payload: BytesMut::new(),
                    };
                    session
                        .name_to_local_handle
                        .insert(attach.name.clone(), local_handle);
                    session
                        .remote_to_local_handle
                        .insert(attach.handle, local_handle);
                    session.links.insert(local_handle, link);
                    events.push(ProtocolEvent::LinkAttached {
                        channel: local_ch,
                        handle: local_handle,
                        name: attach.name,
                        role: attach.role,
                        source: attach.source,
                        target: attach.target,
                        properties: attach.properties,
                    });
                }
                Ok(())
            }
            Performative::Detach(detach) => {
                let local_ch = self.resolve_channel(remote_ch)?;
                let (local_handle, need_reply) = {
                    let session = self
                        .sessions
                        .get_mut(&local_ch)
                        .ok_or(ProtocolError::UnknownChannel(local_ch))?;
                    let local_handle = *session
                        .remote_to_local_handle
                        .get(&detach.handle)
                        .ok_or(ProtocolError::UnknownHandle(detach.handle))?;
                    let link = session
                        .links
                        .get(&local_handle)
                        .ok_or(ProtocolError::UnknownHandle(local_handle))?;
                    let need_reply = !link.local_detached;
                    let name = link.name.clone();
                    session.links.remove(&local_handle);
                    session.remote_to_local_handle.remove(&detach.handle);
                    session.name_to_local_handle.remove(&name);
                    (local_handle, need_reply)
                };
                if need_reply {
                    let reply = Performative::Detach(Detach {
                        handle: local_handle,
                        closed: detach.closed,
                        error: None,
                    });
                    self.enqueue_performative(local_ch, &reply)?;
                }
                events.push(ProtocolEvent::LinkDetached {
                    channel: local_ch,
                    handle: local_handle,
                    closed: detach.closed.unwrap_or(false),
                    error: detach.error,
                });
                Ok(())
            }
            Performative::Flow(flow) => {
                let local_ch = self.resolve_channel(remote_ch)?;
                let mut echo_flow: Option<Performative> = None;
                let event = {
                    let session = self
                        .sessions
                        .get_mut(&local_ch)
                        .ok_or(ProtocolError::UnknownChannel(local_ch))?;
                    if let Some(next_in) = flow.next_incoming_id {
                        let consumed = session.next_outgoing_id.wrapping_sub(next_in);
                        session.remote_incoming_window = flow.incoming_window.saturating_sub(consumed);
                    } else {
                        session.remote_incoming_window = flow.incoming_window;
                    }
                    session.remote_outgoing_window = flow.outgoing_window;

                    let (local_handle, eff_credit) = if let Some(remote_h) = flow.handle {
                        let local_h = *session
                            .remote_to_local_handle
                            .get(&remote_h)
                            .ok_or(ProtocolError::UnknownHandle(remote_h))?;
                        let link = session
                            .links
                            .get_mut(&local_h)
                            .ok_or(ProtocolError::UnknownHandle(local_h))?;
                        if link.local_role == Role::Sender {
                            let peer_dc = flow.delivery_count.unwrap_or(0);
                            let peer_credit = flow.link_credit.unwrap_or(0);
                            let limit = peer_dc.wrapping_add(peer_credit);
                            let delta = limit.wrapping_sub(link.delivery_count);
                            link.link_credit = if (delta as i32) >= 0 { delta } else { 0 };
                            if flow.drain == Some(true) {
                                link.drain = true;
                            }
                        } else if let Some(avail) = flow.available {
                            link.available = avail;
                        }
                        if flow.echo == Some(true) {
                            echo_flow = Some(Performative::Flow(Flow {
                                next_incoming_id: Some(session.next_incoming_id),
                                incoming_window: session.incoming_window,
                                next_outgoing_id: session.next_outgoing_id,
                                outgoing_window: session.outgoing_window,
                                handle: Some(local_h),
                                delivery_count: Some(link.delivery_count),
                                link_credit: Some(link.link_credit),
                                available: Some(link.available),
                                drain: Some(link.drain),
                                echo: Some(false),
                                properties: None,
                            }));
                        }
                        (Some(local_h), Some(link.link_credit))
                    } else {
                        if flow.echo == Some(true) {
                            echo_flow = Some(Performative::Flow(Flow {
                                next_incoming_id: Some(session.next_incoming_id),
                                incoming_window: session.incoming_window,
                                next_outgoing_id: session.next_outgoing_id,
                                outgoing_window: session.outgoing_window,
                                handle: None,
                                delivery_count: None,
                                link_credit: None,
                                available: None,
                                drain: None,
                                echo: Some(false),
                                properties: None,
                            }));
                        }
                        (None, None)
                    };

                    ProtocolEvent::FlowUpdated {
                        channel: local_ch,
                        handle: local_handle,
                        link_credit: eff_credit,
                        available: flow.available,
                        drain: flow.drain.unwrap_or(false),
                    }
                };
                if let Some(reply) = echo_flow {
                    self.enqueue_performative(local_ch, &reply)?;
                }
                events.push(event);
                Ok(())
            }
            Performative::Transfer(transfer) => {
                let local_ch = self.resolve_channel(remote_ch)?;
                let session = self
                    .sessions
                    .get_mut(&local_ch)
                    .ok_or(ProtocolError::UnknownChannel(local_ch))?;
                if session.incoming_window == 0 {
                    return Err(ProtocolError::SessionWindowExceeded { channel: local_ch });
                }
                session.next_incoming_id = session.next_incoming_id.wrapping_add(1);
                session.remote_outgoing_window = session.remote_outgoing_window.saturating_sub(1);

                let local_h = *session
                    .remote_to_local_handle
                    .get(&transfer.handle)
                    .ok_or(ProtocolError::UnknownHandle(transfer.handle))?;
                let link = session
                    .links
                    .get_mut(&local_h)
                    .ok_or(ProtocolError::UnknownHandle(local_h))?;

                if transfer.aborted == Some(true) {
                    link.in_flight_delivery_id = None;
                    link.in_flight_delivery_tag = None;
                    link.in_flight_settled = false;
                    link.in_flight_payload.clear();
                    return Ok(());
                }

                if let Some(did) = transfer.delivery_id {
                    link.in_flight_delivery_id = Some(did);
                }
                if let Some(tag) = transfer.delivery_tag {
                    link.in_flight_delivery_tag = Some(tag);
                }
                if let Some(s) = transfer.settled {
                    link.in_flight_settled = s;
                }

                let more = transfer.more.unwrap_or(false);
                if more {
                    link.in_flight_payload.extend_from_slice(&trailing);
                    return Ok(());
                }

                let full_bytes = if link.in_flight_payload.is_empty() {
                    trailing
                } else {
                    link.in_flight_payload.extend_from_slice(&trailing);
                    link.in_flight_payload.split().freeze()
                };

                let delivery_id = link.in_flight_delivery_id.take().unwrap_or(0);
                let delivery_tag = link.in_flight_delivery_tag.take();
                let settled = link.in_flight_settled;
                link.in_flight_settled = false;
                link.link_credit = link.link_credit.saturating_sub(1);
                link.delivery_count = link.delivery_count.wrapping_add(1);

                let message = AmqpMessage::decode(full_bytes)?;
                events.push(ProtocolEvent::MessageReceived {
                    channel: local_ch,
                    handle: local_h,
                    delivery_id,
                    delivery_tag,
                    settled,
                    message,
                });
                Ok(())
            }
            Performative::Disposition(disp) => {
                let local_ch = self.resolve_channel(remote_ch)?;
                events.push(ProtocolEvent::DispositionUpdated {
                    channel: local_ch,
                    role: disp.role,
                    first: disp.first,
                    last: disp.last,
                    settled: disp.settled.unwrap_or(false),
                    state: disp.state,
                });
                Ok(())
            }
        }
    }

    fn send_open(&mut self) -> Result<(), ProtocolError> {
        let open = Performative::Open(Open {
            container_id: self.config.container_id.clone(),
            hostname: self.config.hostname.clone(),
            max_frame_size: Some(self.config.max_frame_size),
            channel_max: Some(self.config.channel_max),
            idle_time_out: self.config.idle_time_out,
            outgoing_locales: Vec::new(),
            incoming_locales: Vec::new(),
            offered_capabilities: self.config.offered_capabilities.clone(),
            desired_capabilities: self.config.desired_capabilities.clone(),
            properties: self.config.properties.clone(),
        });
        self.enqueue_performative(0, &open)
    }

    fn enqueue_performative(&mut self, channel: u16, perf: &Performative) -> Result<(), ProtocolError> {
        let mut body = BytesMut::new();
        perf.encode(&mut body)?;
        Frame::amqp(channel, body.freeze()).encode(&mut self.tx_buf)
    }

    fn resolve_channel(&self, remote_ch: u16) -> Result<u16, ProtocolError> {
        self.remote_to_local_channel
            .get(&remote_ch)
            .copied()
            .ok_or(ProtocolError::UnknownChannel(remote_ch))
    }

    fn alloc_channel(&mut self) -> Result<u16, ProtocolError> {
        let start = self.next_local_channel;
        let mut ch = start;
        loop {
            if !self.sessions.contains_key(&ch) && ch <= self.negotiated_channel_max {
                self.next_local_channel = ch.wrapping_add(1);
                if self.next_local_channel > self.negotiated_channel_max {
                    self.next_local_channel = 0;
                }
                return Ok(ch);
            }
            ch = if ch >= self.negotiated_channel_max {
                0
            } else {
                ch + 1
            };
            if ch == start {
                return Err(ProtocolError::DuplicateChannel(ch));
            }
        }
    }
}

fn plain_creds_ref(creds: &Option<(String, String)>) -> Option<(&str, &str)> {
    creds.as_ref().map(|(u, p)| (u.as_str(), p.as_str()))
}
