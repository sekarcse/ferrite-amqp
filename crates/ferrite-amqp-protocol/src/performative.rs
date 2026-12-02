use bytes::{Buf, Bytes, BytesMut};
use ferrite_amqp_types::{AmqpValue, Decode, Descriptor, Encode};

use crate::codec_util::{
    decode_symbol_multiple, described_list, expect_described, expect_list, field_opt,
    opt_binary_field, opt_bool_field, opt_fields, opt_fields_map, opt_str, opt_str_field,
    opt_symbol, opt_symbol_field, opt_symbols, opt_u8_field, opt_u16_field, opt_u32_field,
    opt_u64_field, req_bool, req_str, req_symbol, req_u32, req_u64,
};
use crate::error::ProtocolError;

/// Shared key-value symbol map type used in AMQP 1.0 `fields` slots.
pub type Fields = Vec<(String, AmqpValue)>;

/// Numeric descriptors for AMQP 1.0 transport performatives, errors, termini, and delivery states.
pub mod descriptor {
    pub const OPEN: u64 = 0x10;
    pub const BEGIN: u64 = 0x11;
    pub const ATTACH: u64 = 0x12;
    pub const FLOW: u64 = 0x13;
    pub const TRANSFER: u64 = 0x14;
    pub const DISPOSITION: u64 = 0x15;
    pub const DETACH: u64 = 0x16;
    pub const END: u64 = 0x17;
    pub const CLOSE: u64 = 0x18;

    pub const ERROR: u64 = 0x1d;
    pub const RECEIVED: u64 = 0x23;
    pub const ACCEPTED: u64 = 0x24;
    pub const REJECTED: u64 = 0x25;
    pub const RELEASED: u64 = 0x26;
    pub const MODIFIED: u64 = 0x27;

    pub const SOURCE: u64 = 0x28;
    pub const TARGET: u64 = 0x29;
}

/// Link endpoint role (`false` = Sender, `true` = Receiver).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Role {
    /// Link sends messages (`false` on wire).
    Sender,
    /// Link receives messages (`true` on wire).
    Receiver,
}

impl Role {
    /// Converts a wire boolean into a [`Role`].
    pub fn from_bool(b: bool) -> Self {
        if b { Self::Receiver } else { Self::Sender }
    }

    /// Converts this [`Role`] into its wire boolean (`false` = Sender, `true` = Receiver).
    pub fn as_bool(self) -> bool {
        matches!(self, Self::Receiver)
    }

    /// Returns the peer's complementary role.
    pub fn opposite(self) -> Self {
        match self {
            Self::Sender => Self::Receiver,
            Self::Receiver => Self::Sender,
        }
    }
}

/// Sender settlement policy (`snd-settle-mode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum SenderSettleMode {
    /// Sender sends all deliveries unsettled (`0`).
    Unsettled = 0,
    /// Sender sends all deliveries pre-settled (`1`).
    Settled = 1,
    /// Sender may mix settled and unsettled deliveries (`2`).
    Mixed = 2,
}

impl SenderSettleMode {
    /// Converts a wire byte into a [`SenderSettleMode`].
    pub fn from_u8(v: u8) -> Result<Self, ProtocolError> {
        match v {
            0 => Ok(Self::Unsettled),
            1 => Ok(Self::Settled),
            2 => Ok(Self::Mixed),
            other => Err(ProtocolError::InvalidSettleMode(other)),
        }
    }
}

/// Receiver settlement policy (`rcv-settle-mode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ReceiverSettleMode {
    /// Receiver settles deliveries before sending disposition (`0`).
    First = 0,
    /// Receiver settles only after sender's confirmation (`1`).
    Second = 1,
}

impl ReceiverSettleMode {
    /// Converts a wire byte into a [`ReceiverSettleMode`].
    pub fn from_u8(v: u8) -> Result<Self, ProtocolError> {
        match v {
            0 => Ok(Self::First),
            1 => Ok(Self::Second),
            other => Err(ProtocolError::InvalidSettleMode(other)),
        }
    }
}

/// AMQP 1.0 `error` (`0x1d`) structure.
#[derive(Debug, Clone, PartialEq)]
pub struct AmqpError {
    /// Symbolic error condition (e.g. `"amqp:not-found"`).
    pub condition: String,
    /// Optional human-readable description.
    pub description: Option<String>,
    /// Optional structured diagnostic properties.
    pub info: Option<Fields>,
}

impl AmqpError {
    /// Creates a new [`AmqpError`] with a condition symbol and optional description.
    pub fn new(condition: impl Into<String>, description: Option<String>) -> Self {
        Self {
            condition: condition.into(),
            description,
            info: None,
        }
    }

    /// Encodes this error as a described AMQP list (`0x1d`).
    pub fn to_amqp_value(&self) -> AmqpValue {
        described_list(
            descriptor::ERROR,
            vec![
                AmqpValue::Symbol(self.condition.clone()),
                opt_str(self.description.as_deref()),
                opt_fields(self.info.as_deref()),
            ],
        )
    }

    /// Decodes an [`AmqpError`] from a described AMQP value.
    pub fn from_amqp_value(val: AmqpValue) -> Result<Self, ProtocolError> {
        let (desc, inner) = expect_described(val, "error")?;
        if !matches_descriptor(&desc, descriptor::ERROR, "amqp:error:list") {
            return Err(ProtocolError::InvalidFieldType {
                performative: "error",
                field: "<descriptor>",
                detail: format!("unexpected descriptor {desc:?}"),
            });
        }
        let items = expect_list(inner, "error")?;
        Ok(Self {
            condition: req_symbol(&items, 0, "error", "condition")?,
            description: opt_str_field(&items, 1, "error", "description")?,
            info: opt_fields_map(&items, 2, "error", "info")?,
        })
    }
}

/// AMQP 1.0 delivery state / outcome (`0x23`..=`0x27`).
#[derive(Debug, Clone, PartialEq)]
pub enum DeliveryState {
    /// Partial delivery progress (`0x23`).
    Received {
        /// Zero-based section index.
        section_number: u32,
        /// Byte offset within that section.
        section_offset: u64,
    },
    /// Message accepted and processed (`0x24`).
    Accepted,
    /// Message rejected as invalid/unprocessable (`0x25`).
    Rejected {
        /// Optional rejection error details.
        error: Option<AmqpError>,
    },
    /// Message released back to source (`0x26`).
    Released,
    /// Message modified (`0x27`).
    Modified {
        /// Whether delivery failed and should increment delivery count.
        delivery_failed: Option<bool>,
        /// Whether this receiver should not receive the message again.
        undeliverable_here: Option<bool>,
        /// Optional annotations to merge onto the message.
        message_annotations: Option<Fields>,
    },
}

impl DeliveryState {
    /// Encodes this delivery state as a described AMQP list.
    pub fn to_amqp_value(&self) -> AmqpValue {
        match self {
            Self::Received {
                section_number,
                section_offset,
            } => described_list(
                descriptor::RECEIVED,
                vec![
                    AmqpValue::Uint(*section_number),
                    AmqpValue::Ulong(*section_offset),
                ],
            ),
            Self::Accepted => described_list(descriptor::ACCEPTED, vec![]),
            Self::Rejected { error } => described_list(
                descriptor::REJECTED,
                vec![error.as_ref().map_or(AmqpValue::Null, AmqpError::to_amqp_value)],
            ),
            Self::Released => described_list(descriptor::RELEASED, vec![]),
            Self::Modified {
                delivery_failed,
                undeliverable_here,
                message_annotations,
            } => described_list(
                descriptor::MODIFIED,
                vec![
                    delivery_failed.map_or(AmqpValue::Null, AmqpValue::Boolean),
                    undeliverable_here.map_or(AmqpValue::Null, AmqpValue::Boolean),
                    opt_fields(message_annotations.as_deref()),
                ],
            ),
        }
    }

    /// Decodes a [`DeliveryState`] from a described AMQP value.
    pub fn from_amqp_value(val: AmqpValue) -> Result<Self, ProtocolError> {
        let (desc, inner) = expect_described(val, "delivery-state")?;
        if matches_descriptor(&desc, descriptor::ACCEPTED, "amqp:accepted:list") {
            let _ = expect_list(inner, "accepted")?;
            Ok(Self::Accepted)
        } else if matches_descriptor(&desc, descriptor::REJECTED, "amqp:rejected:list") {
            let items = expect_list(inner, "rejected")?;
            let error = match field_opt(&items, 0) {
                Some(v) => Some(AmqpError::from_amqp_value(v.clone())?),
                None => None,
            };
            Ok(Self::Rejected { error })
        } else if matches_descriptor(&desc, descriptor::RELEASED, "amqp:released:list") {
            let _ = expect_list(inner, "released")?;
            Ok(Self::Released)
        } else if matches_descriptor(&desc, descriptor::MODIFIED, "amqp:modified:list") {
            let items = expect_list(inner, "modified")?;
            Ok(Self::Modified {
                delivery_failed: opt_bool_field(&items, 0, "modified", "delivery-failed")?,
                undeliverable_here: opt_bool_field(&items, 1, "modified", "undeliverable-here")?,
                message_annotations: opt_fields_map(&items, 2, "modified", "message-annotations")?,
            })
        } else if matches_descriptor(&desc, descriptor::RECEIVED, "amqp:received:list") {
            let items = expect_list(inner, "received")?;
            let section_number = req_u32(&items, 0, "received", "section-number")?;
            let section_offset = req_u64(&items, 1, "received", "section-offset")?;
            Ok(Self::Received {
                section_number,
                section_offset,
            })
        } else {
            Err(ProtocolError::UnknownDescriptor(format!("{desc:?}")))
        }
    }
}

/// AMQP 1.0 `source` terminus (`0x28`).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Source {
    /// Node address (queue/topic/entity name or `$cbs`/`$management`).
    pub address: Option<String>,
    /// Terminus durability (`0` none, `1` configuration, `2` unsettled-state).
    pub durable: Option<u32>,
    /// Terminus expiry policy symbol.
    pub expiry_policy: Option<String>,
    /// Terminus timeout in seconds.
    pub timeout: Option<u32>,
    /// Whether the peer should dynamically create the node.
    pub dynamic: Option<bool>,
    /// Properties for dynamically created nodes.
    pub dynamic_node_properties: Option<Fields>,
    /// Message distribution mode (`move` or `copy`).
    pub distribution_mode: Option<String>,
    /// Filter map (e.g. SQL/correlation filters).
    pub filter: Option<Fields>,
    /// Default outcome for unsettled deliveries.
    pub default_outcome: Option<DeliveryState>,
    /// Supported outcomes.
    pub outcomes: Vec<String>,
    /// Desired or offered capabilities.
    pub capabilities: Vec<String>,
}

impl Source {
    /// Creates a [`Source`] with the given node address.
    pub fn with_address(address: impl Into<String>) -> Self {
        Self {
            address: Some(address.into()),
            ..Self::default()
        }
    }

    /// Encodes this [`Source`] as a described AMQP list (`0x28`).
    pub fn to_amqp_value(&self) -> AmqpValue {
        described_list(
            descriptor::SOURCE,
            vec![
                opt_str(self.address.as_deref()),
                self.durable.map_or(AmqpValue::Null, AmqpValue::Uint),
                opt_symbol(self.expiry_policy.as_deref()),
                self.timeout.map_or(AmqpValue::Null, AmqpValue::Uint),
                self.dynamic.map_or(AmqpValue::Null, AmqpValue::Boolean),
                opt_fields(self.dynamic_node_properties.as_deref()),
                opt_symbol(self.distribution_mode.as_deref()),
                opt_fields(self.filter.as_deref()),
                self.default_outcome
                    .as_ref()
                    .map_or(AmqpValue::Null, DeliveryState::to_amqp_value),
                opt_symbols(&self.outcomes),
                opt_symbols(&self.capabilities),
            ],
        )
    }

    /// Decodes a [`Source`] from a described AMQP value.
    pub fn from_amqp_value(val: AmqpValue) -> Result<Self, ProtocolError> {
        let (desc, inner) = expect_described(val, "source")?;
        if !matches_descriptor(&desc, descriptor::SOURCE, "amqp:source:list") {
            return Err(ProtocolError::InvalidFieldType {
                performative: "source",
                field: "<descriptor>",
                detail: format!("unexpected descriptor {desc:?}"),
            });
        }
        let items = expect_list(inner, "source")?;
        let default_outcome = match field_opt(&items, 8) {
            Some(v) => Some(DeliveryState::from_amqp_value(v.clone())?),
            None => None,
        };
        Ok(Self {
            address: opt_str_field(&items, 0, "source", "address")?,
            durable: opt_u32_field(&items, 1, "source", "durable")?,
            expiry_policy: opt_symbol_field(&items, 2, "source", "expiry-policy")?,
            timeout: opt_u32_field(&items, 3, "source", "timeout")?,
            dynamic: opt_bool_field(&items, 4, "source", "dynamic")?,
            dynamic_node_properties: opt_fields_map(
                &items,
                5,
                "source",
                "dynamic-node-properties",
            )?,
            distribution_mode: opt_symbol_field(&items, 6, "source", "distribution-mode")?,
            filter: opt_fields_map(&items, 7, "source", "filter")?,
            default_outcome,
            outcomes: decode_symbol_multiple(&items, 9, "source", "outcomes")?,
            capabilities: decode_symbol_multiple(&items, 10, "source", "capabilities")?,
        })
    }
}

/// AMQP 1.0 `target` terminus (`0x29`).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Target {
    /// Node address (queue/topic/entity name or `$cbs`/`$management`).
    pub address: Option<String>,
    /// Terminus durability (`0` none, `1` configuration, `2` unsettled-state).
    pub durable: Option<u32>,
    /// Terminus expiry policy symbol.
    pub expiry_policy: Option<String>,
    /// Terminus timeout in seconds.
    pub timeout: Option<u32>,
    /// Whether the peer should dynamically create the node.
    pub dynamic: Option<bool>,
    /// Properties for dynamically created nodes.
    pub dynamic_node_properties: Option<Fields>,
    /// Desired or offered capabilities.
    pub capabilities: Vec<String>,
}

impl Target {
    /// Creates a [`Target`] with the given node address.
    pub fn with_address(address: impl Into<String>) -> Self {
        Self {
            address: Some(address.into()),
            ..Self::default()
        }
    }

    /// Encodes this [`Target`] as a described AMQP list (`0x29`).
    pub fn to_amqp_value(&self) -> AmqpValue {
        described_list(
            descriptor::TARGET,
            vec![
                opt_str(self.address.as_deref()),
                self.durable.map_or(AmqpValue::Null, AmqpValue::Uint),
                opt_symbol(self.expiry_policy.as_deref()),
                self.timeout.map_or(AmqpValue::Null, AmqpValue::Uint),
                self.dynamic.map_or(AmqpValue::Null, AmqpValue::Boolean),
                opt_fields(self.dynamic_node_properties.as_deref()),
                opt_symbols(&self.capabilities),
            ],
        )
    }

    /// Decodes a [`Target`] from a described AMQP value.
    pub fn from_amqp_value(val: AmqpValue) -> Result<Self, ProtocolError> {
        let (desc, inner) = expect_described(val, "target")?;
        if !matches_descriptor(&desc, descriptor::TARGET, "amqp:target:list") {
            return Err(ProtocolError::InvalidFieldType {
                performative: "target",
                field: "<descriptor>",
                detail: format!("unexpected descriptor {desc:?}"),
            });
        }
        let items = expect_list(inner, "target")?;
        Ok(Self {
            address: opt_str_field(&items, 0, "target", "address")?,
            durable: opt_u32_field(&items, 1, "target", "durable")?,
            expiry_policy: opt_symbol_field(&items, 2, "target", "expiry-policy")?,
            timeout: opt_u32_field(&items, 3, "target", "timeout")?,
            dynamic: opt_bool_field(&items, 4, "target", "dynamic")?,
            dynamic_node_properties: opt_fields_map(
                &items,
                5,
                "target",
                "dynamic-node-properties",
            )?,
            capabilities: decode_symbol_multiple(&items, 6, "target", "capabilities")?,
        })
    }
}

/// AMQP 1.0 `open` (`0x10`) performative.
#[derive(Debug, Clone, PartialEq)]
pub struct Open {
    /// Unique AMQP container identifier.
    pub container_id: String,
    /// Target host name.
    pub hostname: Option<String>,
    /// Proposed maximum frame size in bytes.
    pub max_frame_size: Option<u32>,
    /// Maximum supported session channel index.
    pub channel_max: Option<u16>,
    /// Idle timeout in milliseconds.
    pub idle_time_out: Option<u32>,
    /// Outgoing locales.
    pub outgoing_locales: Vec<String>,
    /// Incoming locales.
    pub incoming_locales: Vec<String>,
    /// Extension capabilities offered by this endpoint.
    pub offered_capabilities: Vec<String>,
    /// Extension capabilities desired from the peer.
    pub desired_capabilities: Vec<String>,
    /// Connection properties.
    pub properties: Option<Fields>,
}

impl Open {
    /// Creates an [`Open`] performative with the given container ID and sensible defaults.
    pub fn new(container_id: impl Into<String>) -> Self {
        Self {
            container_id: container_id.into(),
            hostname: None,
            max_frame_size: None,
            channel_max: None,
            idle_time_out: None,
            outgoing_locales: Vec::new(),
            incoming_locales: Vec::new(),
            offered_capabilities: Vec::new(),
            desired_capabilities: Vec::new(),
            properties: None,
        }
    }
}

/// AMQP 1.0 `close` (`0x18`) performative.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Close {
    /// Optional error describing why the connection is closing.
    pub error: Option<AmqpError>,
}

/// AMQP 1.0 `begin` (`0x11`) performative.
#[derive(Debug, Clone, PartialEq)]
pub struct Begin {
    /// Remote channel number if acknowledging a peer's `Begin`.
    pub remote_channel: Option<u16>,
    /// Initial outgoing transfer ID.
    pub next_outgoing_id: u32,
    /// Incoming delivery window size.
    pub incoming_window: u32,
    /// Outgoing delivery window size.
    pub outgoing_window: u32,
    /// Maximum supported link handle index.
    pub handle_max: Option<u32>,
    /// Extension capabilities offered for this session.
    pub offered_capabilities: Vec<String>,
    /// Extension capabilities desired from the peer.
    pub desired_capabilities: Vec<String>,
    /// Session properties.
    pub properties: Option<Fields>,
}

/// AMQP 1.0 `end` (`0x17`) performative.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct End {
    /// Optional error describing why the session is ending.
    pub error: Option<AmqpError>,
}

/// AMQP 1.0 `attach` (`0x12`) performative.
#[derive(Debug, Clone, PartialEq)]
pub struct Attach {
    /// Unique link name within the container pair.
    pub name: String,
    /// Local numeric handle assigned to the link.
    pub handle: u32,
    /// Link role (`Sender` or `Receiver`).
    pub role: Role,
    /// Sender settlement mode.
    pub snd_settle_mode: Option<SenderSettleMode>,
    /// Receiver settlement mode.
    pub rcv_settle_mode: Option<ReceiverSettleMode>,
    /// Source terminus.
    pub source: Option<Source>,
    /// Target terminus.
    pub target: Option<Target>,
    /// Unsettled delivery map.
    pub unsettled: Option<Vec<(Bytes, Option<DeliveryState>)>>,
    /// Whether `unsettled` map was truncated.
    pub incomplete_unsettled: Option<bool>,
    /// Initial delivery count (required for `Sender` links).
    pub initial_delivery_count: Option<u32>,
    /// Maximum message size supported on the link.
    pub max_message_size: Option<u64>,
    /// Extension capabilities offered for this link.
    pub offered_capabilities: Vec<String>,
    /// Extension capabilities desired from the peer.
    pub desired_capabilities: Vec<String>,
    /// Link properties.
    pub properties: Option<Fields>,
}

/// AMQP 1.0 `detach` (`0x16`) performative.
#[derive(Debug, Clone, PartialEq)]
pub struct Detach {
    /// Local handle of the link being detached.
    pub handle: u32,
    /// Whether the link terminus is permanently closed.
    pub closed: Option<bool>,
    /// Optional error causing the detach.
    pub error: Option<AmqpError>,
}

/// AMQP 1.0 `flow` (`0x13`) performative.
#[derive(Debug, Clone, PartialEq)]
pub struct Flow {
    /// Next expected incoming transfer ID on this session.
    pub next_incoming_id: Option<u32>,
    /// Current incoming window at the sender of the flow frame.
    pub incoming_window: u32,
    /// Next outgoing transfer ID that will be used by the sender of the flow frame.
    pub next_outgoing_id: u32,
    /// Remaining outgoing window at the sender of the flow frame.
    pub outgoing_window: u32,
    /// Link handle if this flow updates link-level credit.
    pub handle: Option<u32>,
    /// Sender's current delivery count for the link.
    pub delivery_count: Option<u32>,
    /// Number of deliveries the receiver is willing to accept.
    pub link_credit: Option<u32>,
    /// Number of messages available at the sender.
    pub available: Option<u32>,
    /// Whether the sender should drain remaining credit immediately.
    pub drain: Option<bool>,
    /// Whether the peer should respond with a `Flow` frame.
    pub echo: Option<bool>,
    /// Flow properties.
    pub properties: Option<Fields>,
}

/// AMQP 1.0 `transfer` (`0x14`) performative.
#[derive(Debug, Clone, PartialEq)]
pub struct Transfer {
    /// Link handle carrying this transfer.
    pub handle: u32,
    /// Session-scoped delivery ID (mandatory on first frame of a delivery).
    pub delivery_id: Option<u32>,
    /// Link-scoped delivery tag.
    pub delivery_tag: Option<Bytes>,
    /// Message format code (`0` for standard AMQP 1.0).
    pub message_format: Option<u32>,
    /// Whether this delivery is pre-settled by the sender.
    pub settled: Option<bool>,
    /// Whether additional `Transfer` frames follow for this delivery.
    pub more: Option<bool>,
    /// Overridden receiver settlement mode for this delivery.
    pub rcv_settle_mode: Option<ReceiverSettleMode>,
    /// Initial delivery state.
    pub state: Option<DeliveryState>,
    /// Whether this resumes an earlier unsettled delivery.
    pub resume: Option<bool>,
    /// Whether an incomplete multi-frame delivery is aborted.
    pub aborted: Option<bool>,
    /// Hint that disposition may be batched.
    pub batchable: Option<bool>,
}

/// AMQP 1.0 `disposition` (`0x15`) performative.
#[derive(Debug, Clone, PartialEq)]
pub struct Disposition {
    /// Role of the deliveries being updated (`Sender` or `Receiver`).
    pub role: Role,
    /// First delivery ID in the updated range.
    pub first: u32,
    /// Last delivery ID in the updated range (defaults to `first`).
    pub last: Option<u32>,
    /// Whether the deliveries are now settled.
    pub settled: Option<bool>,
    /// Updated delivery outcome/state.
    pub state: Option<DeliveryState>,
    /// Hint that this disposition may be batched.
    pub batchable: Option<bool>,
}

/// Union of all core AMQP 1.0 transport performatives.
#[derive(Debug, Clone, PartialEq)]
pub enum Performative {
    Open(Open),
    Begin(Begin),
    Attach(Box<Attach>),
    Flow(Flow),
    Transfer(Transfer),
    Disposition(Disposition),
    Detach(Detach),
    End(End),
    Close(Close),
}

impl Performative {
    /// Converts this performative into its described [`AmqpValue`].
    pub fn to_amqp_value(&self) -> AmqpValue {
        match self {
            Self::Open(o) => described_list(
                descriptor::OPEN,
                vec![
                    AmqpValue::String(o.container_id.clone()),
                    opt_str(o.hostname.as_deref()),
                    o.max_frame_size.map_or(AmqpValue::Null, AmqpValue::Uint),
                    o.channel_max.map_or(AmqpValue::Null, AmqpValue::Ushort),
                    o.idle_time_out.map_or(AmqpValue::Null, AmqpValue::Uint),
                    opt_symbols(&o.outgoing_locales),
                    opt_symbols(&o.incoming_locales),
                    opt_symbols(&o.offered_capabilities),
                    opt_symbols(&o.desired_capabilities),
                    opt_fields(o.properties.as_deref()),
                ],
            ),
            Self::Close(c) => described_list(
                descriptor::CLOSE,
                vec![
                    c.error
                        .as_ref()
                        .map_or(AmqpValue::Null, AmqpError::to_amqp_value),
                ],
            ),
            Self::Begin(b) => described_list(
                descriptor::BEGIN,
                vec![
                    b.remote_channel.map_or(AmqpValue::Null, AmqpValue::Ushort),
                    AmqpValue::Uint(b.next_outgoing_id),
                    AmqpValue::Uint(b.incoming_window),
                    AmqpValue::Uint(b.outgoing_window),
                    b.handle_max.map_or(AmqpValue::Null, AmqpValue::Uint),
                    opt_symbols(&b.offered_capabilities),
                    opt_symbols(&b.desired_capabilities),
                    opt_fields(b.properties.as_deref()),
                ],
            ),
            Self::End(e) => described_list(
                descriptor::END,
                vec![
                    e.error
                        .as_ref()
                        .map_or(AmqpValue::Null, AmqpError::to_amqp_value),
                ],
            ),
            Self::Attach(a) => {
                let unsettled = match &a.unsettled {
                    None => AmqpValue::Null,
                    Some(entries) => AmqpValue::Map(
                        entries
                            .iter()
                            .map(|(tag, state)| {
                                (
                                    AmqpValue::Binary(tag.clone()),
                                    state
                                        .as_ref()
                                        .map_or(AmqpValue::Null, DeliveryState::to_amqp_value),
                                )
                            })
                            .collect(),
                    ),
                };
                described_list(
                    descriptor::ATTACH,
                    vec![
                        AmqpValue::String(a.name.clone()),
                        AmqpValue::Uint(a.handle),
                        AmqpValue::Boolean(a.role.as_bool()),
                        a.snd_settle_mode
                            .map_or(AmqpValue::Null, |m| AmqpValue::Ubyte(m as u8)),
                        a.rcv_settle_mode
                            .map_or(AmqpValue::Null, |m| AmqpValue::Ubyte(m as u8)),
                        a.source
                            .as_ref()
                            .map_or(AmqpValue::Null, Source::to_amqp_value),
                        a.target
                            .as_ref()
                            .map_or(AmqpValue::Null, Target::to_amqp_value),
                        unsettled,
                        a.incomplete_unsettled
                            .map_or(AmqpValue::Null, AmqpValue::Boolean),
                        a.initial_delivery_count
                            .map_or(AmqpValue::Null, AmqpValue::Uint),
                        a.max_message_size.map_or(AmqpValue::Null, AmqpValue::Ulong),
                        opt_symbols(&a.offered_capabilities),
                        opt_symbols(&a.desired_capabilities),
                        opt_fields(a.properties.as_deref()),
                    ],
                )
            }
            Self::Detach(d) => described_list(
                descriptor::DETACH,
                vec![
                    AmqpValue::Uint(d.handle),
                    d.closed.map_or(AmqpValue::Null, AmqpValue::Boolean),
                    d.error
                        .as_ref()
                        .map_or(AmqpValue::Null, AmqpError::to_amqp_value),
                ],
            ),
            Self::Flow(f) => described_list(
                descriptor::FLOW,
                vec![
                    f.next_incoming_id.map_or(AmqpValue::Null, AmqpValue::Uint),
                    AmqpValue::Uint(f.incoming_window),
                    AmqpValue::Uint(f.next_outgoing_id),
                    AmqpValue::Uint(f.outgoing_window),
                    f.handle.map_or(AmqpValue::Null, AmqpValue::Uint),
                    f.delivery_count.map_or(AmqpValue::Null, AmqpValue::Uint),
                    f.link_credit.map_or(AmqpValue::Null, AmqpValue::Uint),
                    f.available.map_or(AmqpValue::Null, AmqpValue::Uint),
                    f.drain.map_or(AmqpValue::Null, AmqpValue::Boolean),
                    f.echo.map_or(AmqpValue::Null, AmqpValue::Boolean),
                    opt_fields(f.properties.as_deref()),
                ],
            ),
            Self::Transfer(t) => described_list(
                descriptor::TRANSFER,
                vec![
                    AmqpValue::Uint(t.handle),
                    t.delivery_id.map_or(AmqpValue::Null, AmqpValue::Uint),
                    t.delivery_tag
                        .clone()
                        .map_or(AmqpValue::Null, AmqpValue::Binary),
                    t.message_format.map_or(AmqpValue::Null, AmqpValue::Uint),
                    t.settled.map_or(AmqpValue::Null, AmqpValue::Boolean),
                    t.more.map_or(AmqpValue::Null, AmqpValue::Boolean),
                    t.rcv_settle_mode
                        .map_or(AmqpValue::Null, |m| AmqpValue::Ubyte(m as u8)),
                    t.state
                        .as_ref()
                        .map_or(AmqpValue::Null, DeliveryState::to_amqp_value),
                    t.resume.map_or(AmqpValue::Null, AmqpValue::Boolean),
                    t.aborted.map_or(AmqpValue::Null, AmqpValue::Boolean),
                    t.batchable.map_or(AmqpValue::Null, AmqpValue::Boolean),
                ],
            ),
            Self::Disposition(d) => described_list(
                descriptor::DISPOSITION,
                vec![
                    AmqpValue::Boolean(d.role.as_bool()),
                    AmqpValue::Uint(d.first),
                    d.last.map_or(AmqpValue::Null, AmqpValue::Uint),
                    d.settled.map_or(AmqpValue::Null, AmqpValue::Boolean),
                    d.state
                        .as_ref()
                        .map_or(AmqpValue::Null, DeliveryState::to_amqp_value),
                    d.batchable.map_or(AmqpValue::Null, AmqpValue::Boolean),
                ],
            ),
        }
    }

    /// Encodes this performative into `buf`.
    pub fn encode(&self, buf: &mut BytesMut) -> Result<(), ProtocolError> {
        Ok(self.to_amqp_value().encode(buf)?)
    }

    /// Encodes a [`Transfer`] performative followed by its raw message payload bytes into `buf`.
    pub fn encode_transfer(
        transfer: &Transfer,
        payload: &[u8],
        buf: &mut BytesMut,
    ) -> Result<(), ProtocolError> {
        Self::Transfer(transfer.clone()).encode(buf)?;
        buf.extend_from_slice(payload);
        Ok(())
    }

    /// Decodes a performative and any trailing transfer payload from an AMQP frame body.
    pub fn decode_frame_body(mut buf: Bytes) -> Result<(Self, Bytes), ProtocolError> {
        let val = AmqpValue::decode(&mut buf)?;
        let perf = Self::from_amqp_value(val)?;
        let trailing = if buf.has_remaining() {
            buf
        } else {
            Bytes::new()
        };
        Ok((perf, trailing))
    }

    /// Converts a decoded [`AmqpValue`] into a [`Performative`].
    pub fn from_amqp_value(val: AmqpValue) -> Result<Self, ProtocolError> {
        let (desc, inner) = expect_described(val, "performative")?;
        if matches_descriptor(&desc, descriptor::OPEN, "amqp:open:list") {
            let items = expect_list(inner, "open")?;
            Ok(Self::Open(Open {
                container_id: req_str(&items, 0, "open", "container-id")?,
                hostname: opt_str_field(&items, 1, "open", "hostname")?,
                max_frame_size: opt_u32_field(&items, 2, "open", "max-frame-size")?,
                channel_max: opt_u16_field(&items, 3, "open", "channel-max")?,
                idle_time_out: opt_u32_field(&items, 4, "open", "idle-time-out")?,
                outgoing_locales: decode_symbol_multiple(&items, 5, "open", "outgoing-locales")?,
                incoming_locales: decode_symbol_multiple(&items, 6, "open", "incoming-locales")?,
                offered_capabilities: decode_symbol_multiple(
                    &items,
                    7,
                    "open",
                    "offered-capabilities",
                )?,
                desired_capabilities: decode_symbol_multiple(
                    &items,
                    8,
                    "open",
                    "desired-capabilities",
                )?,
                properties: opt_fields_map(&items, 9, "open", "properties")?,
            }))
        } else if matches_descriptor(&desc, descriptor::CLOSE, "amqp:close:list") {
            let items = expect_list(inner, "close")?;
            let error = match field_opt(&items, 0) {
                Some(v) => Some(AmqpError::from_amqp_value(v.clone())?),
                None => None,
            };
            Ok(Self::Close(Close { error }))
        } else if matches_descriptor(&desc, descriptor::BEGIN, "amqp:begin:list") {
            let items = expect_list(inner, "begin")?;
            Ok(Self::Begin(Begin {
                remote_channel: opt_u16_field(&items, 0, "begin", "remote-channel")?,
                next_outgoing_id: req_u32(&items, 1, "begin", "next-outgoing-id")?,
                incoming_window: req_u32(&items, 2, "begin", "incoming-window")?,
                outgoing_window: req_u32(&items, 3, "begin", "outgoing-window")?,
                handle_max: opt_u32_field(&items, 4, "begin", "handle-max")?,
                offered_capabilities: decode_symbol_multiple(
                    &items,
                    5,
                    "begin",
                    "offered-capabilities",
                )?,
                desired_capabilities: decode_symbol_multiple(
                    &items,
                    6,
                    "begin",
                    "desired-capabilities",
                )?,
                properties: opt_fields_map(&items, 7, "begin", "properties")?,
            }))
        } else if matches_descriptor(&desc, descriptor::END, "amqp:end:list") {
            let items = expect_list(inner, "end")?;
            let error = match field_opt(&items, 0) {
                Some(v) => Some(AmqpError::from_amqp_value(v.clone())?),
                None => None,
            };
            Ok(Self::End(End { error }))
        } else if matches_descriptor(&desc, descriptor::ATTACH, "amqp:attach:list") {
            let items = expect_list(inner, "attach")?;
            let snd_settle_mode = opt_u8_field(&items, 3, "attach", "snd-settle-mode")?
                .map(SenderSettleMode::from_u8)
                .transpose()?;
            let rcv_settle_mode = opt_u8_field(&items, 4, "attach", "rcv-settle-mode")?
                .map(ReceiverSettleMode::from_u8)
                .transpose()?;
            let source = match field_opt(&items, 5) {
                Some(v) => Some(Source::from_amqp_value(v.clone())?),
                None => None,
            };
            let target = match field_opt(&items, 6) {
                Some(v) => Some(Target::from_amqp_value(v.clone())?),
                None => None,
            };
            let unsettled = match field_opt(&items, 7) {
                None => None,
                Some(AmqpValue::Map(entries)) => {
                    let mut out = Vec::with_capacity(entries.len());
                    for (k, v) in entries {
                        let tag = match k {
                            AmqpValue::Binary(b) => b.clone(),
                            other => {
                                return Err(ProtocolError::InvalidFieldType {
                                    performative: "attach",
                                    field: "unsettled",
                                    detail: format!(
                                        "expected binary delivery-tag key, got {}",
                                        other.type_name()
                                    ),
                                });
                            }
                        };
                        let state = if v.is_null() {
                            None
                        } else {
                            Some(DeliveryState::from_amqp_value(v.clone())?)
                        };
                        out.push((tag, state));
                    }
                    Some(out)
                }
                Some(other) => {
                    return Err(ProtocolError::InvalidFieldType {
                        performative: "attach",
                        field: "unsettled",
                        detail: format!("expected map, got {}", other.type_name()),
                    });
                }
            };
            Ok(Self::Attach(Box::new(Attach {
                name: req_str(&items, 0, "attach", "name")?,
                handle: req_u32(&items, 1, "attach", "handle")?,
                role: Role::from_bool(req_bool(&items, 2, "attach", "role")?),
                snd_settle_mode,
                rcv_settle_mode,
                source,
                target,
                unsettled,
                incomplete_unsettled: opt_bool_field(&items, 8, "attach", "incomplete-unsettled")?,
                initial_delivery_count: opt_u32_field(
                    &items,
                    9,
                    "attach",
                    "initial-delivery-count",
                )?,
                max_message_size: opt_u64_field(&items, 10, "attach", "max-message-size")?,
                offered_capabilities: decode_symbol_multiple(
                    &items,
                    11,
                    "attach",
                    "offered-capabilities",
                )?,
                desired_capabilities: decode_symbol_multiple(
                    &items,
                    12,
                    "attach",
                    "desired-capabilities",
                )?,
                properties: opt_fields_map(&items, 13, "attach", "properties")?,
            })))
        } else if matches_descriptor(&desc, descriptor::DETACH, "amqp:detach:list") {
            let items = expect_list(inner, "detach")?;
            let error = match field_opt(&items, 2) {
                Some(v) => Some(AmqpError::from_amqp_value(v.clone())?),
                None => None,
            };
            Ok(Self::Detach(Detach {
                handle: req_u32(&items, 0, "detach", "handle")?,
                closed: opt_bool_field(&items, 1, "detach", "closed")?,
                error,
            }))
        } else if matches_descriptor(&desc, descriptor::FLOW, "amqp:flow:list") {
            let items = expect_list(inner, "flow")?;
            Ok(Self::Flow(Flow {
                next_incoming_id: opt_u32_field(&items, 0, "flow", "next-incoming-id")?,
                incoming_window: req_u32(&items, 1, "flow", "incoming-window")?,
                next_outgoing_id: req_u32(&items, 2, "flow", "next-outgoing-id")?,
                outgoing_window: req_u32(&items, 3, "flow", "outgoing-window")?,
                handle: opt_u32_field(&items, 4, "flow", "handle")?,
                delivery_count: opt_u32_field(&items, 5, "flow", "delivery-count")?,
                link_credit: opt_u32_field(&items, 6, "flow", "link-credit")?,
                available: opt_u32_field(&items, 7, "flow", "available")?,
                drain: opt_bool_field(&items, 8, "flow", "drain")?,
                echo: opt_bool_field(&items, 9, "flow", "echo")?,
                properties: opt_fields_map(&items, 10, "flow", "properties")?,
            }))
        } else if matches_descriptor(&desc, descriptor::TRANSFER, "amqp:transfer:list") {
            let items = expect_list(inner, "transfer")?;
            let rcv_settle_mode = opt_u8_field(&items, 6, "transfer", "rcv-settle-mode")?
                .map(ReceiverSettleMode::from_u8)
                .transpose()?;
            let state = match field_opt(&items, 7) {
                Some(v) => Some(DeliveryState::from_amqp_value(v.clone())?),
                None => None,
            };
            Ok(Self::Transfer(Transfer {
                handle: req_u32(&items, 0, "transfer", "handle")?,
                delivery_id: opt_u32_field(&items, 1, "transfer", "delivery-id")?,
                delivery_tag: opt_binary_field(&items, 2, "transfer", "delivery-tag")?,
                message_format: opt_u32_field(&items, 3, "transfer", "message-format")?,
                settled: opt_bool_field(&items, 4, "transfer", "settled")?,
                more: opt_bool_field(&items, 5, "transfer", "more")?,
                rcv_settle_mode,
                state,
                resume: opt_bool_field(&items, 8, "transfer", "resume")?,
                aborted: opt_bool_field(&items, 9, "transfer", "aborted")?,
                batchable: opt_bool_field(&items, 10, "transfer", "batchable")?,
            }))
        } else if matches_descriptor(&desc, descriptor::DISPOSITION, "amqp:disposition:list") {
            let items = expect_list(inner, "disposition")?;
            let state = match field_opt(&items, 4) {
                Some(v) => Some(DeliveryState::from_amqp_value(v.clone())?),
                None => None,
            };
            Ok(Self::Disposition(Disposition {
                role: Role::from_bool(req_bool(&items, 0, "disposition", "role")?),
                first: req_u32(&items, 1, "disposition", "first")?,
                last: opt_u32_field(&items, 2, "disposition", "last")?,
                settled: opt_bool_field(&items, 3, "disposition", "settled")?,
                state,
                batchable: opt_bool_field(&items, 5, "disposition", "batchable")?,
            }))
        } else {
            Err(ProtocolError::UnknownDescriptor(format!("{desc:?}")))
        }
    }
}

pub(crate) fn matches_descriptor(desc: &Descriptor, code: u64, symbol: &str) -> bool {
    match desc {
        Descriptor::Ulong(v) => *v == code,
        Descriptor::Symbol(s) => s == symbol,
    }
}
