use bytes::{Buf, Bytes, BytesMut};
use ferrite_amqp_types::{AmqpValue, Decode, Descriptor, Encode};

use crate::codec_util::{
    described_list, expect_described, expect_list, field_opt, opt_binary_field, opt_bool_field,
    opt_str, opt_str_field, opt_symbol, opt_symbol_field, opt_u8_field, opt_u32_field,
};
use crate::error::ProtocolError;
use crate::performative::matches_descriptor;

/// Numeric descriptors for AMQP 1.0 message sections (Part 3 Section 3.2).
pub mod section_descriptor {
    pub const HEADER: u64 = 0x70;
    pub const DELIVERY_ANNOTATIONS: u64 = 0x71;
    pub const MESSAGE_ANNOTATIONS: u64 = 0x72;
    pub const PROPERTIES: u64 = 0x73;
    pub const APPLICATION_PROPERTIES: u64 = 0x74;
    pub const DATA: u64 = 0x75;
    pub const AMQP_SEQUENCE: u64 = 0x76;
    pub const AMQP_VALUE: u64 = 0x77;
    pub const FOOTER: u64 = 0x78;
}

/// Type for AMQP annotations maps (`symbol` or `ulong` keys).
pub type Annotations = Vec<(AmqpValue, AmqpValue)>;
/// Type for AMQP `application-properties` map (`string` keys).
pub type ApplicationProperties = Vec<(String, AmqpValue)>;

/// AMQP 1.0 message `header` section (`0x70`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MessageHeader {
    /// Whether the message must be persisted durably.
    pub durable: Option<bool>,
    /// Relative message priority (`0..=255`).
    pub priority: Option<u8>,
    /// Time to live in milliseconds.
    pub ttl: Option<u32>,
    /// Whether the message has not yet been acquired by any link.
    pub first_acquirer: Option<bool>,
    /// Number of prior failed delivery attempts.
    pub delivery_count: Option<u32>,
}

impl MessageHeader {
    /// Encodes this header section into an AMQP described list (`0x70`).
    pub fn to_amqp_value(&self) -> AmqpValue {
        described_list(
            section_descriptor::HEADER,
            vec![
                self.durable.map_or(AmqpValue::Null, AmqpValue::Boolean),
                self.priority.map_or(AmqpValue::Null, AmqpValue::Ubyte),
                self.ttl.map_or(AmqpValue::Null, AmqpValue::Uint),
                self.first_acquirer
                    .map_or(AmqpValue::Null, AmqpValue::Boolean),
                self.delivery_count.map_or(AmqpValue::Null, AmqpValue::Uint),
            ],
        )
    }

    /// Decodes a [`MessageHeader`] from the list body of a `0x70` section.
    pub fn from_list(items: Vec<AmqpValue>) -> Result<Self, ProtocolError> {
        Ok(Self {
            durable: opt_bool_field(&items, 0, "header", "durable")?,
            priority: opt_u8_field(&items, 1, "header", "priority")?,
            ttl: opt_u32_field(&items, 2, "header", "ttl")?,
            first_acquirer: opt_bool_field(&items, 3, "header", "first-acquirer")?,
            delivery_count: opt_u32_field(&items, 4, "header", "delivery-count")?,
        })
    }
}

/// AMQP 1.0 `message-id` / `correlation-id` union type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MessageId {
    /// Unsigned 64-bit integer ID.
    Ulong(u64),
    /// 128-bit UUID.
    Uuid([u8; 16]),
    /// Binary opaque ID.
    Binary(Bytes),
    /// UTF-8 string ID.
    String(String),
}

impl MessageId {
    fn to_amqp_value(&self) -> AmqpValue {
        match self {
            Self::Ulong(v) => AmqpValue::Ulong(*v),
            Self::Uuid(v) => AmqpValue::Uuid(*v),
            Self::Binary(v) => AmqpValue::Binary(v.clone()),
            Self::String(v) => AmqpValue::String(v.clone()),
        }
    }

    fn from_amqp_value(val: &AmqpValue, field: &'static str) -> Result<Self, ProtocolError> {
        match val {
            AmqpValue::Ulong(v) => Ok(Self::Ulong(*v)),
            AmqpValue::Uuid(v) => Ok(Self::Uuid(*v)),
            AmqpValue::Binary(b) => Ok(Self::Binary(b.clone())),
            AmqpValue::String(s) => Ok(Self::String(s.clone())),
            other => Err(ProtocolError::InvalidFieldType {
                performative: "properties",
                field,
                detail: format!(
                    "expected message-id (ulong/uuid/binary/string), got {}",
                    other.type_name()
                ),
            }),
        }
    }
}

impl From<String> for MessageId {
    fn from(v: String) -> Self {
        Self::String(v)
    }
}

impl From<&str> for MessageId {
    fn from(v: &str) -> Self {
        Self::String(v.to_owned())
    }
}

impl From<u64> for MessageId {
    fn from(v: u64) -> Self {
        Self::Ulong(v)
    }
}

/// AMQP 1.0 message `properties` section (`0x73`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MessageProperties {
    /// Application-assigned message identifier.
    pub message_id: Option<MessageId>,
    /// Identity of the user responsible for creating the message.
    pub user_id: Option<Bytes>,
    /// Address of the target node.
    pub to: Option<String>,
    /// Common message subject.
    pub subject: Option<String>,
    /// Node address for replies.
    pub reply_to: Option<String>,
    /// Correlation identifier for request-reply patterns.
    pub correlation_id: Option<MessageId>,
    /// MIME content type symbol.
    pub content_type: Option<String>,
    /// MIME content encoding symbol.
    pub content_encoding: Option<String>,
    /// Absolute expiration timestamp (milliseconds since Unix epoch).
    pub absolute_expiry_time: Option<i64>,
    /// Message creation timestamp (milliseconds since Unix epoch).
    pub creation_time: Option<i64>,
    /// Group or session ID (e.g., Service Bus `SessionId`).
    pub group_id: Option<String>,
    /// Relative position within the group.
    pub group_sequence: Option<u32>,
    /// Group ID for replies.
    pub reply_to_group_id: Option<String>,
}

impl MessageProperties {
    /// Encodes this properties section as an AMQP described list (`0x73`).
    pub fn to_amqp_value(&self) -> AmqpValue {
        described_list(
            section_descriptor::PROPERTIES,
            vec![
                self.message_id
                    .as_ref()
                    .map_or(AmqpValue::Null, MessageId::to_amqp_value),
                self.user_id
                    .clone()
                    .map_or(AmqpValue::Null, AmqpValue::Binary),
                opt_str(self.to.as_deref()),
                opt_str(self.subject.as_deref()),
                opt_str(self.reply_to.as_deref()),
                self.correlation_id
                    .as_ref()
                    .map_or(AmqpValue::Null, MessageId::to_amqp_value),
                opt_symbol(self.content_type.as_deref()),
                opt_symbol(self.content_encoding.as_deref()),
                self.absolute_expiry_time
                    .map_or(AmqpValue::Null, AmqpValue::Timestamp),
                self.creation_time
                    .map_or(AmqpValue::Null, AmqpValue::Timestamp),
                opt_str(self.group_id.as_deref()),
                self.group_sequence.map_or(AmqpValue::Null, AmqpValue::Uint),
                opt_str(self.reply_to_group_id.as_deref()),
            ],
        )
    }

    /// Decodes a [`MessageProperties`] from the list body of a `0x73` section.
    pub fn from_list(items: Vec<AmqpValue>) -> Result<Self, ProtocolError> {
        let message_id = field_opt(&items, 0)
            .map(|v| MessageId::from_amqp_value(v, "message-id"))
            .transpose()?;
        let correlation_id = field_opt(&items, 5)
            .map(|v| MessageId::from_amqp_value(v, "correlation-id"))
            .transpose()?;
        let absolute_expiry_time = opt_timestamp_field(&items, 8, "absolute-expiry-time")?;
        let creation_time = opt_timestamp_field(&items, 9, "creation-time")?;

        Ok(Self {
            message_id,
            user_id: opt_binary_field(&items, 1, "properties", "user-id")?,
            to: opt_str_field(&items, 2, "properties", "to")?,
            subject: opt_str_field(&items, 3, "properties", "subject")?,
            reply_to: opt_str_field(&items, 4, "properties", "reply-to")?,
            correlation_id,
            content_type: opt_symbol_field(&items, 6, "properties", "content-type")?,
            content_encoding: opt_symbol_field(&items, 7, "properties", "content-encoding")?,
            absolute_expiry_time,
            creation_time,
            group_id: opt_str_field(&items, 10, "properties", "group-id")?,
            group_sequence: opt_u32_field(&items, 11, "properties", "group-sequence")?,
            reply_to_group_id: opt_str_field(&items, 12, "properties", "reply-to-group-id")?,
        })
    }
}

fn opt_timestamp_field(
    items: &[AmqpValue],
    idx: usize,
    field: &'static str,
) -> Result<Option<i64>, ProtocolError> {
    match field_opt(items, idx) {
        None => Ok(None),
        Some(AmqpValue::Timestamp(t)) => Ok(Some(*t)),
        Some(other) => Err(ProtocolError::InvalidFieldType {
            performative: "properties",
            field,
            detail: format!("expected timestamp, got {}", other.type_name()),
        }),
    }
}

/// Application data section variants of an AMQP 1.0 message.
#[derive(Debug, Clone, Default, PartialEq)]
pub enum MessageBody {
    /// One or more raw binary `data` (`0x75`) sections.
    Data(Vec<Bytes>),
    /// One or more `amqp-sequence` (`0x76`) list sections.
    Sequence(Vec<Vec<AmqpValue>>),
    /// A single typed `amqp-value` (`0x77`) section.
    Value(AmqpValue),
    /// Empty body (when no body section is present).
    #[default]
    Empty,
}

/// Complete AMQP 1.0 bare and annotated message (Part 3 Section 3.2).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct AmqpMessage {
    /// Delivery header (`0x70`).
    pub header: Option<MessageHeader>,
    /// Link-scoped delivery annotations (`0x71`).
    pub delivery_annotations: Option<Annotations>,
    /// End-to-end message annotations (`0x72`).
    pub message_annotations: Option<Annotations>,
    /// Immutable message properties (`0x73`).
    pub properties: Option<MessageProperties>,
    /// Application key-value metadata (`0x74`).
    pub application_properties: Option<ApplicationProperties>,
    /// Message payload (`0x75`, `0x76`, or `0x77`).
    pub body: MessageBody,
    /// Trailing message footer (`0x78`).
    pub footer: Option<Annotations>,
}

impl AmqpMessage {
    /// Creates a simple AMQP message carrying a single `Data` (`0x75`) section.
    pub fn with_data(data: impl Into<Bytes>) -> Self {
        Self {
            body: MessageBody::Data(vec![data.into()]),
            ..Self::default()
        }
    }

    /// Creates a simple AMQP message carrying an `AmqpValue` (`0x77`) section.
    pub fn with_value(value: AmqpValue) -> Self {
        Self {
            body: MessageBody::Value(value),
            ..Self::default()
        }
    }

    /// Encodes all present sections of this message into `buf`.
    pub fn encode(&self, buf: &mut BytesMut) -> Result<(), ProtocolError> {
        if let Some(header) = &self.header {
            header.to_amqp_value().encode(buf)?;
        }
        if let Some(da) = &self.delivery_annotations {
            AmqpValue::Described(
                Descriptor::Ulong(section_descriptor::DELIVERY_ANNOTATIONS),
                Box::new(AmqpValue::Map(da.clone())),
            )
            .encode(buf)?;
        }
        if let Some(ma) = &self.message_annotations {
            AmqpValue::Described(
                Descriptor::Ulong(section_descriptor::MESSAGE_ANNOTATIONS),
                Box::new(AmqpValue::Map(ma.clone())),
            )
            .encode(buf)?;
        }
        if let Some(props) = &self.properties {
            props.to_amqp_value().encode(buf)?;
        }
        if let Some(app_props) = &self.application_properties {
            let entries = app_props
                .iter()
                .map(|(k, v)| (AmqpValue::String(k.clone()), v.clone()))
                .collect();
            AmqpValue::Described(
                Descriptor::Ulong(section_descriptor::APPLICATION_PROPERTIES),
                Box::new(AmqpValue::Map(entries)),
            )
            .encode(buf)?;
        }
        match &self.body {
            MessageBody::Data(chunks) => {
                for chunk in chunks {
                    AmqpValue::Described(
                        Descriptor::Ulong(section_descriptor::DATA),
                        Box::new(AmqpValue::Binary(chunk.clone())),
                    )
                    .encode(buf)?;
                }
            }
            MessageBody::Sequence(seqs) => {
                for seq in seqs {
                    AmqpValue::Described(
                        Descriptor::Ulong(section_descriptor::AMQP_SEQUENCE),
                        Box::new(AmqpValue::List(seq.clone())),
                    )
                    .encode(buf)?;
                }
            }
            MessageBody::Value(val) => {
                AmqpValue::Described(
                    Descriptor::Ulong(section_descriptor::AMQP_VALUE),
                    Box::new(val.clone()),
                )
                .encode(buf)?;
            }
            MessageBody::Empty => {}
        }
        if let Some(footer) = &self.footer {
            AmqpValue::Described(
                Descriptor::Ulong(section_descriptor::FOOTER),
                Box::new(AmqpValue::Map(footer.clone())),
            )
            .encode(buf)?;
        }
        Ok(())
    }

    /// Encodes this message into a freshly allocated [`Bytes`] buffer.
    pub fn to_bytes(&self) -> Result<Bytes, ProtocolError> {
        let mut buf = BytesMut::new();
        self.encode(&mut buf)?;
        Ok(buf.freeze())
    }

    /// Decodes a sequence of AMQP 1.0 message sections from `buf`.
    pub fn decode(mut buf: Bytes) -> Result<Self, ProtocolError> {
        let mut msg = Self::default();
        let mut data_chunks: Vec<Bytes> = Vec::new();
        let mut sequences: Vec<Vec<AmqpValue>> = Vec::new();

        while buf.has_remaining() {
            let val = AmqpValue::decode(&mut buf)?;
            let (desc, inner) = expect_described(val, "message-section")?;

            if matches_descriptor(&desc, section_descriptor::HEADER, "amqp:header:list") {
                msg.header = Some(MessageHeader::from_list(expect_list(inner, "header")?)?);
            } else if matches_descriptor(
                &desc,
                section_descriptor::DELIVERY_ANNOTATIONS,
                "amqp:delivery-annotations:map",
            ) {
                msg.delivery_annotations = Some(expect_map(inner, "delivery-annotations")?);
            } else if matches_descriptor(
                &desc,
                section_descriptor::MESSAGE_ANNOTATIONS,
                "amqp:message-annotations:map",
            ) {
                msg.message_annotations = Some(expect_map(inner, "message-annotations")?);
            } else if matches_descriptor(
                &desc,
                section_descriptor::PROPERTIES,
                "amqp:properties:list",
            ) {
                msg.properties = Some(MessageProperties::from_list(expect_list(
                    inner,
                    "properties",
                )?)?);
            } else if matches_descriptor(
                &desc,
                section_descriptor::APPLICATION_PROPERTIES,
                "amqp:application-properties:map",
            ) {
                let entries = expect_map(inner, "application-properties")?;
                let mut app_props = Vec::with_capacity(entries.len());
                for (k, v) in entries {
                    match k {
                        AmqpValue::String(s) => app_props.push((s, v)),
                        other => {
                            return Err(ProtocolError::InvalidMessageSection(format!(
                                "application-properties key must be string, got {}",
                                other.type_name()
                            )));
                        }
                    }
                }
                msg.application_properties = Some(app_props);
            } else if matches_descriptor(&desc, section_descriptor::DATA, "amqp:data:binary") {
                match inner {
                    AmqpValue::Binary(b) => data_chunks.push(b),
                    other => {
                        return Err(ProtocolError::InvalidMessageSection(format!(
                            "data section must be binary, got {}",
                            other.type_name()
                        )));
                    }
                }
            } else if matches_descriptor(
                &desc,
                section_descriptor::AMQP_SEQUENCE,
                "amqp:amqp-sequence:list",
            ) {
                sequences.push(expect_list(inner, "amqp-sequence")?);
            } else if matches_descriptor(&desc, section_descriptor::AMQP_VALUE, "amqp:value:*") {
                msg.body = MessageBody::Value(inner);
            } else if matches_descriptor(&desc, section_descriptor::FOOTER, "amqp:footer:map") {
                msg.footer = Some(expect_map(inner, "footer")?);
            } else {
                return Err(ProtocolError::UnknownDescriptor(format!("{desc:?}")));
            }
        }

        if !data_chunks.is_empty() {
            msg.body = MessageBody::Data(data_chunks);
        } else if !sequences.is_empty() {
            msg.body = MessageBody::Sequence(sequences);
        }

        Ok(msg)
    }
}

fn expect_map(
    val: AmqpValue,
    section: &'static str,
) -> Result<Vec<(AmqpValue, AmqpValue)>, ProtocolError> {
    match val {
        AmqpValue::Map(entries) => Ok(entries),
        other => Err(ProtocolError::InvalidMessageSection(format!(
            "{section} section must be map, got {}",
            other.type_name()
        ))),
    }
}
