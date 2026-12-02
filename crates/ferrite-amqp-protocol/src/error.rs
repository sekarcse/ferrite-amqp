use ferrite_amqp_types::TypeError;
use thiserror::Error;

/// Errors produced by AMQP 1.0 framing, performative codecs, or protocol state machines.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ProtocolError {
    /// Underlying AMQP type encoding or decoding error.
    #[error("type codec error: {0}")]
    Type(#[from] TypeError),

    /// Received an invalid 8-byte AMQP protocol header.
    #[error("invalid AMQP protocol header: {0:02x?}")]
    InvalidProtocolHeader([u8; 8]),

    /// Received a protocol header with an unexpected protocol ID.
    #[error("unexpected protocol id: expected 0x{expected:02x}, got 0x{actual:02x}")]
    UnsupportedProtocolId {
        /// Expected protocol ID (`0x00` for AMQP, `0x03` for SASL).
        expected: u8,
        /// Received protocol ID.
        actual: u8,
    },

    /// Frame size header was smaller than `doff * 4`.
    #[error("invalid frame size {size}: minimum for data offset is {min}")]
    InvalidFrameSize {
        /// Declared total frame size.
        size: u32,
        /// Minimum size (`doff * 4`).
        min: u32,
    },

    /// Frame size exceeded the negotiated `max-frame-size`.
    #[error("frame size {size} exceeds negotiated maximum {max}")]
    FrameTooLarge {
        /// Declared frame size.
        size: u32,
        /// Configured or negotiated maximum frame size.
        max: u32,
    },

    /// Frame data offset (`doff`) was less than 2 (8 bytes).
    #[error("invalid frame data offset {0}: must be at least 2")]
    InvalidDataOffset(u8),

    /// Encountered an unrecognized frame type byte.
    #[error("unknown AMQP frame type: 0x{0:02x}")]
    UnknownFrameType(u8),

    /// Encountered an unknown described type descriptor.
    #[error("unknown performative or section descriptor: {0}")]
    UnknownDescriptor(String),

    /// A mandatory field in a performative or section was missing or null.
    #[error("missing mandatory field '{field}' in {performative}")]
    MissingField {
        /// Name of the performative or section.
        performative: &'static str,
        /// Name of the missing field.
        field: &'static str,
    },

    /// A field in a performative or section had an unexpected AMQP type.
    #[error("invalid field '{field}' in {performative}: {detail}")]
    InvalidFieldType {
        /// Name of the performative or section.
        performative: &'static str,
        /// Name of the field.
        field: &'static str,
        /// Description of the mismatch.
        detail: String,
    },

    /// Encountered an invalid SASL outcome code.
    #[error("invalid SASL outcome code: {0}")]
    InvalidSaslCode(u8),

    /// Encountered an invalid settlement mode byte.
    #[error("invalid settlement mode value: {0}")]
    InvalidSettleMode(u8),

    /// Encountered an unexpected or malformed AMQP message section.
    #[error("invalid AMQP message section: {0}")]
    InvalidMessageSection(String),

    /// Received a frame that is illegal in the current protocol state.
    #[error("invalid state transition in state {state} on {event}")]
    InvalidStateTransition {
        /// Current state name.
        state: String,
        /// Event or frame that triggered the error.
        event: String,
    },

    /// Referenced an unknown session channel.
    #[error("unknown session channel: {0}")]
    UnknownChannel(u16),

    /// Attempted to begin a session on an already active channel.
    #[error("session channel already active: {0}")]
    DuplicateChannel(u16),

    /// Referenced an unknown link handle.
    #[error("unknown link handle: {0}")]
    UnknownHandle(u32),

    /// Attempted to attach a link with an already active handle.
    #[error("link handle already active: {0}")]
    DuplicateHandle(u32),

    /// Attempted to attach a link with a name already active on the session.
    #[error("duplicate link name on session: {0}")]
    DuplicateLinkName(String),

    /// Attempted to send a transfer without sufficient link credit.
    #[error("insufficient link credit on handle {handle}")]
    InsufficientCredit {
        /// Link handle lacking credit.
        handle: u32,
    },

    /// Attempted to exceed the session's outgoing or incoming window.
    #[error("session flow window exceeded on channel {channel}")]
    SessionWindowExceeded {
        /// Session channel ID.
        channel: u16,
    },

    /// SASL authentication failed with a non-zero outcome code.
    #[error("SASL authentication failed with code {0}")]
    SaslFailed(u8),

    /// Client or server requested an unsupported SASL mechanism.
    #[error("unsupported SASL mechanism: {0}")]
    UnsupportedSaslMechanism(String),

    /// Frame size exceeded the 32-bit wire limit during encoding.
    #[error("encoded frame length {0} exceeds u32::MAX")]
    FrameLengthOverflow(usize),
}
