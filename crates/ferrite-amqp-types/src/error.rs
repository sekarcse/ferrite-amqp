use thiserror::Error;

/// Errors produced when encoding or decoding AMQP 1.0 wire types.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum TypeError {
    /// Input buffer ended before the expected number of bytes was available.
    #[error("unexpected end of input: needed {needed} bytes, only {available} available")]
    UnexpectedEof {
        /// Number of bytes required to continue decoding.
        needed: usize,
        /// Number of bytes remaining in the buffer.
        available: usize,
    },

    /// Encountered an unrecognized AMQP 1.0 format code.
    #[error("unknown AMQP format code: 0x{0:02x}")]
    UnknownFormatCode(u8),

    /// A `boolean` (`0x56`) body byte was neither `0x00` nor `0x01`.
    #[error("invalid boolean byte value: 0x{0:02x}")]
    InvalidBoolean(u8),

    /// A UTF-8 string contained invalid byte sequences.
    #[error("invalid UTF-8 string: {0}")]
    InvalidUtf8(#[from] std::str::Utf8Error),

    /// An AMQP symbol contained non-ASCII bytes.
    #[error("AMQP symbol must contain only ASCII characters")]
    NonAsciiSymbol,

    /// A described type descriptor was not a `ulong` or `symbol`.
    #[error("invalid descriptor type: expected ulong or symbol")]
    InvalidDescriptor,

    /// A map compound header declared an odd item count.
    #[error("map count must be even, got {0}")]
    OddMapCount(u32),

    /// A compound type's declared byte size was smaller than its count field.
    #[error("invalid compound size {size}: must be at least {min}")]
    InvalidCompoundSize {
        /// Declared byte size from the wire header.
        size: u32,
        /// Minimum valid size for the compound header.
        min: u32,
    },

    /// Compound payload bytes did not match the declared item count or size.
    #[error("compound length mismatch: trailing or misaligned bytes in container")]
    CompoundLengthMismatch,

    /// Attempted to encode an array containing elements of incompatible types.
    #[error("cannot encode heterogeneous AMQP array")]
    HeterogeneousArray,

    /// A variable-length or compound value exceeded the 32-bit wire length limit.
    #[error("value length {0} exceeds 32-bit AMQP wire limit")]
    LengthOverflow(usize),

    /// Nesting depth of compound or described types exceeded the safety limit.
    #[error("maximum type nesting depth ({0}) exceeded")]
    NestingLimitExceeded(usize),

    /// Zero-width array count exceeded the safety limit.
    #[error("array element count {0} exceeds safety limit")]
    ArrayCountLimitExceeded(u32),

    /// Decoded value did not match the expected AMQP type.
    #[error("unexpected AMQP type: expected {expected}, got {actual}")]
    UnexpectedType {
        /// Expected type name.
        expected: &'static str,
        /// Actual decoded type name.
        actual: &'static str,
    },
}
