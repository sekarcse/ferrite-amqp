use bytes::Bytes;

/// Standard OASIS AMQP 1.0 binary format codes.
pub mod format_code {
    /// Described type constructor prefix.
    pub const DESCRIBED: u8 = 0x00;

    /// Null value (0 bytes).
    pub const NULL: u8 = 0x40;
    /// Boolean true (0 bytes).
    pub const BOOLEAN_TRUE: u8 = 0x41;
    /// Boolean false (0 bytes).
    pub const BOOLEAN_FALSE: u8 = 0x42;
    /// Boolean (1 byte: `0x00` or `0x01`).
    pub const BOOLEAN: u8 = 0x56;

    /// Unsigned 8-bit integer (1 byte).
    pub const UBYTE: u8 = 0x50;
    /// Unsigned 16-bit integer (2 bytes BE).
    pub const USHORT: u8 = 0x60;
    /// Unsigned 32-bit integer zero (0 bytes).
    pub const UINT0: u8 = 0x43;
    /// Unsigned 32-bit integer in `0..=255` (1 byte).
    pub const SMALLUINT: u8 = 0x52;
    /// Unsigned 32-bit integer (4 bytes BE).
    pub const UINT: u8 = 0x70;
    /// Unsigned 64-bit integer zero (0 bytes).
    pub const ULONG0: u8 = 0x44;
    /// Unsigned 64-bit integer in `0..=255` (1 byte).
    pub const SMALLULONG: u8 = 0x53;
    /// Unsigned 64-bit integer (8 bytes BE).
    pub const ULONG: u8 = 0x80;

    /// Signed 8-bit integer (1 byte).
    pub const BYTE: u8 = 0x51;
    /// Signed 16-bit integer (2 bytes BE).
    pub const SHORT: u8 = 0x61;
    /// Signed 32-bit integer in `-128..=127` (1 byte).
    pub const SMALLINT: u8 = 0x54;
    /// Signed 32-bit integer (4 bytes BE).
    pub const INT: u8 = 0x71;
    /// Signed 64-bit integer in `-128..=127` (1 byte).
    pub const SMALLLONG: u8 = 0x55;
    /// Signed 64-bit integer (8 bytes BE).
    pub const LONG: u8 = 0x81;

    /// 32-bit IEEE 754 float (4 bytes BE).
    pub const FLOAT: u8 = 0x72;
    /// 64-bit IEEE 754 double (8 bytes BE).
    pub const DOUBLE: u8 = 0x82;
    /// 64-bit millisecond Unix timestamp (8 bytes BE).
    pub const TIMESTAMP: u8 = 0x83;
    /// 128-bit UUID (16 bytes).
    pub const UUID: u8 = 0x98;

    /// Variable-width binary up to 255 bytes (1-byte length).
    pub const VBIN8: u8 = 0xa0;
    /// Variable-width binary up to `u32::MAX` bytes (4-byte length).
    pub const VBIN32: u8 = 0xb0;
    /// Variable-width UTF-8 string up to 255 bytes (1-byte length).
    pub const STR8_UTF8: u8 = 0xa1;
    /// Variable-width UTF-8 string up to `u32::MAX` bytes (4-byte length).
    pub const STR32_UTF8: u8 = 0xb1;
    /// Variable-width ASCII symbol up to 255 bytes (1-byte length).
    pub const SYM8: u8 = 0xa3;
    /// Variable-width ASCII symbol up to `u32::MAX` bytes (4-byte length).
    pub const SYM32: u8 = 0xb3;

    /// Empty list (0 bytes).
    pub const LIST0: u8 = 0x45;
    /// List with 1-byte size and 1-byte count.
    pub const LIST8: u8 = 0xc0;
    /// List with 4-byte size and 4-byte count.
    pub const LIST32: u8 = 0xd0;

    /// Map with 1-byte size and 1-byte count.
    pub const MAP8: u8 = 0xc1;
    /// Map with 4-byte size and 4-byte count.
    pub const MAP32: u8 = 0xd1;

    /// Array with 1-byte size and 1-byte count.
    pub const ARRAY8: u8 = 0xe0;
    /// Array with 4-byte size and 4-byte count.
    pub const ARRAY32: u8 = 0xf0;
}

/// Descriptor for an AMQP 1.0 described type (`0x00`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Descriptor {
    /// Numeric descriptor (`ulong`).
    Ulong(u64),
    /// Symbolic descriptor (`symbol`).
    Symbol(String),
}

impl Descriptor {
    /// Returns the numeric code if this is a [`Descriptor::Ulong`].
    pub fn as_ulong(&self) -> Option<u64> {
        match self {
            Self::Ulong(v) => Some(*v),
            Self::Symbol(_) => None,
        }
    }

    /// Returns the symbolic name if this is a [`Descriptor::Symbol`].
    pub fn as_symbol(&self) -> Option<&str> {
        match self {
            Self::Symbol(s) => Some(s),
            Self::Ulong(_) => None,
        }
    }
}

impl From<u64> for Descriptor {
    fn from(value: u64) -> Self {
        Self::Ulong(value)
    }
}

impl From<&str> for Descriptor {
    fn from(value: &str) -> Self {
        Self::Symbol(value.to_owned())
    }
}

impl From<String> for Descriptor {
    fn from(value: String) -> Self {
        Self::Symbol(value)
    }
}

/// Complete OASIS AMQP 1.0 dynamic value representation.
#[derive(Debug, Clone, PartialEq)]
pub enum AmqpValue {
    /// Null (`0x40`).
    Null,
    /// Boolean (`0x56`, `0x41`, `0x42`).
    Boolean(bool),
    /// Unsigned 8-bit integer (`0x50`).
    Ubyte(u8),
    /// Unsigned 16-bit integer (`0x60`).
    Ushort(u16),
    /// Unsigned 32-bit integer (`0x70`, `0x52`, `0x43`).
    Uint(u32),
    /// Unsigned 64-bit integer (`0x80`, `0x53`, `0x44`).
    Ulong(u64),
    /// Signed 8-bit integer (`0x51`).
    Byte(i8),
    /// Signed 16-bit integer (`0x61`).
    Short(i16),
    /// Signed 32-bit integer (`0x71`, `0x54`).
    Int(i32),
    /// Signed 64-bit integer (`0x81`, `0x55`).
    Long(i64),
    /// 32-bit IEEE 754 floating-point number (`0x72`).
    Float(f32),
    /// 64-bit IEEE 754 floating-point number (`0x82`).
    Double(f64),
    /// Millisecond-precision UTC timestamp (`0x83`).
    Timestamp(i64),
    /// 128-bit UUID (`0x98`).
    Uuid([u8; 16]),
    /// Variable-width raw binary data (`0xa0`, `0xb0`).
    Binary(Bytes),
    /// Variable-width UTF-8 string (`0xa1`, `0xb1`).
    String(String),
    /// Variable-width ASCII symbol (`0xa3`, `0xb3`).
    Symbol(String),
    /// Heterogeneous sequence (`0x45`, `0xc0`, `0xd0`).
    List(Vec<AmqpValue>),
    /// Key-value mapping (`0xc1`, `0xd1`).
    Map(Vec<(AmqpValue, AmqpValue)>),
    /// Homogeneous sequence (`0xe0`, `0xf0`).
    Array(Vec<AmqpValue>),
    /// Described type (`0x00`).
    Described(Descriptor, Box<AmqpValue>),
}

impl AmqpValue {
    /// Returns the human-readable AMQP type name for this value.
    pub fn type_name(&self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Boolean(_) => "boolean",
            Self::Ubyte(_) => "ubyte",
            Self::Ushort(_) => "ushort",
            Self::Uint(_) => "uint",
            Self::Ulong(_) => "ulong",
            Self::Byte(_) => "byte",
            Self::Short(_) => "short",
            Self::Int(_) => "int",
            Self::Long(_) => "long",
            Self::Float(_) => "float",
            Self::Double(_) => "double",
            Self::Timestamp(_) => "timestamp",
            Self::Uuid(_) => "uuid",
            Self::Binary(_) => "binary",
            Self::String(_) => "string",
            Self::Symbol(_) => "symbol",
            Self::List(_) => "list",
            Self::Map(_) => "map",
            Self::Array(_) => "array",
            Self::Described(_, _) => "described",
        }
    }

    /// Returns `true` if this value is [`AmqpValue::Null`].
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    /// Returns the inner `bool` if this is [`AmqpValue::Boolean`].
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Boolean(v) => Some(*v),
            _ => None,
        }
    }

    /// Returns the inner `u8` if this is [`AmqpValue::Ubyte`].
    pub fn as_u8(&self) -> Option<u8> {
        match self {
            Self::Ubyte(v) => Some(*v),
            _ => None,
        }
    }

    /// Returns the inner `u16` if this is [`AmqpValue::Ushort`].
    pub fn as_u16(&self) -> Option<u16> {
        match self {
            Self::Ushort(v) => Some(*v),
            _ => None,
        }
    }

    /// Returns the inner `u32` if this is [`AmqpValue::Uint`].
    pub fn as_u32(&self) -> Option<u32> {
        match self {
            Self::Uint(v) => Some(*v),
            _ => None,
        }
    }

    /// Returns the inner `u64` if this is [`AmqpValue::Ulong`].
    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Self::Ulong(v) => Some(*v),
            _ => None,
        }
    }

    /// Returns the inner `i8` if this is [`AmqpValue::Byte`].
    pub fn as_i8(&self) -> Option<i8> {
        match self {
            Self::Byte(v) => Some(*v),
            _ => None,
        }
    }

    /// Returns the inner `i16` if this is [`AmqpValue::Short`].
    pub fn as_i16(&self) -> Option<i16> {
        match self {
            Self::Short(v) => Some(*v),
            _ => None,
        }
    }

    /// Returns the inner `i32` if this is [`AmqpValue::Int`].
    pub fn as_i32(&self) -> Option<i32> {
        match self {
            Self::Int(v) => Some(*v),
            _ => None,
        }
    }

    /// Returns the inner `i64` if this is [`AmqpValue::Long`].
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Long(v) => Some(*v),
            _ => None,
        }
    }

    /// Returns the inner `f32` if this is [`AmqpValue::Float`].
    pub fn as_f32(&self) -> Option<f32> {
        match self {
            Self::Float(v) => Some(*v),
            _ => None,
        }
    }

    /// Returns the inner `f64` if this is [`AmqpValue::Double`].
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Double(v) => Some(*v),
            _ => None,
        }
    }

    /// Returns the inner timestamp (`i64` ms) if this is [`AmqpValue::Timestamp`].
    pub fn as_timestamp(&self) -> Option<i64> {
        match self {
            Self::Timestamp(v) => Some(*v),
            _ => None,
        }
    }

    /// Returns the inner UUID bytes if this is [`AmqpValue::Uuid`].
    pub fn as_uuid(&self) -> Option<[u8; 16]> {
        match self {
            Self::Uuid(v) => Some(*v),
            _ => None,
        }
    }

    /// Returns the inner [`Bytes`] slice if this is [`AmqpValue::Binary`].
    pub fn as_binary(&self) -> Option<&Bytes> {
        match self {
            Self::Binary(b) => Some(b),
            _ => None,
        }
    }

    /// Returns the inner string slice if this is [`AmqpValue::String`].
    pub fn as_string(&self) -> Option<&str> {
        match self {
            Self::String(s) => Some(s),
            _ => None,
        }
    }

    /// Returns the inner symbol slice if this is [`AmqpValue::Symbol`].
    pub fn as_symbol(&self) -> Option<&str> {
        match self {
            Self::Symbol(s) => Some(s),
            _ => None,
        }
    }

    /// Returns the inner slice if this is [`AmqpValue::List`].
    pub fn as_list(&self) -> Option<&[AmqpValue]> {
        match self {
            Self::List(items) => Some(items),
            _ => None,
        }
    }

    /// Returns the inner entries if this is [`AmqpValue::Map`].
    pub fn as_map(&self) -> Option<&[(AmqpValue, AmqpValue)]> {
        match self {
            Self::Map(entries) => Some(entries),
            _ => None,
        }
    }

    /// Returns the inner slice if this is [`AmqpValue::Array`].
    pub fn as_array(&self) -> Option<&[AmqpValue]> {
        match self {
            Self::Array(items) => Some(items),
            _ => None,
        }
    }

    /// Returns the descriptor and inner value if this is [`AmqpValue::Described`].
    pub fn as_described(&self) -> Option<(&Descriptor, &AmqpValue)> {
        match self {
            Self::Described(desc, val) => Some((desc, val)),
            _ => None,
        }
    }
}

impl From<bool> for AmqpValue {
    fn from(v: bool) -> Self {
        Self::Boolean(v)
    }
}

impl From<u8> for AmqpValue {
    fn from(v: u8) -> Self {
        Self::Ubyte(v)
    }
}

impl From<u16> for AmqpValue {
    fn from(v: u16) -> Self {
        Self::Ushort(v)
    }
}

impl From<u32> for AmqpValue {
    fn from(v: u32) -> Self {
        Self::Uint(v)
    }
}

impl From<u64> for AmqpValue {
    fn from(v: u64) -> Self {
        Self::Ulong(v)
    }
}

impl From<i8> for AmqpValue {
    fn from(v: i8) -> Self {
        Self::Byte(v)
    }
}

impl From<i16> for AmqpValue {
    fn from(v: i16) -> Self {
        Self::Short(v)
    }
}

impl From<i32> for AmqpValue {
    fn from(v: i32) -> Self {
        Self::Int(v)
    }
}

impl From<i64> for AmqpValue {
    fn from(v: i64) -> Self {
        Self::Long(v)
    }
}

impl From<f32> for AmqpValue {
    fn from(v: f32) -> Self {
        Self::Float(v)
    }
}

impl From<f64> for AmqpValue {
    fn from(v: f64) -> Self {
        Self::Double(v)
    }
}

impl From<[u8; 16]> for AmqpValue {
    fn from(v: [u8; 16]) -> Self {
        Self::Uuid(v)
    }
}

impl From<Bytes> for AmqpValue {
    fn from(v: Bytes) -> Self {
        Self::Binary(v)
    }
}

impl From<String> for AmqpValue {
    fn from(v: String) -> Self {
        Self::String(v)
    }
}

impl From<&str> for AmqpValue {
    fn from(v: &str) -> Self {
        Self::String(v.to_owned())
    }
}

impl From<Vec<AmqpValue>> for AmqpValue {
    fn from(v: Vec<AmqpValue>) -> Self {
        Self::List(v)
    }
}
