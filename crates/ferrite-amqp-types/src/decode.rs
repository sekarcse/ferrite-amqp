use bytes::{Buf, Bytes};

use crate::error::TypeError;
use crate::value::{AmqpValue, Descriptor, format_code};

const MAX_NESTING_DEPTH: usize = 64;
const MAX_ZERO_WIDTH_ARRAY_LEN: u32 = 1_048_576;

/// Trait for decoding types from AMQP 1.0 wire representation.
pub trait Decode: Sized {
    /// Decodes an instance of `Self` from the front of `buf`, advancing it.
    fn decode(buf: &mut Bytes) -> Result<Self, TypeError>;
}

impl Decode for AmqpValue {
    fn decode(buf: &mut Bytes) -> Result<Self, TypeError> {
        decode_value(buf, 0)
    }
}

impl Decode for Descriptor {
    fn decode(buf: &mut Bytes) -> Result<Self, TypeError> {
        decode_descriptor(buf, 0)
    }
}

impl Decode for bool {
    fn decode(buf: &mut Bytes) -> Result<Self, TypeError> {
        let val = AmqpValue::decode(buf)?;
        val.as_bool().ok_or(TypeError::UnexpectedType {
            expected: "boolean",
            actual: val.type_name(),
        })
    }
}

impl Decode for u8 {
    fn decode(buf: &mut Bytes) -> Result<Self, TypeError> {
        let val = AmqpValue::decode(buf)?;
        val.as_u8().ok_or(TypeError::UnexpectedType {
            expected: "ubyte",
            actual: val.type_name(),
        })
    }
}

impl Decode for u16 {
    fn decode(buf: &mut Bytes) -> Result<Self, TypeError> {
        let val = AmqpValue::decode(buf)?;
        val.as_u16().ok_or(TypeError::UnexpectedType {
            expected: "ushort",
            actual: val.type_name(),
        })
    }
}

impl Decode for u32 {
    fn decode(buf: &mut Bytes) -> Result<Self, TypeError> {
        let val = AmqpValue::decode(buf)?;
        val.as_u32().ok_or(TypeError::UnexpectedType {
            expected: "uint",
            actual: val.type_name(),
        })
    }
}

impl Decode for u64 {
    fn decode(buf: &mut Bytes) -> Result<Self, TypeError> {
        let val = AmqpValue::decode(buf)?;
        val.as_u64().ok_or(TypeError::UnexpectedType {
            expected: "ulong",
            actual: val.type_name(),
        })
    }
}

impl Decode for i8 {
    fn decode(buf: &mut Bytes) -> Result<Self, TypeError> {
        let val = AmqpValue::decode(buf)?;
        val.as_i8().ok_or(TypeError::UnexpectedType {
            expected: "byte",
            actual: val.type_name(),
        })
    }
}

impl Decode for i16 {
    fn decode(buf: &mut Bytes) -> Result<Self, TypeError> {
        let val = AmqpValue::decode(buf)?;
        val.as_i16().ok_or(TypeError::UnexpectedType {
            expected: "short",
            actual: val.type_name(),
        })
    }
}

impl Decode for i32 {
    fn decode(buf: &mut Bytes) -> Result<Self, TypeError> {
        let val = AmqpValue::decode(buf)?;
        val.as_i32().ok_or(TypeError::UnexpectedType {
            expected: "int",
            actual: val.type_name(),
        })
    }
}

impl Decode for i64 {
    fn decode(buf: &mut Bytes) -> Result<Self, TypeError> {
        let val = AmqpValue::decode(buf)?;
        val.as_i64().ok_or(TypeError::UnexpectedType {
            expected: "long",
            actual: val.type_name(),
        })
    }
}

impl Decode for f32 {
    fn decode(buf: &mut Bytes) -> Result<Self, TypeError> {
        let val = AmqpValue::decode(buf)?;
        val.as_f32().ok_or(TypeError::UnexpectedType {
            expected: "float",
            actual: val.type_name(),
        })
    }
}

impl Decode for f64 {
    fn decode(buf: &mut Bytes) -> Result<Self, TypeError> {
        let val = AmqpValue::decode(buf)?;
        val.as_f64().ok_or(TypeError::UnexpectedType {
            expected: "double",
            actual: val.type_name(),
        })
    }
}

impl Decode for [u8; 16] {
    fn decode(buf: &mut Bytes) -> Result<Self, TypeError> {
        let val = AmqpValue::decode(buf)?;
        val.as_uuid().ok_or(TypeError::UnexpectedType {
            expected: "uuid",
            actual: val.type_name(),
        })
    }
}

impl Decode for Bytes {
    fn decode(buf: &mut Bytes) -> Result<Self, TypeError> {
        let val = AmqpValue::decode(buf)?;
        match val {
            AmqpValue::Binary(b) => Ok(b),
            other => Err(TypeError::UnexpectedType {
                expected: "binary",
                actual: other.type_name(),
            }),
        }
    }
}

impl Decode for String {
    fn decode(buf: &mut Bytes) -> Result<Self, TypeError> {
        let val = AmqpValue::decode(buf)?;
        match val {
            AmqpValue::String(s) => Ok(s),
            other => Err(TypeError::UnexpectedType {
                expected: "string",
                actual: other.type_name(),
            }),
        }
    }
}

#[derive(Debug, Clone)]
enum Constructor {
    Primitive(u8),
    Described(Descriptor, Box<Constructor>),
}

impl Constructor {
    fn is_zero_width(&self) -> bool {
        match self {
            Self::Primitive(code) => matches!(
                *code,
                format_code::NULL
                    | format_code::BOOLEAN_TRUE
                    | format_code::BOOLEAN_FALSE
                    | format_code::UINT0
                    | format_code::ULONG0
                    | format_code::LIST0
            ),
            Self::Described(_, inner) => inner.is_zero_width(),
        }
    }
}

fn ensure_len(buf: &Bytes, needed: usize) -> Result<(), TypeError> {
    let available = buf.remaining();
    if available < needed {
        Err(TypeError::UnexpectedEof { needed, available })
    } else {
        Ok(())
    }
}

fn read_u8(buf: &mut Bytes) -> Result<u8, TypeError> {
    ensure_len(buf, 1)?;
    Ok(buf.get_u8())
}

fn read_u16(buf: &mut Bytes) -> Result<u16, TypeError> {
    ensure_len(buf, 2)?;
    Ok(buf.get_u16())
}

fn read_u32(buf: &mut Bytes) -> Result<u32, TypeError> {
    ensure_len(buf, 4)?;
    Ok(buf.get_u32())
}

fn read_u64(buf: &mut Bytes) -> Result<u64, TypeError> {
    ensure_len(buf, 8)?;
    Ok(buf.get_u64())
}

fn read_i8(buf: &mut Bytes) -> Result<i8, TypeError> {
    ensure_len(buf, 1)?;
    Ok(buf.get_i8())
}

fn read_i16(buf: &mut Bytes) -> Result<i16, TypeError> {
    ensure_len(buf, 2)?;
    Ok(buf.get_i16())
}

fn read_i32(buf: &mut Bytes) -> Result<i32, TypeError> {
    ensure_len(buf, 4)?;
    Ok(buf.get_i32())
}

fn read_i64(buf: &mut Bytes) -> Result<i64, TypeError> {
    ensure_len(buf, 8)?;
    Ok(buf.get_i64())
}

fn read_f32(buf: &mut Bytes) -> Result<f32, TypeError> {
    ensure_len(buf, 4)?;
    Ok(buf.get_f32())
}

fn read_f64(buf: &mut Bytes) -> Result<f64, TypeError> {
    ensure_len(buf, 8)?;
    Ok(buf.get_f64())
}

fn check_depth(depth: usize) -> Result<(), TypeError> {
    if depth > MAX_NESTING_DEPTH {
        Err(TypeError::NestingLimitExceeded(MAX_NESTING_DEPTH))
    } else {
        Ok(())
    }
}

fn decode_descriptor(buf: &mut Bytes, depth: usize) -> Result<Descriptor, TypeError> {
    check_depth(depth)?;
    let val = decode_value(buf, depth + 1)?;
    match val {
        AmqpValue::Ulong(v) => Ok(Descriptor::Ulong(v)),
        AmqpValue::Symbol(s) => Ok(Descriptor::Symbol(s)),
        _ => Err(TypeError::InvalidDescriptor),
    }
}

fn decode_constructor(buf: &mut Bytes, depth: usize) -> Result<Constructor, TypeError> {
    check_depth(depth)?;
    let code = read_u8(buf)?;
    if code == format_code::DESCRIBED {
        let desc = decode_descriptor(buf, depth + 1)?;
        let inner = decode_constructor(buf, depth + 1)?;
        Ok(Constructor::Described(desc, Box::new(inner)))
    } else {
        Ok(Constructor::Primitive(code))
    }
}

fn decode_with_constructor(
    ctor: &Constructor,
    buf: &mut Bytes,
    depth: usize,
) -> Result<AmqpValue, TypeError> {
    check_depth(depth)?;
    match ctor {
        Constructor::Primitive(code) => decode_body(*code, buf, depth),
        Constructor::Described(desc, inner) => {
            let val = decode_with_constructor(inner, buf, depth + 1)?;
            Ok(AmqpValue::Described(desc.clone(), Box::new(val)))
        }
    }
}

fn decode_value(buf: &mut Bytes, depth: usize) -> Result<AmqpValue, TypeError> {
    check_depth(depth)?;
    let code = read_u8(buf)?;
    if code == format_code::DESCRIBED {
        let desc = decode_descriptor(buf, depth + 1)?;
        let inner = decode_value(buf, depth + 1)?;
        Ok(AmqpValue::Described(desc, Box::new(inner)))
    } else {
        decode_body(code, buf, depth)
    }
}

fn decode_body(code: u8, buf: &mut Bytes, depth: usize) -> Result<AmqpValue, TypeError> {
    match code {
        format_code::NULL => Ok(AmqpValue::Null),
        format_code::BOOLEAN_TRUE => Ok(AmqpValue::Boolean(true)),
        format_code::BOOLEAN_FALSE => Ok(AmqpValue::Boolean(false)),
        format_code::BOOLEAN => match read_u8(buf)? {
            0x00 => Ok(AmqpValue::Boolean(false)),
            0x01 => Ok(AmqpValue::Boolean(true)),
            other => Err(TypeError::InvalidBoolean(other)),
        },
        format_code::UBYTE => Ok(AmqpValue::Ubyte(read_u8(buf)?)),
        format_code::USHORT => Ok(AmqpValue::Ushort(read_u16(buf)?)),
        format_code::UINT0 => Ok(AmqpValue::Uint(0)),
        format_code::SMALLUINT => Ok(AmqpValue::Uint(u32::from(read_u8(buf)?))),
        format_code::UINT => Ok(AmqpValue::Uint(read_u32(buf)?)),
        format_code::ULONG0 => Ok(AmqpValue::Ulong(0)),
        format_code::SMALLULONG => Ok(AmqpValue::Ulong(u64::from(read_u8(buf)?))),
        format_code::ULONG => Ok(AmqpValue::Ulong(read_u64(buf)?)),
        format_code::BYTE => Ok(AmqpValue::Byte(read_i8(buf)?)),
        format_code::SHORT => Ok(AmqpValue::Short(read_i16(buf)?)),
        format_code::SMALLINT => Ok(AmqpValue::Int(i32::from(read_i8(buf)?))),
        format_code::INT => Ok(AmqpValue::Int(read_i32(buf)?)),
        format_code::SMALLLONG => Ok(AmqpValue::Long(i64::from(read_i8(buf)?))),
        format_code::LONG => Ok(AmqpValue::Long(read_i64(buf)?)),
        format_code::FLOAT => Ok(AmqpValue::Float(read_f32(buf)?)),
        format_code::DOUBLE => Ok(AmqpValue::Double(read_f64(buf)?)),
        format_code::TIMESTAMP => Ok(AmqpValue::Timestamp(read_i64(buf)?)),
        format_code::UUID => {
            ensure_len(buf, 16)?;
            let mut uuid = [0u8; 16];
            buf.copy_to_slice(&mut uuid);
            Ok(AmqpValue::Uuid(uuid))
        }
        format_code::VBIN8 => {
            let len = usize::from(read_u8(buf)?);
            ensure_len(buf, len)?;
            Ok(AmqpValue::Binary(buf.split_to(len)))
        }
        format_code::VBIN32 => {
            let len = read_u32(buf)? as usize;
            ensure_len(buf, len)?;
            Ok(AmqpValue::Binary(buf.split_to(len)))
        }
        format_code::STR8_UTF8 => {
            let len = usize::from(read_u8(buf)?);
            Ok(AmqpValue::String(read_utf8(buf, len)?))
        }
        format_code::STR32_UTF8 => {
            let len = read_u32(buf)? as usize;
            Ok(AmqpValue::String(read_utf8(buf, len)?))
        }
        format_code::SYM8 => {
            let len = usize::from(read_u8(buf)?);
            Ok(AmqpValue::Symbol(read_ascii_symbol(buf, len)?))
        }
        format_code::SYM32 => {
            let len = read_u32(buf)? as usize;
            Ok(AmqpValue::Symbol(read_ascii_symbol(buf, len)?))
        }
        format_code::LIST0 => Ok(AmqpValue::List(Vec::new())),
        format_code::LIST8 => decode_list(buf, false, depth),
        format_code::LIST32 => decode_list(buf, true, depth),
        format_code::MAP8 => decode_map(buf, false, depth),
        format_code::MAP32 => decode_map(buf, true, depth),
        format_code::ARRAY8 => decode_array(buf, false, depth),
        format_code::ARRAY32 => decode_array(buf, true, depth),
        other => Err(TypeError::UnknownFormatCode(other)),
    }
}

fn read_utf8(buf: &mut Bytes, len: usize) -> Result<String, TypeError> {
    ensure_len(buf, len)?;
    let slice = buf.split_to(len);
    let s = std::str::from_utf8(&slice)?;
    Ok(s.to_owned())
}

fn read_ascii_symbol(buf: &mut Bytes, len: usize) -> Result<String, TypeError> {
    let s = read_utf8(buf, len)?;
    if !s.is_ascii() {
        return Err(TypeError::NonAsciiSymbol);
    }
    Ok(s)
}

fn read_compound_slice(buf: &mut Bytes, is_32: bool) -> Result<(u32, Bytes), TypeError> {
    if is_32 {
        let size = read_u32(buf)?;
        if size < 4 {
            return Err(TypeError::InvalidCompoundSize { size, min: 4 });
        }
        ensure_len(buf, size as usize)?;
        let mut body = buf.split_to(size as usize);
        let count = read_u32(&mut body)?;
        Ok((count, body))
    } else {
        let size = u32::from(read_u8(buf)?);
        if size < 1 {
            return Err(TypeError::InvalidCompoundSize { size, min: 1 });
        }
        ensure_len(buf, size as usize)?;
        let mut body = buf.split_to(size as usize);
        let count = u32::from(read_u8(&mut body)?);
        Ok((count, body))
    }
}

fn decode_list(buf: &mut Bytes, is_32: bool, depth: usize) -> Result<AmqpValue, TypeError> {
    let (count, mut body) = read_compound_slice(buf, is_32)?;
    let mut items = Vec::with_capacity((count as usize).min(body.remaining()));
    for _ in 0..count {
        items.push(decode_value(&mut body, depth + 1)?);
    }
    if body.has_remaining() {
        return Err(TypeError::CompoundLengthMismatch);
    }
    Ok(AmqpValue::List(items))
}

fn decode_map(buf: &mut Bytes, is_32: bool, depth: usize) -> Result<AmqpValue, TypeError> {
    let (count, mut body) = read_compound_slice(buf, is_32)?;
    if !count.is_multiple_of(2) {
        return Err(TypeError::OddMapCount(count));
    }
    let pairs = (count / 2) as usize;
    let mut entries = Vec::with_capacity(pairs.min(body.remaining() / 2));
    for _ in 0..pairs {
        let key = decode_value(&mut body, depth + 1)?;
        let val = decode_value(&mut body, depth + 1)?;
        entries.push((key, val));
    }
    if body.has_remaining() {
        return Err(TypeError::CompoundLengthMismatch);
    }
    Ok(AmqpValue::Map(entries))
}

fn decode_array(buf: &mut Bytes, is_32: bool, depth: usize) -> Result<AmqpValue, TypeError> {
    let (count, mut body) = read_compound_slice(buf, is_32)?;
    let ctor = decode_constructor(&mut body, depth + 1)?;
    if ctor.is_zero_width() && count > MAX_ZERO_WIDTH_ARRAY_LEN {
        return Err(TypeError::ArrayCountLimitExceeded(count));
    }
    let mut items = Vec::with_capacity((count as usize).min(1024));
    for _ in 0..count {
        items.push(decode_with_constructor(&ctor, &mut body, depth + 1)?);
    }
    if body.has_remaining() {
        return Err(TypeError::CompoundLengthMismatch);
    }
    Ok(AmqpValue::Array(items))
}
