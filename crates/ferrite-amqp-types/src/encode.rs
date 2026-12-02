use bytes::{BufMut, Bytes, BytesMut};

use crate::error::TypeError;
use crate::value::{AmqpValue, Descriptor, format_code};

/// Trait for encoding types into AMQP 1.0 wire representation.
pub trait Encode {
    /// Appends the AMQP 1.0 binary encoding of `self` to `buf`.
    fn encode(&self, buf: &mut BytesMut) -> Result<(), TypeError>;
}

impl<T: Encode + ?Sized> Encode for &T {
    fn encode(&self, buf: &mut BytesMut) -> Result<(), TypeError> {
        (*self).encode(buf)
    }
}

impl<T: Encode> Encode for Option<T> {
    fn encode(&self, buf: &mut BytesMut) -> Result<(), TypeError> {
        match self {
            Some(v) => v.encode(buf),
            None => {
                buf.put_u8(format_code::NULL);
                Ok(())
            }
        }
    }
}

impl Encode for bool {
    fn encode(&self, buf: &mut BytesMut) -> Result<(), TypeError> {
        buf.put_u8(if *self {
            format_code::BOOLEAN_TRUE
        } else {
            format_code::BOOLEAN_FALSE
        });
        Ok(())
    }
}

impl Encode for u8 {
    fn encode(&self, buf: &mut BytesMut) -> Result<(), TypeError> {
        buf.put_u8(format_code::UBYTE);
        buf.put_u8(*self);
        Ok(())
    }
}

impl Encode for u16 {
    fn encode(&self, buf: &mut BytesMut) -> Result<(), TypeError> {
        buf.put_u8(format_code::USHORT);
        buf.put_u16(*self);
        Ok(())
    }
}

impl Encode for u32 {
    fn encode(&self, buf: &mut BytesMut) -> Result<(), TypeError> {
        if *self == 0 {
            buf.put_u8(format_code::UINT0);
        } else if let Ok(small) = u8::try_from(*self) {
            buf.put_u8(format_code::SMALLUINT);
            buf.put_u8(small);
        } else {
            buf.put_u8(format_code::UINT);
            buf.put_u32(*self);
        }
        Ok(())
    }
}

impl Encode for u64 {
    fn encode(&self, buf: &mut BytesMut) -> Result<(), TypeError> {
        if *self == 0 {
            buf.put_u8(format_code::ULONG0);
        } else if let Ok(small) = u8::try_from(*self) {
            buf.put_u8(format_code::SMALLULONG);
            buf.put_u8(small);
        } else {
            buf.put_u8(format_code::ULONG);
            buf.put_u64(*self);
        }
        Ok(())
    }
}

impl Encode for i8 {
    fn encode(&self, buf: &mut BytesMut) -> Result<(), TypeError> {
        buf.put_u8(format_code::BYTE);
        buf.put_i8(*self);
        Ok(())
    }
}

impl Encode for i16 {
    fn encode(&self, buf: &mut BytesMut) -> Result<(), TypeError> {
        buf.put_u8(format_code::SHORT);
        buf.put_i16(*self);
        Ok(())
    }
}

impl Encode for i32 {
    fn encode(&self, buf: &mut BytesMut) -> Result<(), TypeError> {
        if let Ok(small) = i8::try_from(*self) {
            buf.put_u8(format_code::SMALLINT);
            buf.put_i8(small);
        } else {
            buf.put_u8(format_code::INT);
            buf.put_i32(*self);
        }
        Ok(())
    }
}

impl Encode for i64 {
    fn encode(&self, buf: &mut BytesMut) -> Result<(), TypeError> {
        if let Ok(small) = i8::try_from(*self) {
            buf.put_u8(format_code::SMALLLONG);
            buf.put_i8(small);
        } else {
            buf.put_u8(format_code::LONG);
            buf.put_i64(*self);
        }
        Ok(())
    }
}

impl Encode for f32 {
    fn encode(&self, buf: &mut BytesMut) -> Result<(), TypeError> {
        buf.put_u8(format_code::FLOAT);
        buf.put_f32(*self);
        Ok(())
    }
}

impl Encode for f64 {
    fn encode(&self, buf: &mut BytesMut) -> Result<(), TypeError> {
        buf.put_u8(format_code::DOUBLE);
        buf.put_f64(*self);
        Ok(())
    }
}

impl Encode for [u8; 16] {
    fn encode(&self, buf: &mut BytesMut) -> Result<(), TypeError> {
        buf.put_u8(format_code::UUID);
        buf.put_slice(self);
        Ok(())
    }
}

impl Encode for Bytes {
    fn encode(&self, buf: &mut BytesMut) -> Result<(), TypeError> {
        encode_binary(self.as_ref(), buf)
    }
}

impl Encode for str {
    fn encode(&self, buf: &mut BytesMut) -> Result<(), TypeError> {
        encode_str(self, buf)
    }
}

impl Encode for String {
    fn encode(&self, buf: &mut BytesMut) -> Result<(), TypeError> {
        encode_str(self.as_str(), buf)
    }
}

impl Encode for Descriptor {
    fn encode(&self, buf: &mut BytesMut) -> Result<(), TypeError> {
        match self {
            Descriptor::Ulong(v) => v.encode(buf),
            Descriptor::Symbol(s) => encode_symbol(s, buf),
        }
    }
}

impl Encode for AmqpValue {
    fn encode(&self, buf: &mut BytesMut) -> Result<(), TypeError> {
        match self {
            Self::Null => {
                buf.put_u8(format_code::NULL);
                Ok(())
            }
            Self::Boolean(v) => v.encode(buf),
            Self::Ubyte(v) => v.encode(buf),
            Self::Ushort(v) => v.encode(buf),
            Self::Uint(v) => v.encode(buf),
            Self::Ulong(v) => v.encode(buf),
            Self::Byte(v) => v.encode(buf),
            Self::Short(v) => v.encode(buf),
            Self::Int(v) => v.encode(buf),
            Self::Long(v) => v.encode(buf),
            Self::Float(v) => v.encode(buf),
            Self::Double(v) => v.encode(buf),
            Self::Timestamp(v) => {
                buf.put_u8(format_code::TIMESTAMP);
                buf.put_i64(*v);
                Ok(())
            }
            Self::Uuid(v) => v.encode(buf),
            Self::Binary(b) => encode_binary(b.as_ref(), buf),
            Self::String(s) => encode_str(s.as_str(), buf),
            Self::Symbol(s) => encode_symbol(s.as_str(), buf),
            Self::List(items) => encode_list(items, buf),
            Self::Map(entries) => encode_map(entries, buf),
            Self::Array(items) => encode_array(items, buf),
            Self::Described(desc, inner) => {
                buf.put_u8(format_code::DESCRIBED);
                desc.encode(buf)?;
                inner.encode(buf)
            }
        }
    }
}

/// Encodes a raw byte slice as AMQP `vbin8` or `vbin32`.
pub fn encode_binary(bytes: &[u8], buf: &mut BytesMut) -> Result<(), TypeError> {
    let len = u32::try_from(bytes.len()).map_err(|_| TypeError::LengthOverflow(bytes.len()))?;
    if let Ok(small) = u8::try_from(len) {
        buf.put_u8(format_code::VBIN8);
        buf.put_u8(small);
    } else {
        buf.put_u8(format_code::VBIN32);
        buf.put_u32(len);
    }
    buf.put_slice(bytes);
    Ok(())
}

/// Encodes a UTF-8 string as AMQP `str8-utf8` or `str32-utf8`.
pub fn encode_str(s: &str, buf: &mut BytesMut) -> Result<(), TypeError> {
    let bytes = s.as_bytes();
    let len = u32::try_from(bytes.len()).map_err(|_| TypeError::LengthOverflow(bytes.len()))?;
    if let Ok(small) = u8::try_from(len) {
        buf.put_u8(format_code::STR8_UTF8);
        buf.put_u8(small);
    } else {
        buf.put_u8(format_code::STR32_UTF8);
        buf.put_u32(len);
    }
    buf.put_slice(bytes);
    Ok(())
}

/// Encodes an ASCII symbol as AMQP `sym8` or `sym32`.
pub fn encode_symbol(s: &str, buf: &mut BytesMut) -> Result<(), TypeError> {
    if !s.is_ascii() {
        return Err(TypeError::NonAsciiSymbol);
    }
    let bytes = s.as_bytes();
    let len = u32::try_from(bytes.len()).map_err(|_| TypeError::LengthOverflow(bytes.len()))?;
    if let Ok(small) = u8::try_from(len) {
        buf.put_u8(format_code::SYM8);
        buf.put_u8(small);
    } else {
        buf.put_u8(format_code::SYM32);
        buf.put_u32(len);
    }
    buf.put_slice(bytes);
    Ok(())
}

/// Encodes a compound container (`list8`/`list32`, `map8`/`map32`, `array8`/`array32`)
/// directly into `buf` without extra intermediate allocations in the compact 8-bit case.
fn encode_compound_with<F>(
    buf: &mut BytesMut,
    code8: u8,
    code32: u8,
    count: usize,
    write_body: F,
) -> Result<(), TypeError>
where
    F: FnOnce(&mut BytesMut) -> Result<(), TypeError>,
{
    let count_u32 = u32::try_from(count).map_err(|_| TypeError::LengthOverflow(count))?;
    if let Ok(count_u8) = u8::try_from(count_u32) {
        let header_pos = buf.len();
        buf.put_u8(code8);
        buf.put_u8(0); // size placeholder
        buf.put_u8(count_u8);
        let body_start = buf.len();
        write_body(buf)?;
        let body_len = buf.len() - body_start;
        let total_size = 1usize
            .checked_add(body_len)
            .ok_or(TypeError::LengthOverflow(body_len))?;
        if let Ok(size_u8) = u8::try_from(total_size) {
            buf[header_pos + 1] = size_u8;
        } else {
            // Upgrade 3-byte compound8 header to 9-byte compound32 header.
            let size_u32 = u32::try_from(4 + body_len)
                .map_err(|_| TypeError::LengthOverflow(body_len))?;
            buf.resize(buf.len() + 6, 0);
            buf.copy_within(body_start..body_start + body_len, header_pos + 9);
            buf[header_pos] = code32;
            buf[header_pos + 1..header_pos + 5].copy_from_slice(&size_u32.to_be_bytes());
            buf[header_pos + 5..header_pos + 9].copy_from_slice(&count_u32.to_be_bytes());
        }
    } else {
        let header_pos = buf.len();
        buf.put_u8(code32);
        buf.put_u32(0); // size placeholder
        buf.put_u32(count_u32);
        let body_start = buf.len();
        write_body(buf)?;
        let body_len = buf.len() - body_start;
        let size_u32 = u32::try_from(4 + body_len)
            .map_err(|_| TypeError::LengthOverflow(body_len))?;
        buf[header_pos + 1..header_pos + 5].copy_from_slice(&size_u32.to_be_bytes());
    }
    Ok(())
}

fn encode_list(items: &[AmqpValue], buf: &mut BytesMut) -> Result<(), TypeError> {
    if items.is_empty() {
        buf.put_u8(format_code::LIST0);
        return Ok(());
    }
    encode_compound_with(
        buf,
        format_code::LIST8,
        format_code::LIST32,
        items.len(),
        |b| {
            for item in items {
                item.encode(b)?;
            }
            Ok(())
        },
    )
}

fn encode_map(entries: &[(AmqpValue, AmqpValue)], buf: &mut BytesMut) -> Result<(), TypeError> {
    let item_count = entries
        .len()
        .checked_mul(2)
        .ok_or(TypeError::LengthOverflow(entries.len()))?;
    encode_compound_with(
        buf,
        format_code::MAP8,
        format_code::MAP32,
        item_count,
        |b| {
            for (k, v) in entries {
                k.encode(b)?;
                v.encode(b)?;
            }
            Ok(())
        },
    )
}

/// Unified element constructor shape for encoding homogeneous AMQP arrays.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ArrayShape {
    Null,
    Boolean,
    Ubyte,
    Ushort,
    Uint0,
    SmallUint,
    Uint,
    Ulong0,
    SmallUlong,
    Ulong,
    Byte,
    Short,
    SmallInt,
    Int,
    SmallLong,
    Long,
    Float,
    Double,
    Timestamp,
    Uuid,
    Vbin8,
    Vbin32,
    Str8,
    Str32,
    Sym8,
    Sym32,
    List0,
    List8,
    List32,
    Map8,
    Map32,
    Array8,
    Array32,
    Described(Descriptor, Box<ArrayShape>),
}

impl ArrayShape {
    fn from_value(val: &AmqpValue) -> Result<Self, TypeError> {
        match val {
            AmqpValue::Null => Ok(Self::Null),
            AmqpValue::Boolean(_) => Ok(Self::Boolean),
            AmqpValue::Ubyte(_) => Ok(Self::Ubyte),
            AmqpValue::Ushort(_) => Ok(Self::Ushort),
            AmqpValue::Uint(0) => Ok(Self::Uint0),
            AmqpValue::Uint(v) if u8::try_from(*v).is_ok() => Ok(Self::SmallUint),
            AmqpValue::Uint(_) => Ok(Self::Uint),
            AmqpValue::Ulong(0) => Ok(Self::Ulong0),
            AmqpValue::Ulong(v) if u8::try_from(*v).is_ok() => Ok(Self::SmallUlong),
            AmqpValue::Ulong(_) => Ok(Self::Ulong),
            AmqpValue::Byte(_) => Ok(Self::Byte),
            AmqpValue::Short(_) => Ok(Self::Short),
            AmqpValue::Int(v) if i8::try_from(*v).is_ok() => Ok(Self::SmallInt),
            AmqpValue::Int(_) => Ok(Self::Int),
            AmqpValue::Long(v) if i8::try_from(*v).is_ok() => Ok(Self::SmallLong),
            AmqpValue::Long(_) => Ok(Self::Long),
            AmqpValue::Float(_) => Ok(Self::Float),
            AmqpValue::Double(_) => Ok(Self::Double),
            AmqpValue::Timestamp(_) => Ok(Self::Timestamp),
            AmqpValue::Uuid(_) => Ok(Self::Uuid),
            AmqpValue::Binary(b) => {
                if b.len() <= u8::MAX as usize {
                    Ok(Self::Vbin8)
                } else {
                    Ok(Self::Vbin32)
                }
            }
            AmqpValue::String(s) => {
                if s.len() <= u8::MAX as usize {
                    Ok(Self::Str8)
                } else {
                    Ok(Self::Str32)
                }
            }
            AmqpValue::Symbol(s) => {
                if !s.is_ascii() {
                    return Err(TypeError::NonAsciiSymbol);
                }
                if s.len() <= u8::MAX as usize {
                    Ok(Self::Sym8)
                } else {
                    Ok(Self::Sym32)
                }
            }
            AmqpValue::List(items) => {
                if items.is_empty() {
                    Ok(Self::List0)
                } else {
                    let mut tmp = BytesMut::new();
                    encode_list(items, &mut tmp)?;
                    if tmp.first().copied() == Some(format_code::LIST8) {
                        Ok(Self::List8)
                    } else {
                        Ok(Self::List32)
                    }
                }
            }
            AmqpValue::Map(entries) => {
                let mut tmp = BytesMut::new();
                encode_map(entries, &mut tmp)?;
                if tmp.first().copied() == Some(format_code::MAP8) {
                    Ok(Self::Map8)
                } else {
                    Ok(Self::Map32)
                }
            }
            AmqpValue::Array(items) => {
                let mut tmp = BytesMut::new();
                encode_array(items, &mut tmp)?;
                if tmp.first().copied() == Some(format_code::ARRAY8) {
                    Ok(Self::Array8)
                } else {
                    Ok(Self::Array32)
                }
            }
            AmqpValue::Described(desc, inner) => {
                let inner_shape = Self::from_value(inner)?;
                Ok(Self::Described(desc.clone(), Box::new(inner_shape)))
            }
        }
    }

    fn unify(self, other: Self) -> Result<Self, TypeError> {
        use ArrayShape::*;
        match (self, other) {
            (a, b) if a == b => Ok(a),
            (Uint0, SmallUint) | (SmallUint, Uint0) => Ok(SmallUint),
            (Uint0 | SmallUint, Uint) | (Uint, Uint0 | SmallUint) => Ok(Uint),
            (Ulong0, SmallUlong) | (SmallUlong, Ulong0) => Ok(SmallUlong),
            (Ulong0 | SmallUlong, Ulong) | (Ulong, Ulong0 | SmallUlong) => Ok(Ulong),
            (SmallInt, Int) | (Int, SmallInt) => Ok(Int),
            (SmallLong, Long) | (Long, SmallLong) => Ok(Long),
            (Vbin8, Vbin32) | (Vbin32, Vbin8) => Ok(Vbin32),
            (Str8, Str32) | (Str32, Str8) => Ok(Str32),
            (Sym8, Sym32) | (Sym32, Sym8) => Ok(Sym32),
            (List0, List8) | (List8, List0) => Ok(List8),
            (List0 | List8, List32) | (List32, List0 | List8) => Ok(List32),
            (Map8, Map32) | (Map32, Map8) => Ok(Map32),
            (Array8, Array32) | (Array32, Array8) => Ok(Array32),
            (Described(d1, s1), Described(d2, s2)) if d1 == d2 => {
                let unified = s1.unify(*s2)?;
                Ok(Described(d1, Box::new(unified)))
            }
            _ => Err(TypeError::HeterogeneousArray),
        }
    }

    fn write_constructor(&self, buf: &mut BytesMut) -> Result<(), TypeError> {
        match self {
            Self::Null => buf.put_u8(format_code::NULL),
            Self::Boolean => buf.put_u8(format_code::BOOLEAN),
            Self::Ubyte => buf.put_u8(format_code::UBYTE),
            Self::Ushort => buf.put_u8(format_code::USHORT),
            Self::Uint0 => buf.put_u8(format_code::UINT0),
            Self::SmallUint => buf.put_u8(format_code::SMALLUINT),
            Self::Uint => buf.put_u8(format_code::UINT),
            Self::Ulong0 => buf.put_u8(format_code::ULONG0),
            Self::SmallUlong => buf.put_u8(format_code::SMALLULONG),
            Self::Ulong => buf.put_u8(format_code::ULONG),
            Self::Byte => buf.put_u8(format_code::BYTE),
            Self::Short => buf.put_u8(format_code::SHORT),
            Self::SmallInt => buf.put_u8(format_code::SMALLINT),
            Self::Int => buf.put_u8(format_code::INT),
            Self::SmallLong => buf.put_u8(format_code::SMALLLONG),
            Self::Long => buf.put_u8(format_code::LONG),
            Self::Float => buf.put_u8(format_code::FLOAT),
            Self::Double => buf.put_u8(format_code::DOUBLE),
            Self::Timestamp => buf.put_u8(format_code::TIMESTAMP),
            Self::Uuid => buf.put_u8(format_code::UUID),
            Self::Vbin8 => buf.put_u8(format_code::VBIN8),
            Self::Vbin32 => buf.put_u8(format_code::VBIN32),
            Self::Str8 => buf.put_u8(format_code::STR8_UTF8),
            Self::Str32 => buf.put_u8(format_code::STR32_UTF8),
            Self::Sym8 => buf.put_u8(format_code::SYM8),
            Self::Sym32 => buf.put_u8(format_code::SYM32),
            Self::List0 => buf.put_u8(format_code::LIST0),
            Self::List8 => buf.put_u8(format_code::LIST8),
            Self::List32 => buf.put_u8(format_code::LIST32),
            Self::Map8 => buf.put_u8(format_code::MAP8),
            Self::Map32 => buf.put_u8(format_code::MAP32),
            Self::Array8 => buf.put_u8(format_code::ARRAY8),
            Self::Array32 => buf.put_u8(format_code::ARRAY32),
            Self::Described(desc, inner) => {
                buf.put_u8(format_code::DESCRIBED);
                desc.encode(buf)?;
                inner.write_constructor(buf)?;
            }
        }
        Ok(())
    }

    fn write_element_body(&self, val: &AmqpValue, buf: &mut BytesMut) -> Result<(), TypeError> {
        match (self, val) {
            (Self::Null, AmqpValue::Null) => Ok(()),
            (Self::Boolean, AmqpValue::Boolean(b)) => {
                buf.put_u8(u8::from(*b));
                Ok(())
            }
            (Self::Ubyte, AmqpValue::Ubyte(v)) => {
                buf.put_u8(*v);
                Ok(())
            }
            (Self::Ushort, AmqpValue::Ushort(v)) => {
                buf.put_u16(*v);
                Ok(())
            }
            (Self::Uint0, AmqpValue::Uint(0)) => Ok(()),
            (Self::SmallUint, AmqpValue::Uint(v)) => {
                let small = u8::try_from(*v).map_err(|_| TypeError::HeterogeneousArray)?;
                buf.put_u8(small);
                Ok(())
            }
            (Self::Uint, AmqpValue::Uint(v)) => {
                buf.put_u32(*v);
                Ok(())
            }
            (Self::Ulong0, AmqpValue::Ulong(0)) => Ok(()),
            (Self::SmallUlong, AmqpValue::Ulong(v)) => {
                let small = u8::try_from(*v).map_err(|_| TypeError::HeterogeneousArray)?;
                buf.put_u8(small);
                Ok(())
            }
            (Self::Ulong, AmqpValue::Ulong(v)) => {
                buf.put_u64(*v);
                Ok(())
            }
            (Self::Byte, AmqpValue::Byte(v)) => {
                buf.put_i8(*v);
                Ok(())
            }
            (Self::Short, AmqpValue::Short(v)) => {
                buf.put_i16(*v);
                Ok(())
            }
            (Self::SmallInt, AmqpValue::Int(v)) => {
                let small = i8::try_from(*v).map_err(|_| TypeError::HeterogeneousArray)?;
                buf.put_i8(small);
                Ok(())
            }
            (Self::Int, AmqpValue::Int(v)) => {
                buf.put_i32(*v);
                Ok(())
            }
            (Self::SmallLong, AmqpValue::Long(v)) => {
                let small = i8::try_from(*v).map_err(|_| TypeError::HeterogeneousArray)?;
                buf.put_i8(small);
                Ok(())
            }
            (Self::Long, AmqpValue::Long(v)) => {
                buf.put_i64(*v);
                Ok(())
            }
            (Self::Float, AmqpValue::Float(v)) => {
                buf.put_f32(*v);
                Ok(())
            }
            (Self::Double, AmqpValue::Double(v)) => {
                buf.put_f64(*v);
                Ok(())
            }
            (Self::Timestamp, AmqpValue::Timestamp(v)) => {
                buf.put_i64(*v);
                Ok(())
            }
            (Self::Uuid, AmqpValue::Uuid(v)) => {
                buf.put_slice(v);
                Ok(())
            }
            (Self::Vbin8, AmqpValue::Binary(b)) => {
                let len = u8::try_from(b.len()).map_err(|_| TypeError::HeterogeneousArray)?;
                buf.put_u8(len);
                buf.put_slice(b);
                Ok(())
            }
            (Self::Vbin32, AmqpValue::Binary(b)) => {
                let len = u32::try_from(b.len()).map_err(|_| TypeError::LengthOverflow(b.len()))?;
                buf.put_u32(len);
                buf.put_slice(b);
                Ok(())
            }
            (Self::Str8, AmqpValue::String(s)) => {
                let len = u8::try_from(s.len()).map_err(|_| TypeError::HeterogeneousArray)?;
                buf.put_u8(len);
                buf.put_slice(s.as_bytes());
                Ok(())
            }
            (Self::Str32, AmqpValue::String(s)) => {
                let len = u32::try_from(s.len()).map_err(|_| TypeError::LengthOverflow(s.len()))?;
                buf.put_u32(len);
                buf.put_slice(s.as_bytes());
                Ok(())
            }
            (Self::Sym8, AmqpValue::Symbol(s)) => {
                if !s.is_ascii() {
                    return Err(TypeError::NonAsciiSymbol);
                }
                let len = u8::try_from(s.len()).map_err(|_| TypeError::HeterogeneousArray)?;
                buf.put_u8(len);
                buf.put_slice(s.as_bytes());
                Ok(())
            }
            (Self::Sym32, AmqpValue::Symbol(s)) => {
                if !s.is_ascii() {
                    return Err(TypeError::NonAsciiSymbol);
                }
                let len = u32::try_from(s.len()).map_err(|_| TypeError::LengthOverflow(s.len()))?;
                buf.put_u32(len);
                buf.put_slice(s.as_bytes());
                Ok(())
            }
            (Self::List0, AmqpValue::List(items)) if items.is_empty() => Ok(()),
            (Self::List8, AmqpValue::List(items)) => write_compound_body_8(items.len(), buf, |b| {
                for item in items {
                    item.encode(b)?;
                }
                Ok(())
            }),
            (Self::List32, AmqpValue::List(items)) => write_compound_body_32(items.len(), buf, |b| {
                for item in items {
                    item.encode(b)?;
                }
                Ok(())
            }),
            (Self::Map8, AmqpValue::Map(entries)) => {
                write_compound_body_8(entries.len() * 2, buf, |b| {
                    for (k, v) in entries {
                        k.encode(b)?;
                        v.encode(b)?;
                    }
                    Ok(())
                })
            }
            (Self::Map32, AmqpValue::Map(entries)) => {
                write_compound_body_32(entries.len() * 2, buf, |b| {
                    for (k, v) in entries {
                        k.encode(b)?;
                        v.encode(b)?;
                    }
                    Ok(())
                })
            }
            (Self::Array8, AmqpValue::Array(items)) => {
                let mut tmp = BytesMut::new();
                encode_array(items, &mut tmp)?;
                if tmp.first().copied() != Some(format_code::ARRAY8) {
                    return Err(TypeError::HeterogeneousArray);
                }
                buf.put_slice(&tmp[1..]);
                Ok(())
            }
            (Self::Array32, AmqpValue::Array(items)) => {
                let mut tmp = BytesMut::new();
                encode_array(items, &mut tmp)?;
                match tmp.first().copied() {
                    Some(format_code::ARRAY32) => {
                        buf.put_slice(&tmp[1..]);
                        Ok(())
                    }
                    Some(format_code::ARRAY8) => {
                        let count = tmp[2] as u32;
                        let body = &tmp[3..];
                        let size = u32::try_from(4 + body.len())
                            .map_err(|_| TypeError::LengthOverflow(body.len()))?;
                        buf.put_u32(size);
                        buf.put_u32(count);
                        buf.put_slice(body);
                        Ok(())
                    }
                    _ => Err(TypeError::HeterogeneousArray),
                }
            }
            (Self::Described(expected_desc, inner_shape), AmqpValue::Described(desc, inner))
                if desc == expected_desc =>
            {
                inner_shape.write_element_body(inner, buf)
            }
            _ => Err(TypeError::HeterogeneousArray),
        }
    }
}

fn write_compound_body_8<F>(count: usize, buf: &mut BytesMut, write_items: F) -> Result<(), TypeError>
where
    F: FnOnce(&mut BytesMut) -> Result<(), TypeError>,
{
    let count_u8 = u8::try_from(count).map_err(|_| TypeError::HeterogeneousArray)?;
    let size_pos = buf.len();
    buf.put_u8(0);
    buf.put_u8(count_u8);
    let body_start = buf.len();
    write_items(buf)?;
    let total_size = u8::try_from(1 + (buf.len() - body_start))
        .map_err(|_| TypeError::HeterogeneousArray)?;
    buf[size_pos] = total_size;
    Ok(())
}

fn write_compound_body_32<F>(
    count: usize,
    buf: &mut BytesMut,
    write_items: F,
) -> Result<(), TypeError>
where
    F: FnOnce(&mut BytesMut) -> Result<(), TypeError>,
{
    let count_u32 = u32::try_from(count).map_err(|_| TypeError::LengthOverflow(count))?;
    let size_pos = buf.len();
    buf.put_u32(0);
    buf.put_u32(count_u32);
    let body_start = buf.len();
    write_items(buf)?;
    let body_len = buf.len() - body_start;
    let total_size = u32::try_from(4 + body_len).map_err(|_| TypeError::LengthOverflow(body_len))?;
    buf[size_pos..size_pos + 4].copy_from_slice(&total_size.to_be_bytes());
    Ok(())
}

fn encode_array(items: &[AmqpValue], buf: &mut BytesMut) -> Result<(), TypeError> {
    if items.is_empty() {
        buf.put_u8(format_code::ARRAY8);
        buf.put_u8(2); // size: 1 (count) + 1 (null constructor)
        buf.put_u8(0); // count
        buf.put_u8(format_code::NULL);
        return Ok(());
    }

    let mut shape = ArrayShape::from_value(&items[0])?;
    for item in &items[1..] {
        shape = shape.unify(ArrayShape::from_value(item)?)?;
    }

    encode_compound_with(
        buf,
        format_code::ARRAY8,
        format_code::ARRAY32,
        items.len(),
        |b| {
            shape.write_constructor(b)?;
            for item in items {
                shape.write_element_body(item, b)?;
            }
            Ok(())
        },
    )
}
