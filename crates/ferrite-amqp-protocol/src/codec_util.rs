use ferrite_amqp_types::{AmqpValue, Descriptor, TypeError};

use crate::error::ProtocolError;

/// Standard AMQP descriptor helper utilities for performatives and message sections.
pub fn trim_trailing_nulls(fields: &mut Vec<AmqpValue>) {
    while matches!(fields.last(), Some(AmqpValue::Null)) {
        fields.pop();
    }
}

pub fn opt_str(v: Option<&str>) -> AmqpValue {
    match v {
        Some(s) => AmqpValue::String(s.to_owned()),
        None => AmqpValue::Null,
    }
}

pub fn opt_symbol(v: Option<&str>) -> AmqpValue {
    match v {
        Some(s) => AmqpValue::Symbol(s.to_owned()),
        None => AmqpValue::Null,
    }
}

pub fn opt_symbols(v: &[String]) -> AmqpValue {
    if v.is_empty() {
        AmqpValue::Null
    } else {
        AmqpValue::Array(v.iter().map(|s| AmqpValue::Symbol(s.clone())).collect())
    }
}

pub fn opt_fields(v: Option<&[(String, AmqpValue)]>) -> AmqpValue {
    match v {
        Some(entries) => AmqpValue::Map(
            entries
                .iter()
                .map(|(k, val)| (AmqpValue::Symbol(k.clone()), val.clone()))
                .collect(),
        ),
        None => AmqpValue::Null,
    }
}

pub fn described_list(code: u64, mut fields: Vec<AmqpValue>) -> AmqpValue {
    trim_trailing_nulls(&mut fields);
    AmqpValue::Described(Descriptor::Ulong(code), Box::new(AmqpValue::List(fields)))
}

pub fn expect_described(
    val: AmqpValue,
    context: &'static str,
) -> Result<(Descriptor, AmqpValue), ProtocolError> {
    match val {
        AmqpValue::Described(desc, inner) => Ok((desc, *inner)),
        other => Err(ProtocolError::Type(TypeError::UnexpectedType {
            expected: context,
            actual: other.type_name(),
        })),
    }
}

pub fn expect_list(val: AmqpValue, context: &'static str) -> Result<Vec<AmqpValue>, ProtocolError> {
    match val {
        AmqpValue::List(items) => Ok(items),
        other => Err(ProtocolError::InvalidFieldType {
            performative: context,
            field: "<body-list>",
            detail: format!("expected list, got {}", other.type_name()),
        }),
    }
}

pub fn field_opt(items: &[AmqpValue], idx: usize) -> Option<&AmqpValue> {
    items.get(idx).filter(|v| !v.is_null())
}

pub fn req_str(
    items: &[AmqpValue],
    idx: usize,
    perf: &'static str,
    field: &'static str,
) -> Result<String, ProtocolError> {
    match field_opt(items, idx) {
        Some(AmqpValue::String(s)) => Ok(s.clone()),
        Some(other) => Err(ProtocolError::InvalidFieldType {
            performative: perf,
            field,
            detail: format!("expected string, got {}", other.type_name()),
        }),
        None => Err(ProtocolError::MissingField {
            performative: perf,
            field,
        }),
    }
}

pub fn opt_str_field(
    items: &[AmqpValue],
    idx: usize,
    perf: &'static str,
    field: &'static str,
) -> Result<Option<String>, ProtocolError> {
    match field_opt(items, idx) {
        None => Ok(None),
        Some(AmqpValue::String(s)) => Ok(Some(s.clone())),
        Some(other) => Err(ProtocolError::InvalidFieldType {
            performative: perf,
            field,
            detail: format!("expected string, got {}", other.type_name()),
        }),
    }
}

pub fn req_symbol(
    items: &[AmqpValue],
    idx: usize,
    perf: &'static str,
    field: &'static str,
) -> Result<String, ProtocolError> {
    match field_opt(items, idx) {
        Some(AmqpValue::Symbol(s)) => Ok(s.clone()),
        Some(other) => Err(ProtocolError::InvalidFieldType {
            performative: perf,
            field,
            detail: format!("expected symbol, got {}", other.type_name()),
        }),
        None => Err(ProtocolError::MissingField {
            performative: perf,
            field,
        }),
    }
}

pub fn opt_symbol_field(
    items: &[AmqpValue],
    idx: usize,
    perf: &'static str,
    field: &'static str,
) -> Result<Option<String>, ProtocolError> {
    match field_opt(items, idx) {
        None => Ok(None),
        Some(AmqpValue::Symbol(s)) => Ok(Some(s.clone())),
        Some(other) => Err(ProtocolError::InvalidFieldType {
            performative: perf,
            field,
            detail: format!("expected symbol, got {}", other.type_name()),
        }),
    }
}

pub fn decode_symbol_multiple(
    items: &[AmqpValue],
    idx: usize,
    perf: &'static str,
    field: &'static str,
) -> Result<Vec<String>, ProtocolError> {
    match field_opt(items, idx) {
        None => Ok(Vec::new()),
        Some(AmqpValue::Symbol(s)) => Ok(vec![s.clone()]),
        Some(AmqpValue::Array(arr)) | Some(AmqpValue::List(arr)) => {
            let mut out = Vec::with_capacity(arr.len());
            for elem in arr {
                match elem {
                    AmqpValue::Symbol(s) => out.push(s.clone()),
                    other => {
                        return Err(ProtocolError::InvalidFieldType {
                            performative: perf,
                            field,
                            detail: format!("expected symbol element, got {}", other.type_name()),
                        });
                    }
                }
            }
            Ok(out)
        }
        Some(other) => Err(ProtocolError::InvalidFieldType {
            performative: perf,
            field,
            detail: format!("expected symbol or symbol[], got {}", other.type_name()),
        }),
    }
}

pub fn opt_bool_field(
    items: &[AmqpValue],
    idx: usize,
    perf: &'static str,
    field: &'static str,
) -> Result<Option<bool>, ProtocolError> {
    match field_opt(items, idx) {
        None => Ok(None),
        Some(AmqpValue::Boolean(b)) => Ok(Some(*b)),
        Some(other) => Err(ProtocolError::InvalidFieldType {
            performative: perf,
            field,
            detail: format!("expected boolean, got {}", other.type_name()),
        }),
    }
}

pub fn req_bool(
    items: &[AmqpValue],
    idx: usize,
    perf: &'static str,
    field: &'static str,
) -> Result<bool, ProtocolError> {
    opt_bool_field(items, idx, perf, field)?.ok_or(ProtocolError::MissingField {
        performative: perf,
        field,
    })
}

pub fn opt_u8_field(
    items: &[AmqpValue],
    idx: usize,
    perf: &'static str,
    field: &'static str,
) -> Result<Option<u8>, ProtocolError> {
    match field_opt(items, idx) {
        None => Ok(None),
        Some(AmqpValue::Ubyte(v)) => Ok(Some(*v)),
        Some(other) => Err(ProtocolError::InvalidFieldType {
            performative: perf,
            field,
            detail: format!("expected ubyte, got {}", other.type_name()),
        }),
    }
}

pub fn req_u8(
    items: &[AmqpValue],
    idx: usize,
    perf: &'static str,
    field: &'static str,
) -> Result<u8, ProtocolError> {
    opt_u8_field(items, idx, perf, field)?.ok_or(ProtocolError::MissingField {
        performative: perf,
        field,
    })
}

pub fn opt_u16_field(
    items: &[AmqpValue],
    idx: usize,
    perf: &'static str,
    field: &'static str,
) -> Result<Option<u16>, ProtocolError> {
    match field_opt(items, idx) {
        None => Ok(None),
        Some(AmqpValue::Ushort(v)) => Ok(Some(*v)),
        Some(other) => Err(ProtocolError::InvalidFieldType {
            performative: perf,
            field,
            detail: format!("expected ushort, got {}", other.type_name()),
        }),
    }
}

pub fn opt_u32_field(
    items: &[AmqpValue],
    idx: usize,
    perf: &'static str,
    field: &'static str,
) -> Result<Option<u32>, ProtocolError> {
    match field_opt(items, idx) {
        None => Ok(None),
        Some(AmqpValue::Uint(v)) => Ok(Some(*v)),
        Some(other) => Err(ProtocolError::InvalidFieldType {
            performative: perf,
            field,
            detail: format!("expected uint, got {}", other.type_name()),
        }),
    }
}

pub fn req_u32(
    items: &[AmqpValue],
    idx: usize,
    perf: &'static str,
    field: &'static str,
) -> Result<u32, ProtocolError> {
    opt_u32_field(items, idx, perf, field)?.ok_or(ProtocolError::MissingField {
        performative: perf,
        field,
    })
}

pub fn opt_u64_field(
    items: &[AmqpValue],
    idx: usize,
    perf: &'static str,
    field: &'static str,
) -> Result<Option<u64>, ProtocolError> {
    match field_opt(items, idx) {
        None => Ok(None),
        Some(AmqpValue::Ulong(v)) => Ok(Some(*v)),
        Some(other) => Err(ProtocolError::InvalidFieldType {
            performative: perf,
            field,
            detail: format!("expected ulong, got {}", other.type_name()),
        }),
    }
}

pub fn req_u64(
    items: &[AmqpValue],
    idx: usize,
    perf: &'static str,
    field: &'static str,
) -> Result<u64, ProtocolError> {
    opt_u64_field(items, idx, perf, field)?.ok_or(ProtocolError::MissingField {
        performative: perf,
        field,
    })
}

pub fn opt_binary_field(
    items: &[AmqpValue],
    idx: usize,
    perf: &'static str,
    field: &'static str,
) -> Result<Option<bytes::Bytes>, ProtocolError> {
    match field_opt(items, idx) {
        None => Ok(None),
        Some(AmqpValue::Binary(b)) => Ok(Some(b.clone())),
        Some(other) => Err(ProtocolError::InvalidFieldType {
            performative: perf,
            field,
            detail: format!("expected binary, got {}", other.type_name()),
        }),
    }
}

pub fn req_binary(
    items: &[AmqpValue],
    idx: usize,
    perf: &'static str,
    field: &'static str,
) -> Result<bytes::Bytes, ProtocolError> {
    opt_binary_field(items, idx, perf, field)?.ok_or(ProtocolError::MissingField {
        performative: perf,
        field,
    })
}

pub fn opt_fields_map(
    items: &[AmqpValue],
    idx: usize,
    perf: &'static str,
    field: &'static str,
) -> Result<Option<Vec<(String, AmqpValue)>>, ProtocolError> {
    match field_opt(items, idx) {
        None => Ok(None),
        Some(AmqpValue::Map(entries)) => {
            let mut out = Vec::with_capacity(entries.len());
            for (k, v) in entries {
                match k {
                    AmqpValue::Symbol(s) | AmqpValue::String(s) => out.push((s.clone(), v.clone())),
                    other => {
                        return Err(ProtocolError::InvalidFieldType {
                            performative: perf,
                            field,
                            detail: format!("expected symbol map key, got {}", other.type_name()),
                        });
                    }
                }
            }
            Ok(Some(out))
        }
        Some(other) => Err(ProtocolError::InvalidFieldType {
            performative: perf,
            field,
            detail: format!("expected map, got {}", other.type_name()),
        }),
    }
}
