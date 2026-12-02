use bytes::{Bytes, BytesMut};
use ferrite_amqp_types::{AmqpValue, Decode, Descriptor, Encode};

use crate::codec_util::{
    decode_symbol_multiple, described_list, expect_described, expect_list, opt_binary_field,
    opt_str, opt_str_field, opt_symbols, req_binary, req_symbol, req_u8,
};
use crate::error::ProtocolError;

/// Numeric and symbolic descriptors for SASL performatives (AMQP 1.0 Part 5).
pub mod sasl_descriptor {
    /// `amqp:sasl-mechanisms:list` (`0x40`).
    pub const SASL_MECHANISMS: u64 = 0x40;
    /// `amqp:sasl-init:list` (`0x41`).
    pub const SASL_INIT: u64 = 0x41;
    /// `amqp:sasl-challenge:list` (`0x42`).
    pub const SASL_CHALLENGE: u64 = 0x42;
    /// `amqp:sasl-response:list` (`0x43`).
    pub const SASL_RESPONSE: u64 = 0x43;
    /// `amqp:sasl-outcome:list` (`0x44`).
    pub const SASL_OUTCOME: u64 = 0x44;
}

/// Well-known SASL mechanism names supported by `ferrite-amqp`.
pub mod sasl_mechanism {
    /// SASL `ANONYMOUS` mechanism.
    pub const ANONYMOUS: &str = "ANONYMOUS";
    /// SASL `PLAIN` mechanism (RFC 4616).
    pub const PLAIN: &str = "PLAIN";
    /// Microsoft Service Bus Claims-Based Security (`MSSBCBS`) mechanism.
    pub const MSSBCBS: &str = "MSSBCBS";
}

/// SASL outcome status codes (AMQP 1.0 Part 5 Section 5.3.5).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum SaslCode {
    /// Connection authentication succeeded.
    Ok = 0,
    /// Authentication failed due to bad credentials or rejected identity.
    Auth = 1,
    /// Authentication failed due to a system error.
    Sys = 2,
    /// Authentication failed due to a permanent system error.
    SysPerm = 3,
    /// Authentication failed due to a transient system error.
    SysTemp = 4,
}

impl SaslCode {
    /// Converts a wire byte into a [`SaslCode`].
    pub fn from_u8(v: u8) -> Result<Self, ProtocolError> {
        match v {
            0 => Ok(Self::Ok),
            1 => Ok(Self::Auth),
            2 => Ok(Self::Sys),
            3 => Ok(Self::SysPerm),
            4 => Ok(Self::SysTemp),
            other => Err(ProtocolError::InvalidSaslCode(other)),
        }
    }
}

/// Encodes a SASL `PLAIN` initial response (`authzid\0authcid\0passwd`).
pub fn encode_sasl_plain_response(authzid: &str, username: &str, password: &str) -> Bytes {
    let mut buf = BytesMut::with_capacity(authzid.len() + username.len() + password.len() + 2);
    buf.extend_from_slice(authzid.as_bytes());
    buf.extend_from_slice(b"\0");
    buf.extend_from_slice(username.as_bytes());
    buf.extend_from_slice(b"\0");
    buf.extend_from_slice(password.as_bytes());
    buf.freeze()
}

/// Parses a SASL `PLAIN` initial response into `(authzid, username, password)`.
pub fn decode_sasl_plain_response(data: &[u8]) -> Option<(String, String, String)> {
    let mut parts = data.split(|b| *b == 0);
    let authzid = std::str::from_utf8(parts.next()?).ok()?.to_owned();
    let username = std::str::from_utf8(parts.next()?).ok()?.to_owned();
    let password = std::str::from_utf8(parts.next()?).ok()?.to_owned();
    if parts.next().is_some() {
        return None;
    }
    Some((authzid, username, password))
}

/// SASL `sasl-mechanisms` (`0x40`) performative.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaslMechanisms {
    /// List of SASL mechanisms supported by the server.
    pub sasl_server_mechanisms: Vec<String>,
}

/// SASL `sasl-init` (`0x41`) performative.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaslInit {
    /// Selected SASL mechanism name.
    pub mechanism: String,
    /// Optional initial security response.
    pub initial_response: Option<Bytes>,
    /// Optional target virtual host name.
    pub hostname: Option<String>,
}

/// SASL `sasl-challenge` (`0x42`) performative.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaslChallenge {
    /// Challenge bytes sent by the server.
    pub challenge: Bytes,
}

/// SASL `sasl-response` (`0x43`) performative.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaslResponse {
    /// Response bytes sent by the client.
    pub response: Bytes,
}

/// SASL `sasl-outcome` (`0x44`) performative.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaslOutcome {
    /// Outcome status code.
    pub code: SaslCode,
    /// Optional additional outcome payload.
    pub additional_data: Option<Bytes>,
}

/// Union of all AMQP 1.0 SASL performatives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SaslFrame {
    /// Server-advertised mechanisms (`0x40`).
    Mechanisms(SaslMechanisms),
    /// Client mechanism selection and optional initial response (`0x41`).
    Init(SaslInit),
    /// Server challenge (`0x42`).
    Challenge(SaslChallenge),
    /// Client challenge response (`0x43`).
    Response(SaslResponse),
    /// Server authentication outcome (`0x44`).
    Outcome(SaslOutcome),
}

impl SaslFrame {
    /// Encodes this SASL performative into an AMQP described-list value.
    pub fn to_amqp_value(&self) -> AmqpValue {
        match self {
            Self::Mechanisms(m) => described_list(
                sasl_descriptor::SASL_MECHANISMS,
                vec![opt_symbols(&m.sasl_server_mechanisms)],
            ),
            Self::Init(i) => described_list(
                sasl_descriptor::SASL_INIT,
                vec![
                    AmqpValue::Symbol(i.mechanism.clone()),
                    i.initial_response
                        .clone()
                        .map_or(AmqpValue::Null, AmqpValue::Binary),
                    opt_str(i.hostname.as_deref()),
                ],
            ),
            Self::Challenge(c) => described_list(
                sasl_descriptor::SASL_CHALLENGE,
                vec![AmqpValue::Binary(c.challenge.clone())],
            ),
            Self::Response(r) => described_list(
                sasl_descriptor::SASL_RESPONSE,
                vec![AmqpValue::Binary(r.response.clone())],
            ),
            Self::Outcome(o) => described_list(
                sasl_descriptor::SASL_OUTCOME,
                vec![
                    AmqpValue::Ubyte(o.code as u8),
                    o.additional_data
                        .clone()
                        .map_or(AmqpValue::Null, AmqpValue::Binary),
                ],
            ),
        }
    }

    /// Serializes this SASL performative to `buf`.
    pub fn encode(&self, buf: &mut BytesMut) -> Result<(), ProtocolError> {
        Ok(self.to_amqp_value().encode(buf)?)
    }

    /// Decodes a SASL performative from `buf`.
    pub fn decode(buf: &mut Bytes) -> Result<Self, ProtocolError> {
        let val = AmqpValue::decode(buf)?;
        Self::from_amqp_value(val)
    }

    /// Converts an [`AmqpValue`] into a [`SaslFrame`].
    pub fn from_amqp_value(val: AmqpValue) -> Result<Self, ProtocolError> {
        let (desc, inner) = expect_described(val, "sasl-performative")?;
        match &desc {
            Descriptor::Ulong(sasl_descriptor::SASL_MECHANISMS) => {
                let items = expect_list(inner, "sasl-mechanisms")?;
                let mechs = decode_symbol_multiple(
                    &items,
                    0,
                    "sasl-mechanisms",
                    "sasl-server-mechanisms",
                )?;
                if mechs.is_empty() {
                    return Err(ProtocolError::MissingField {
                        performative: "sasl-mechanisms",
                        field: "sasl-server-mechanisms",
                    });
                }
                Ok(Self::Mechanisms(SaslMechanisms {
                    sasl_server_mechanisms: mechs,
                }))
            }
            Descriptor::Symbol(s) if s == "amqp:sasl-mechanisms:list" => {
                let items = expect_list(inner, "sasl-mechanisms")?;
                let mechs = decode_symbol_multiple(
                    &items,
                    0,
                    "sasl-mechanisms",
                    "sasl-server-mechanisms",
                )?;
                if mechs.is_empty() {
                    return Err(ProtocolError::MissingField {
                        performative: "sasl-mechanisms",
                        field: "sasl-server-mechanisms",
                    });
                }
                Ok(Self::Mechanisms(SaslMechanisms {
                    sasl_server_mechanisms: mechs,
                }))
            }
            Descriptor::Ulong(sasl_descriptor::SASL_INIT) => {
                decode_sasl_init(expect_list(inner, "sasl-init")?)
            }
            Descriptor::Symbol(s) if s == "amqp:sasl-init:list" => {
                decode_sasl_init(expect_list(inner, "sasl-init")?)
            }
            Descriptor::Ulong(sasl_descriptor::SASL_CHALLENGE) => {
                let items = expect_list(inner, "sasl-challenge")?;
                Ok(Self::Challenge(SaslChallenge {
                    challenge: req_binary(&items, 0, "sasl-challenge", "challenge")?,
                }))
            }
            Descriptor::Symbol(s) if s == "amqp:sasl-challenge:list" => {
                let items = expect_list(inner, "sasl-challenge")?;
                Ok(Self::Challenge(SaslChallenge {
                    challenge: req_binary(&items, 0, "sasl-challenge", "challenge")?,
                }))
            }
            Descriptor::Ulong(sasl_descriptor::SASL_RESPONSE) => {
                let items = expect_list(inner, "sasl-response")?;
                Ok(Self::Response(SaslResponse {
                    response: req_binary(&items, 0, "sasl-response", "response")?,
                }))
            }
            Descriptor::Symbol(s) if s == "amqp:sasl-response:list" => {
                let items = expect_list(inner, "sasl-response")?;
                Ok(Self::Response(SaslResponse {
                    response: req_binary(&items, 0, "sasl-response", "response")?,
                }))
            }
            Descriptor::Ulong(sasl_descriptor::SASL_OUTCOME) => {
                decode_sasl_outcome(expect_list(inner, "sasl-outcome")?)
            }
            Descriptor::Symbol(s) if s == "amqp:sasl-outcome:list" => {
                decode_sasl_outcome(expect_list(inner, "sasl-outcome")?)
            }
            Descriptor::Ulong(code) => Err(ProtocolError::UnknownDescriptor(format!("0x{code:x}"))),
            Descriptor::Symbol(sym) => Err(ProtocolError::UnknownDescriptor(sym.clone())),
        }
    }
}

fn decode_sasl_init(items: Vec<AmqpValue>) -> Result<SaslFrame, ProtocolError> {
    let mechanism = req_symbol(&items, 0, "sasl-init", "mechanism")?;
    let initial_response = opt_binary_field(&items, 1, "sasl-init", "initial-response")?;
    let hostname = opt_str_field(&items, 2, "sasl-init", "hostname")?;
    Ok(SaslFrame::Init(SaslInit {
        mechanism,
        initial_response,
        hostname,
    }))
}

fn decode_sasl_outcome(items: Vec<AmqpValue>) -> Result<SaslFrame, ProtocolError> {
    let code = SaslCode::from_u8(req_u8(&items, 0, "sasl-outcome", "code")?)?;
    let additional_data = opt_binary_field(&items, 1, "sasl-outcome", "additional-data")?;
    Ok(SaslFrame::Outcome(SaslOutcome {
        code,
        additional_data,
    }))
}
