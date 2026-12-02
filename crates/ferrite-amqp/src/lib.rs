//! # `ferrite-amqp`
//!
//! A clean-room, pure-Rust **OASIS AMQP 1.0** protocol library with a Sans-I/O core,
//! zero-copy `bytes` framing, and optional [`tokio`] / `rustls` async transport.
//!
//! ## Architecture
//!
//! - [`types`] (`ferrite-amqp-types`) — Complete OASIS AMQP 1.0 type system and binary codec.
//! - [`protocol`] (`ferrite-amqp-protocol`) — Sans-I/O framing, SASL (`ANONYMOUS`, `PLAIN`, `MSSBCBS`),
//!   transport performatives, message sections, and [`ConnectionEngine`].
//! - [`tokio`] (`ferrite-amqp-tokio`, behind the `tokio` feature) — Async TCP/TLS [`AmqpListener`],
//!   [`AmqpClient`], and ergonomic [`ServerConnection`], [`SessionHandle`], and [`LinkHandle`] APIs.
//!
//! ## Feature Flags
//!
//! - `tokio` *(enabled by default)* — Enables the async Tokio/TLS transport module [`tokio`].
//! - `self-signed` — Enables self-signed TLS certificate generation via `rcgen` for local development and tests.
//!
//! ## Quick Start (Sans-I/O)
//!
//! ```rust
//! use bytes::BytesMut;
//! use ferrite_amqp::{ConnectionEngine, EngineConfig};
//!
//! let mut client = ConnectionEngine::new(EngineConfig::client("client-1"));
//! let mut server = ConnectionEngine::new(EngineConfig::server("broker-1"));
//!
//! let mut wire = BytesMut::new();
//! client.poll_transmit(&mut wire);
//! let _events = server.feed_bytes(&mut wire).expect("valid header");
//! ```

#![warn(missing_docs)]

pub use ferrite_amqp_protocol as protocol;
pub use ferrite_amqp_types as types;

#[cfg(feature = "tokio")]
pub use ferrite_amqp_tokio as tokio;

pub use ferrite_amqp_protocol::{
    AmqpError, AmqpMessage, Attach, Begin, Close, ConnectionEngine, ConnectionRole, DeliveryState,
    Detach, Disposition, End, EngineConfig, Fields, Flow, LinkConfig, MessageBody, MessageHeader,
    MessageId, MessageProperties, Open, Performative, ProtocolError, ProtocolEvent,
    ReceiverSettleMode, Role, SaslClientConfig, SaslCode, SaslServerPolicy, SenderSettleMode,
    Source, Target, Transfer, sasl_mechanism,
};
pub use ferrite_amqp_types::{AmqpValue, Decode, Descriptor, Encode, TypeError};

#[cfg(feature = "tokio")]
pub use ferrite_amqp_tokio::{
    AmqpClient, AmqpListener, ClientConnection, DEFAULT_AMQPS_PORT, DEFAULT_AMQP_PORT, Delivery,
    IncomingLink, LinkHandle, ServerConnection, SessionHandle, TransportError,
    client_tls_connector, parse_server_name, server_tls_acceptor,
};

#[cfg(all(feature = "tokio", feature = "self-signed"))]
pub use ferrite_amqp_tokio::{SelfSignedIdentity, generate_self_signed_tls};
