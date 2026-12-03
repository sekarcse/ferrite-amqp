# ferrite-amqp

A clean-room, pure-Rust **OASIS AMQP 1.0** protocol library with a Sans-I/O core, zero-copy `bytes` framing, and optional Tokio/TLS transport.

Designed to support both client and broker/server roles, SASL authentication (`ANONYMOUS`, `PLAIN`, `MSSBCBS`), and custom AMQP nodes such as `$cbs` and `$management`.

## Workspace Crates

| Crate | Description |
|---|---|
| `ferrite-amqp-types` | Complete OASIS AMQP 1.0 type system and zero-copy binary codec |
| `ferrite-amqp-protocol` | Sans-I/O framing, SASL, transport performatives, message sections, and `ConnectionEngine` |
| `ferrite-amqp-tokio` | Async TCP/TLS `AmqpListener`, `AmqpClient`, and ergonomic `ServerConnection` / `SessionHandle` / `LinkHandle` |
| `ferrite-amqp` | Umbrella crate re-exporting public APIs behind feature flags (`tokio`, `self-signed`) |

## Architectural Principles

- **Sans-I/O Core:** Binary serialization and protocol state machines are decoupled from async runtimes and sockets.
- **Zero-Copy Buffers:** Wire framing and payload slicing operate on `bytes::Bytes` and `bytes::BytesMut`.
- **Zero Panics in Library Code:** No `.unwrap()` or `.expect()` in non-test library code; structured errors via `thiserror`.

## Usage

Add `ferrite-amqp` to your `Cargo.toml`:

```toml
[dependencies]
ferrite-amqp = "0.1"
```

To use only the Sans-I/O core without `tokio`:

```toml
[dependencies]
ferrite-amqp = { version = "0.1", default-features = false }
```

Run the included broker example:

```sh
cargo run -p ferrite-amqp --example simple_broker
```

Run the in-memory queue broker demo:

```sh
cargo run -p ferrite-amqp --example queue_broker
```

The queue demo runs a producer and consumer against a local AMQP 1.0 connection. It keeps one queue in memory for the duration of the example; it is not a persistent broker or an Azure Service Bus-compatible emulator.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT License](LICENSE-MIT) at your option.
