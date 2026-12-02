//! OASIS AMQP 1.0 binary type system and zero-copy codec.

pub mod decode;
pub mod encode;
pub mod error;
pub mod value;

pub use decode::Decode;
pub use encode::{Encode, encode_binary, encode_str, encode_symbol};
pub use error::TypeError;
pub use value::{AmqpValue, Descriptor, format_code};

#[cfg(test)]
mod tests {
    use bytes::{Buf, Bytes, BytesMut};

    use super::*;

    fn round_trip(val: &AmqpValue) -> AmqpValue {
        let mut buf = BytesMut::new();
        val.encode(&mut buf).expect("encode should succeed");
        let mut bytes = buf.freeze();
        let decoded = AmqpValue::decode(&mut bytes).expect("decode should succeed");
        assert!(!bytes.has_remaining(), "trailing bytes left after decode");
        decoded
    }

    #[test]
    fn compact_encodings_match_spec() {
        let mut buf = BytesMut::new();

        AmqpValue::Null.encode(&mut buf).unwrap();
        assert_eq!(&buf[..], &[0x40]);
        buf.clear();

        AmqpValue::Boolean(true).encode(&mut buf).unwrap();
        assert_eq!(&buf[..], &[0x41]);
        buf.clear();

        AmqpValue::Boolean(false).encode(&mut buf).unwrap();
        assert_eq!(&buf[..], &[0x42]);
        buf.clear();

        AmqpValue::Uint(0).encode(&mut buf).unwrap();
        assert_eq!(&buf[..], &[0x43]); // uint0
        buf.clear();

        AmqpValue::Uint(42).encode(&mut buf).unwrap();
        assert_eq!(&buf[..], &[0x52, 42]); // smalluint
        buf.clear();

        AmqpValue::Uint(0x1234_5678).encode(&mut buf).unwrap();
        assert_eq!(&buf[..], &[0x70, 0x12, 0x34, 0x56, 0x78]);
        buf.clear();

        AmqpValue::Ulong(0).encode(&mut buf).unwrap();
        assert_eq!(&buf[..], &[0x44]); // ulong0
        buf.clear();

        AmqpValue::Ulong(255).encode(&mut buf).unwrap();
        assert_eq!(&buf[..], &[0x53, 255]); // smallulong
        buf.clear();

        AmqpValue::Ulong(256).encode(&mut buf).unwrap();
        assert_eq!(&buf[..], &[0x80, 0, 0, 0, 0, 0, 0, 1, 0]);
        buf.clear();

        AmqpValue::Int(-128).encode(&mut buf).unwrap();
        assert_eq!(&buf[..], &[0x54, 0x80]); // smallint
        buf.clear();

        AmqpValue::Int(128).encode(&mut buf).unwrap();
        assert_eq!(&buf[..], &[0x71, 0, 0, 0, 128]);
        buf.clear();

        AmqpValue::Long(-1).encode(&mut buf).unwrap();
        assert_eq!(&buf[..], &[0x55, 0xff]); // smalllong
        buf.clear();

        AmqpValue::List(vec![]).encode(&mut buf).unwrap();
        assert_eq!(&buf[..], &[0x45]); // list0
    }

    #[test]
    fn decode_non_compact_boolean_and_integers() {
        let mut b = Bytes::from_static(&[0x56, 0x01, 0x56, 0x00, 0x70, 0, 0, 0, 0]);
        assert_eq!(AmqpValue::decode(&mut b).unwrap(), AmqpValue::Boolean(true));
        assert_eq!(
            AmqpValue::decode(&mut b).unwrap(),
            AmqpValue::Boolean(false)
        );
        assert_eq!(AmqpValue::decode(&mut b).unwrap(), AmqpValue::Uint(0));
        assert!(!b.has_remaining());

        let mut bad_bool = Bytes::from_static(&[0x56, 0x02]);
        assert_eq!(
            AmqpValue::decode(&mut bad_bool),
            Err(TypeError::InvalidBoolean(0x02))
        );
    }

    #[test]
    fn round_trip_all_primitives_and_variable_types() {
        let long_str = "x".repeat(300);
        let long_bin = Bytes::from(vec![0xab; 300]);
        let long_sym = "s".repeat(300);
        let values = vec![
            AmqpValue::Null,
            AmqpValue::Boolean(true),
            AmqpValue::Boolean(false),
            AmqpValue::Ubyte(250),
            AmqpValue::Ushort(65_000),
            AmqpValue::Uint(0),
            AmqpValue::Uint(7),
            AmqpValue::Uint(100_000),
            AmqpValue::Ulong(0),
            AmqpValue::Ulong(99),
            AmqpValue::Ulong(1_000_000_000_000),
            AmqpValue::Byte(-42),
            AmqpValue::Short(-32_000),
            AmqpValue::Int(-100),
            AmqpValue::Int(100_000),
            AmqpValue::Long(-5),
            AmqpValue::Long(i64::MIN),
            AmqpValue::Float(3.5),
            AmqpValue::Double(-123.456_789),
            AmqpValue::Timestamp(1_700_000_000_000),
            AmqpValue::Uuid([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]),
            AmqpValue::Binary(Bytes::from_static(b"hello")),
            AmqpValue::Binary(long_bin),
            AmqpValue::String("ferrite-amqp".to_owned()),
            AmqpValue::String(long_str),
            AmqpValue::Symbol("amqp:accepted:list".to_owned()),
            AmqpValue::Symbol(long_sym),
        ];

        for v in &values {
            assert_eq!(round_trip(v), *v);
        }
    }

    #[test]
    fn round_trip_compounds_and_large_upgrade() {
        let small_list = AmqpValue::List(vec![
            AmqpValue::Uint(1),
            AmqpValue::String("ok".to_owned()),
            AmqpValue::Null,
        ]);
        assert_eq!(round_trip(&small_list), small_list);

        // Exceeds 255 bytes to trigger list8 -> list32 upgrade.
        let large_list = AmqpValue::List(vec![AmqpValue::String("a".repeat(260))]);
        let mut buf = BytesMut::new();
        large_list.encode(&mut buf).unwrap();
        assert_eq!(buf[0], format_code::LIST32);
        assert_eq!(round_trip(&large_list), large_list);

        let map = AmqpValue::Map(vec![
            (
                AmqpValue::Symbol("key1".to_owned()),
                AmqpValue::String("val1".to_owned()),
            ),
            (AmqpValue::Uint(2), AmqpValue::Boolean(true)),
        ]);
        assert_eq!(round_trip(&map), map);
    }

    #[test]
    fn round_trip_arrays_including_promoted_and_described() {
        let empty_arr = AmqpValue::Array(vec![]);
        assert_eq!(round_trip(&empty_arr), empty_arr);

        let bool_arr = AmqpValue::Array(vec![
            AmqpValue::Boolean(true),
            AmqpValue::Boolean(false),
            AmqpValue::Boolean(true),
        ]);
        assert_eq!(round_trip(&bool_arr), bool_arr);

        // Mixed uint widths unify to the widest constructor (0x70).
        let uint_arr = AmqpValue::Array(vec![
            AmqpValue::Uint(0),
            AmqpValue::Uint(42),
            AmqpValue::Uint(50_000),
        ]);
        assert_eq!(round_trip(&uint_arr), uint_arr);

        // Described array (e.g., list of described outcomes).
        let described_arr = AmqpValue::Array(vec![
            AmqpValue::Described(Descriptor::Ulong(0x24), Box::new(AmqpValue::List(vec![]))),
            AmqpValue::Described(
                Descriptor::Ulong(0x24),
                Box::new(AmqpValue::List(vec![AmqpValue::Null])),
            ),
        ]);
        assert_eq!(round_trip(&described_arr), described_arr);

        // Heterogeneous array must fail cleanly.
        let bad = AmqpValue::Array(vec![AmqpValue::Uint(1), AmqpValue::String("no".to_owned())]);
        let mut buf = BytesMut::new();
        assert_eq!(bad.encode(&mut buf), Err(TypeError::HeterogeneousArray));
    }

    #[test]
    fn round_trip_nested_described_types() {
        let open_like = AmqpValue::Described(
            Descriptor::Ulong(0x10),
            Box::new(AmqpValue::List(vec![
                AmqpValue::String("container-1".to_owned()),
                AmqpValue::String("localhost".to_owned()),
                AmqpValue::Uint(65_536),
                AmqpValue::Described(
                    Descriptor::Symbol("custom:ext:list".to_owned()),
                    Box::new(AmqpValue::Map(vec![(
                        AmqpValue::Symbol("cbs".to_owned()),
                        AmqpValue::Boolean(true),
                    )])),
                ),
            ])),
        );
        assert_eq!(round_trip(&open_like), open_like);
    }

    #[test]
    fn rejects_malformed_inputs_without_panicking() {
        // Truncated u32
        let mut eof = Bytes::from_static(&[0x70, 0x00, 0x01]);
        assert!(matches!(
            AmqpValue::decode(&mut eof),
            Err(TypeError::UnexpectedEof { .. })
        ));

        // Odd map count
        let mut odd_map = Bytes::from_static(&[0xc1, 0x02, 0x01, 0x40]);
        assert_eq!(
            AmqpValue::decode(&mut odd_map),
            Err(TypeError::OddMapCount(1))
        );

        // Invalid descriptor (boolean instead of ulong/symbol)
        let mut bad_desc = Bytes::from_static(&[0x00, 0x41, 0x40]);
        assert_eq!(
            AmqpValue::decode(&mut bad_desc),
            Err(TypeError::InvalidDescriptor)
        );

        // Non-ASCII symbol
        let mut bad_sym = BytesMut::new();
        assert_eq!(
            AmqpValue::Symbol("héllo".to_owned()).encode(&mut bad_sym),
            Err(TypeError::NonAsciiSymbol)
        );
    }
}
