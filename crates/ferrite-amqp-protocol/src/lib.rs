//! Sans-I/O OASIS AMQP 1.0 protocol framing, SASL, performatives, and state machines.

mod codec_util;
pub mod engine;
pub mod error;
pub mod frame;
pub mod message;
pub mod performative;
pub mod sasl;

pub use engine::{
    ConnectionEngine, ConnectionRole, EngineConfig, LinkConfig, ProtocolEvent, SaslClientConfig,
    SaslServerPolicy,
};
pub use error::ProtocolError;
pub use frame::{
    AMQP_HEADER_BYTES, Frame, FrameHeader, FrameType, MIN_FRAME_HEADER_SIZE, ProtocolHeader,
    SASL_HEADER_BYTES,
};
pub use message::{
    AmqpMessage, Annotations, ApplicationProperties, MessageBody, MessageHeader, MessageId,
    MessageProperties, section_descriptor,
};
pub use performative::{
    AmqpError, Attach, Begin, Close, DeliveryState, Detach, Disposition, End, Fields, Flow, Open,
    Performative, ReceiverSettleMode, Role, SenderSettleMode, Source, Target, Transfer, descriptor,
};
pub use sasl::{
    SaslChallenge, SaslCode, SaslFrame, SaslInit, SaslMechanisms, SaslOutcome, SaslResponse,
    decode_sasl_plain_response, encode_sasl_plain_response, sasl_descriptor, sasl_mechanism,
};

#[cfg(test)]
mod tests {
    use bytes::{Bytes, BytesMut};
    use ferrite_amqp_types::AmqpValue;

    use super::*;

    #[test]
    fn protocol_headers_and_streaming_frames() {
        let mut buf = BytesMut::new();
        ProtocolHeader::SASL.encode(&mut buf);
        assert_eq!(&buf[..], b"AMQP\x03\x01\x00\x00");
        assert_eq!(
            ProtocolHeader::try_decode(&mut buf).unwrap(),
            Some(ProtocolHeader::SASL)
        );
        assert!(buf.is_empty());

        ProtocolHeader::AMQP.encode(&mut buf);
        assert_eq!(&buf[..], b"AMQP\x00\x01\x00\x00");
        assert_eq!(
            ProtocolHeader::try_decode(&mut buf).unwrap(),
            Some(ProtocolHeader::AMQP)
        );

        // Partial frame must return Ok(None) without consuming bytes.
        let frame = Frame {
            frame_type: FrameType::Amqp,
            channel: 3,
            extended_header: Bytes::from_static(b"\x01\x02"),
            payload: Bytes::from_static(b"hello-amqp"),
        };
        let mut encoded = BytesMut::new();
        frame.encode(&mut encoded).unwrap();

        let mut stream = BytesMut::from(&encoded[..5]);
        assert_eq!(Frame::try_decode(&mut stream, 65_536).unwrap(), None);
        assert_eq!(stream.len(), 5);

        stream.extend_from_slice(&encoded[5..]);
        let decoded = Frame::try_decode(&mut stream, 65_536).unwrap().unwrap();
        assert_eq!(decoded.frame_type, FrameType::Amqp);
        assert_eq!(decoded.channel, 3);
        assert_eq!(&decoded.extended_header[..], b"\x01\x02\x00\x00");
        assert_eq!(decoded.payload, Bytes::from_static(b"hello-amqp"));

        // Heartbeat round-trip.
        let mut hb = BytesMut::new();
        Frame::heartbeat().encode(&mut hb).unwrap();
        assert_eq!(hb.len(), 8);
        let decoded_hb = Frame::try_decode(&mut hb, 65_536).unwrap().unwrap();
        assert!(decoded_hb.is_empty());
    }

    #[test]
    fn sasl_performatives_round_trip() {
        let frames = vec![
            SaslFrame::Mechanisms(SaslMechanisms {
                sasl_server_mechanisms: vec![
                    sasl_mechanism::ANONYMOUS.to_owned(),
                    sasl_mechanism::PLAIN.to_owned(),
                    sasl_mechanism::MSSBCBS.to_owned(),
                ],
            }),
            SaslFrame::Init(SaslInit {
                mechanism: sasl_mechanism::PLAIN.to_owned(),
                initial_response: Some(encode_sasl_plain_response("", "user", "secret")),
                hostname: Some("servicebus.local".to_owned()),
            }),
            SaslFrame::Init(SaslInit {
                mechanism: sasl_mechanism::MSSBCBS.to_owned(),
                initial_response: Some(Bytes::new()),
                hostname: None,
            }),
            SaslFrame::Challenge(SaslChallenge {
                challenge: Bytes::from_static(b"nonce-123"),
            }),
            SaslFrame::Response(SaslResponse {
                response: Bytes::from_static(b"sig-456"),
            }),
            SaslFrame::Outcome(SaslOutcome {
                code: SaslCode::Ok,
                additional_data: None,
            }),
        ];

        for sasl in frames {
            let mut payload = BytesMut::new();
            sasl.encode(&mut payload).unwrap();
            let frame = Frame::sasl(payload.freeze());
            let mut wire = BytesMut::new();
            frame.encode(&mut wire).unwrap();

            let decoded_frame = Frame::try_decode(&mut wire, 65_536).unwrap().unwrap();
            assert_eq!(decoded_frame.frame_type, FrameType::Sasl);
            let mut body = decoded_frame.payload;
            let decoded_sasl = SaslFrame::decode(&mut body).unwrap();
            assert_eq!(decoded_sasl, sasl);
        }

        let plain = encode_sasl_plain_response("authz", "alice", "pw");
        assert_eq!(
            decode_sasl_plain_response(&plain),
            Some(("authz".to_owned(), "alice".to_owned(), "pw".to_owned()))
        );
    }

    #[test]
    fn all_amqp_performatives_and_delivery_states_round_trip() {
        let performatives = vec![
            Performative::Open(Open {
                container_id: "client-1".to_owned(),
                hostname: Some("localhost".to_owned()),
                max_frame_size: Some(65_536),
                channel_max: Some(255),
                idle_time_out: Some(30_000),
                outgoing_locales: vec!["en-US".to_owned()],
                incoming_locales: vec!["en-US".to_owned()],
                offered_capabilities: vec!["ANONYMOUS-RELAY".to_owned()],
                desired_capabilities: vec!["SHARED-SUBS".to_owned()],
                properties: Some(vec![(
                    "product".to_owned(),
                    AmqpValue::String("ferrite".to_owned()),
                )]),
            }),
            Performative::Begin(Begin {
                remote_channel: Some(0),
                next_outgoing_id: 1,
                incoming_window: 2048,
                outgoing_window: 2048,
                handle_max: Some(1024),
                offered_capabilities: vec![],
                desired_capabilities: vec![],
                properties: None,
            }),
            Performative::Attach(Box::new(Attach {
                name: "cbs-sender".to_owned(),
                handle: 0,
                role: Role::Sender,
                snd_settle_mode: Some(SenderSettleMode::Mixed),
                rcv_settle_mode: Some(ReceiverSettleMode::First),
                source: Some(Source::with_address("client-reply")),
                target: Some(Target::with_address("$cbs")),
                unsettled: None,
                incomplete_unsettled: Some(false),
                initial_delivery_count: Some(0),
                max_message_size: Some(262_144),
                offered_capabilities: vec![],
                desired_capabilities: vec![],
                properties: None,
            })),
            Performative::Flow(Flow {
                next_incoming_id: Some(1),
                incoming_window: 2048,
                next_outgoing_id: 1,
                outgoing_window: 2048,
                handle: Some(0),
                delivery_count: Some(0),
                link_credit: Some(100),
                available: Some(0),
                drain: Some(false),
                echo: Some(false),
                properties: None,
            }),
            Performative::Disposition(Disposition {
                role: Role::Receiver,
                first: 0,
                last: Some(2),
                settled: Some(true),
                state: Some(DeliveryState::Accepted),
                batchable: Some(false),
            }),
            Performative::Disposition(Disposition {
                role: Role::Receiver,
                first: 3,
                last: None,
                settled: Some(true),
                state: Some(DeliveryState::Rejected {
                    error: Some(AmqpError::new(
                        "amqp:invalid-field",
                        Some("bad payload".to_owned()),
                    )),
                }),
                batchable: None,
            }),
            Performative::Disposition(Disposition {
                role: Role::Receiver,
                first: 4,
                last: None,
                settled: Some(true),
                state: Some(DeliveryState::Released),
                batchable: None,
            }),
            Performative::Disposition(Disposition {
                role: Role::Receiver,
                first: 5,
                last: None,
                settled: Some(true),
                state: Some(DeliveryState::Modified {
                    delivery_failed: Some(true),
                    undeliverable_here: Some(false),
                    message_annotations: Some(vec![(
                        "x-opt-delivery-delay".to_owned(),
                        AmqpValue::Uint(500),
                    )]),
                }),
                batchable: None,
            }),
            Performative::Detach(Detach {
                handle: 0,
                closed: Some(true),
                error: None,
            }),
            Performative::End(End { error: None }),
            Performative::Close(Close {
                error: Some(AmqpError::new("amqp:connection:forced", None)),
            }),
        ];

        for perf in performatives {
            let mut body = BytesMut::new();
            perf.encode(&mut body).unwrap();
            let frame = Frame::amqp(1, body.freeze());
            let mut wire = BytesMut::new();
            frame.encode(&mut wire).unwrap();

            let decoded_frame = Frame::try_decode(&mut wire, 65_536).unwrap().unwrap();
            let (decoded_perf, trailing) =
                Performative::decode_frame_body(decoded_frame.payload).unwrap();
            assert!(trailing.is_empty());
            assert_eq!(decoded_perf, perf);
        }
    }

    #[test]
    fn multi_section_message_and_transfer_frame_round_trip() {
        let msg = AmqpMessage {
            header: Some(MessageHeader {
                durable: Some(true),
                priority: Some(4),
                ttl: Some(60_000),
                first_acquirer: Some(true),
                delivery_count: Some(0),
            }),
            delivery_annotations: Some(vec![(
                AmqpValue::Symbol("x-opt-lock-token".to_owned()),
                AmqpValue::Uuid([7; 16]),
            )]),
            message_annotations: Some(vec![(
                AmqpValue::Symbol("x-opt-sequence-number".to_owned()),
                AmqpValue::Long(42),
            )]),
            properties: Some(MessageProperties {
                message_id: Some(MessageId::from("msg-123")),
                to: Some("orders-queue".to_owned()),
                subject: Some("OrderCreated".to_owned()),
                reply_to: Some("orders-reply".to_owned()),
                correlation_id: Some(MessageId::from(99_u64)),
                content_type: Some("application/json".to_owned()),
                group_id: Some("session-1".to_owned()),
                ..MessageProperties::default()
            }),
            application_properties: Some(vec![
                ("tenant".to_owned(), AmqpValue::String("acme".to_owned())),
                ("retry".to_owned(), AmqpValue::Int(1)),
            ]),
            body: MessageBody::Data(vec![Bytes::from_static(br#"{"orderId":1}"#)]),
            footer: Some(vec![(
                AmqpValue::Symbol("checksum".to_owned()),
                AmqpValue::Uint(0xdead_beef),
            )]),
        };

        let msg_bytes = msg.to_bytes().unwrap();
        let transfer = Transfer {
            handle: 0,
            delivery_id: Some(0),
            delivery_tag: Some(Bytes::from_static(b"\x00\x00\x00\x01")),
            message_format: Some(0),
            settled: Some(false),
            more: Some(false),
            rcv_settle_mode: None,
            state: None,
            resume: None,
            aborted: None,
            batchable: None,
        };

        let mut payload = BytesMut::new();
        Performative::encode_transfer(&transfer, &msg_bytes, &mut payload).unwrap();
        let mut wire = BytesMut::new();
        Frame::amqp(0, payload.freeze()).encode(&mut wire).unwrap();

        let frame = Frame::try_decode(&mut wire, 65_536).unwrap().unwrap();
        let (perf, body_bytes) = Performative::decode_frame_body(frame.payload).unwrap();
        assert_eq!(perf, Performative::Transfer(transfer));

        let decoded_msg = AmqpMessage::decode(body_bytes).unwrap();
        assert_eq!(decoded_msg, msg);

        // Also verify AmqpValue body section round-trip.
        let val_msg = AmqpMessage::with_value(AmqpValue::Map(vec![(
            AmqpValue::String("status".to_owned()),
            AmqpValue::String("ok".to_owned()),
        )]));
        let raw = val_msg.to_bytes().unwrap();
        assert_eq!(AmqpMessage::decode(raw).unwrap(), val_msg);
    }

    fn pump(
        client: &mut ConnectionEngine,
        server: &mut ConnectionEngine,
    ) -> (Vec<ProtocolEvent>, Vec<ProtocolEvent>) {
        let mut client_events = Vec::new();
        let mut server_events = Vec::new();
        let mut c2s = BytesMut::new();
        let mut s2c = BytesMut::new();

        loop {
            let mut progressed = false;
            client.poll_transmit(&mut c2s);
            if !c2s.is_empty() {
                progressed = true;
                server_events.extend(server.feed_bytes(&mut c2s).unwrap());
            }
            server.poll_transmit(&mut s2c);
            if !s2c.is_empty() {
                progressed = true;
                client_events.extend(client.feed_bytes(&mut s2c).unwrap());
            }
            if !progressed {
                break;
            }
        }
        (client_events, server_events)
    }

    #[test]
    fn sans_io_client_to_server_full_lifecycle() {
        let mut client_cfg = EngineConfig::client("rust-client");
        client_cfg.client_sasl = SaslClientConfig::Plain {
            authzid: None,
            username: "sender".to_owned(),
            password: "s3cr3t".to_owned(),
        };
        let mut server_cfg = EngineConfig::server("ferrite-broker");
        server_cfg.server_sasl = SaslServerPolicy::Required {
            mechanisms: vec![
                sasl_mechanism::ANONYMOUS.to_owned(),
                sasl_mechanism::PLAIN.to_owned(),
                sasl_mechanism::MSSBCBS.to_owned(),
            ],
            plain_credentials: Some(("sender".to_owned(), "s3cr3t".to_owned())),
        };

        let mut client = ConnectionEngine::new(client_cfg);
        let mut server = ConnectionEngine::new(server_cfg);

        let (c_ev, s_ev) = pump(&mut client, &mut server);
        assert!(client.is_opened());
        assert!(server.is_opened());
        assert!(c_ev.contains(&ProtocolEvent::SaslAuthenticated {
            mechanism: "PLAIN".to_owned(),
            identity: Some("sender".to_owned()),
        }));
        assert!(s_ev.contains(&ProtocolEvent::SaslAuthenticated {
            mechanism: "PLAIN".to_owned(),
            identity: Some("sender".to_owned()),
        }));

        // Client begins session and attaches sender link to "orders".
        let ch = client.begin_session().unwrap();
        let handle = client
            .attach_link(ch, LinkConfig::sender("orders-tx", "orders"))
            .unwrap();
        let (c_ev, s_ev) = pump(&mut client, &mut server);
        assert!(c_ev
            .iter()
            .any(|e| matches!(e, ProtocolEvent::SessionBegun { .. })));

        let (srv_ch, srv_handle) = s_ev
            .iter()
            .find_map(|e| match e {
                ProtocolEvent::LinkAttached {
                    channel, handle, ..
                } => Some((*channel, *handle)),
                _ => None,
            })
            .expect("server should observe LinkAttached");

        // Server accepts link and grants 4 credits.
        server.accept_link(srv_ch, srv_handle, None, None).unwrap();
        server.send_flow(srv_ch, srv_handle, 4, false).unwrap();
        let (c_ev, _) = pump(&mut client, &mut server);
        assert!(c_ev.iter().any(|e| matches!(
            e,
            ProtocolEvent::FlowUpdated {
                link_credit: Some(4),
                ..
            }
        )));

        // Client sends message.
        let mut msg = AmqpMessage::with_data(Bytes::from_static(b"order-payload"));
        msg.properties = Some(MessageProperties {
            message_id: Some(MessageId::from("id-1")),
            ..MessageProperties::default()
        });
        let delivery_id = client
            .send_message(ch, handle, None, &msg, false)
            .unwrap();
        let (_, s_ev) = pump(&mut client, &mut server);
        let received = s_ev
            .iter()
            .find_map(|e| match e {
                ProtocolEvent::MessageReceived {
                    delivery_id: did,
                    message,
                    ..
                } => Some((*did, message.clone())),
                _ => None,
            })
            .expect("server should receive message");
        assert_eq!(received.0, delivery_id);
        assert_eq!(received.1, msg);

        // Server settles with Accepted.
        server
            .send_disposition(
                srv_ch,
                Role::Receiver,
                received.0,
                None,
                true,
                Some(DeliveryState::Accepted),
            )
            .unwrap();
        let (c_ev, _) = pump(&mut client, &mut server);
        assert!(c_ev.contains(&ProtocolEvent::DispositionUpdated {
            channel: ch,
            role: Role::Receiver,
            first: delivery_id,
            last: None,
            settled: true,
            state: Some(DeliveryState::Accepted),
        }));

        // Graceful detach, end, and close.
        client.detach_link(ch, handle, true, None).unwrap();
        client.end_session(ch, None).unwrap();
        client.close(None).unwrap();
        let (c_ev, s_ev) = pump(&mut client, &mut server);
        assert!(client.is_closed());
        assert!(server.is_closed());
        assert!(c_ev.contains(&ProtocolEvent::ConnectionClosed { error: None }));
        assert!(s_ev.contains(&ProtocolEvent::ConnectionClosed { error: None }));
    }

    #[test]
    fn sans_io_mssbcbs_and_multiframe_transfer() {
        let mut client_cfg = EngineConfig::client("sb-client");
        client_cfg.client_sasl = SaslClientConfig::MssbCbs;
        client_cfg.max_frame_size = 512;
        let mut server_cfg = EngineConfig::server("sb-emulator");
        server_cfg.max_frame_size = 512;

        let mut client = ConnectionEngine::new(client_cfg);
        let mut server = ConnectionEngine::new(server_cfg);
        pump(&mut client, &mut server);
        assert!(client.is_opened());
        assert_eq!(client.max_frame_size(), 512);

        let ch = client.begin_session().unwrap();
        let handle = client
            .attach_link(ch, LinkConfig::sender("cbs-put", "$cbs"))
            .unwrap();
        let (_, s_ev) = pump(&mut client, &mut server);
        let (srv_ch, srv_handle) = s_ev
            .iter()
            .find_map(|e| match e {
                ProtocolEvent::LinkAttached {
                    channel,
                    handle,
                    target,
                    ..
                } => {
                    assert_eq!(
                        target.as_ref().and_then(|t| t.address.as_deref()),
                        Some("$cbs")
                    );
                    Some((*channel, *handle))
                }
                _ => None,
            })
            .unwrap();

        server.accept_link(srv_ch, srv_handle, None, None).unwrap();
        server.send_flow(srv_ch, srv_handle, 1, false).unwrap();
        pump(&mut client, &mut server);

        // Payload larger than 512-byte max_frame_size to exercise multi-frame reassembly.
        let large_msg = AmqpMessage::with_data(Bytes::from(vec![0x5a; 1500]));
        client
            .send_message(ch, handle, None, &large_msg, true)
            .unwrap();
        let (_, s_ev) = pump(&mut client, &mut server);
        let got = s_ev.into_iter().find_map(|e| match e {
            ProtocolEvent::MessageReceived {
                message, settled, ..
            } => Some((message, settled)),
            _ => None,
        });
        assert_eq!(got, Some((large_msg, true)));
    }

    #[test]
    fn sans_io_rejects_bad_sasl_plain_credentials() {
        let mut client_cfg = EngineConfig::client("bad-client");
        client_cfg.client_sasl = SaslClientConfig::Plain {
            authzid: None,
            username: "alice".to_owned(),
            password: "wrong".to_owned(),
        };
        let mut server_cfg = EngineConfig::server("broker");
        server_cfg.server_sasl = SaslServerPolicy::Required {
            mechanisms: vec![sasl_mechanism::PLAIN.to_owned()],
            plain_credentials: Some(("alice".to_owned(), "correct".to_owned())),
        };

        let mut client = ConnectionEngine::new(client_cfg);
        let mut server = ConnectionEngine::new(server_cfg);

        let mut c2s = BytesMut::new();
        let mut s2c = BytesMut::new();

        client.poll_transmit(&mut c2s);
        server.feed_bytes(&mut c2s).unwrap();
        server.poll_transmit(&mut s2c);
        client.feed_bytes(&mut s2c).unwrap();
        client.poll_transmit(&mut c2s);

        // Server rejects bad credentials and emits SaslOutcome(Auth) before returning Err.
        assert_eq!(
            server.feed_bytes(&mut c2s),
            Err(ProtocolError::SaslFailed(1))
        );
        server.poll_transmit(&mut s2c);
        assert_eq!(
            client.feed_bytes(&mut s2c),
            Err(ProtocolError::SaslFailed(1))
        );
    }
}
