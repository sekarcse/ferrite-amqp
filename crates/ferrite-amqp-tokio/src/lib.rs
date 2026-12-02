//! Async Tokio and TLS transport driver for `ferrite-amqp`.

mod driver;
pub mod error;
pub mod handles;
pub mod listener;
pub mod tls;

pub use error::TransportError;
pub use handles::{
    ClientConnection, Delivery, IncomingLink, LinkHandle, ServerConnection, SessionHandle,
};
pub use listener::{AmqpClient, AmqpListener, DEFAULT_AMQP_PORT, DEFAULT_AMQPS_PORT};
#[cfg(feature = "self-signed")]
pub use tls::{SelfSignedIdentity, generate_self_signed_tls};
pub use tls::{client_tls_connector, parse_server_name, server_tls_acceptor};

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use ferrite_amqp_protocol::{
        AmqpMessage, DeliveryState, EngineConfig, LinkConfig, MessageProperties, SaslClientConfig,
        SaslServerPolicy, sasl_mechanism,
    };

    use super::*;

    async fn run_broker_echo_roundtrip(
        listener: AmqpListener,
        client_task: impl std::future::Future<Output = Result<(), TransportError>>,
    ) {
        let server_task = async move {
            let mut srv_cfg = EngineConfig::server("ferrite-tokio-broker");
            srv_cfg.server_sasl = SaslServerPolicy::Required {
                mechanisms: vec![
                    sasl_mechanism::ANONYMOUS.to_owned(),
                    sasl_mechanism::PLAIN.to_owned(),
                    sasl_mechanism::MSSBCBS.to_owned(),
                ],
                plain_credentials: Some(("guest".to_owned(), "guest".to_owned())),
            };

            let mut conn = listener.accept(srv_cfg).await?;
            assert_eq!(conn.peer_container_id(), "ferrite-tokio-client");

            let mut session = conn
                .accept_session()
                .await?
                .ok_or(TransportError::ConnectionClosed)?;
            let incoming = session
                .accept_link()
                .await?
                .ok_or(TransportError::HandleClosed)?;
            assert_eq!(
                incoming.target().and_then(|t| t.address.as_deref()),
                Some("orders")
            );
            let mut link = incoming.accept(None, None).await?;
            link.grant_credit(8).await?;

            let delivery = link.recv().await?.ok_or(TransportError::HandleClosed)?;
            assert_eq!(
                delivery
                    .message()
                    .properties
                    .as_ref()
                    .and_then(|p| p.subject.as_deref()),
                Some("OrderCreated")
            );
            delivery.accept().await?;

            // Await client detach/close.
            assert!(link.recv().await?.is_none());
            let _ = conn.close(None).await;
            Ok::<_, TransportError>(())
        };

        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::try_join!(server_task, client_task)
        })
        .await
        .expect("broker echo roundtrip timed out")
        .unwrap();
    }

    #[tokio::test]
    async fn tcp_end_to_end_message_transfer() {
        let listener = AmqpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let client_fut = async move {
            let mut cli_cfg = EngineConfig::client("ferrite-tokio-client");
            cli_cfg.client_sasl = SaslClientConfig::Plain {
                authzid: None,
                username: "guest".to_owned(),
                password: "guest".to_owned(),
            };
            let conn = AmqpClient::connect(addr, cli_cfg).await?;
            let session = conn.begin_session().await?;
            let link = session
                .attach_link(LinkConfig::sender("orders-sender", "orders"))
                .await?;

            let mut msg = AmqpMessage::with_data(Bytes::from_static(br#"{"id":42}"#));
            msg.properties = Some(MessageProperties {
                subject: Some("OrderCreated".to_owned()),
                ..MessageProperties::default()
            });
            let outcome = link.send(&msg).await?;
            assert_eq!(outcome, DeliveryState::Accepted);

            link.detach(true, None).await?;
            session.end(None).await?;
            conn.close(None).await?;
            Ok(())
        };

        run_broker_echo_roundtrip(listener, client_fut).await;
    }

    #[cfg(feature = "self-signed")]
    #[tokio::test]
    async fn tls_end_to_end_message_transfer() {
        let identity = generate_self_signed_tls(["localhost".to_owned()]).unwrap();
        let connector = identity.client_connector().unwrap();
        let listener = AmqpListener::bind_tls("127.0.0.1:0", identity.acceptor)
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();

        let client_fut = async move {
            let mut cli_cfg = EngineConfig::client("ferrite-tokio-client");
            cli_cfg.client_sasl = SaslClientConfig::MssbCbs;
            let conn = AmqpClient::connect_tls(addr, "localhost", &connector, cli_cfg).await?;
            let session = conn.begin_session().await?;
            let link = session
                .attach_link(LinkConfig::sender("orders-tls-sender", "orders"))
                .await?;

            let mut msg = AmqpMessage::with_data(Bytes::from_static(b"tls-payload"));
            msg.properties = Some(MessageProperties {
                subject: Some("OrderCreated".to_owned()),
                ..MessageProperties::default()
            });
            let outcome = link.send(&msg).await?;
            assert_eq!(outcome, DeliveryState::Accepted);

            link.detach(true, None).await?;
            session.end(None).await?;
            conn.close(None).await?;
            Ok(())
        };

        run_broker_echo_roundtrip(listener, client_fut).await;
    }
}
