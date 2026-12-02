//! Minimal AMQP 1.0 broker example handling `$cbs` and queue links over local TCP.

use std::error::Error;

use bytes::Bytes;
use ferrite_amqp::{
    AmqpClient, AmqpListener, AmqpMessage, DeliveryState, EngineConfig, LinkConfig,
    MessageProperties, SaslClientConfig, SaslServerPolicy, sasl_mechanism,
};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let listener = AmqpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    println!("ferrite-amqp broker listening on {addr}");

    let server = tokio::spawn(async move {
        let mut cfg = EngineConfig::server("simple-broker");
        cfg.server_sasl = SaslServerPolicy::Required {
            mechanisms: vec![
                sasl_mechanism::ANONYMOUS.to_owned(),
                sasl_mechanism::PLAIN.to_owned(),
                sasl_mechanism::MSSBCBS.to_owned(),
            ],
            plain_credentials: None,
        };

        let mut conn = listener.accept(cfg).await?;
        let mut session = conn
            .accept_session()
            .await?
            .ok_or("client closed before opening a session")?;

        while let Some(incoming) = session.accept_link().await? {
            let target_addr = incoming
                .target()
                .and_then(|t| t.address.as_deref())
                .unwrap_or("<anonymous>")
                .to_owned();
            println!(
                "accepted link '{}' for node '{target_addr}'",
                incoming.name()
            );

            let mut link = incoming.accept(None, None).await?;
            link.grant_credit(10).await?;

            while let Some(delivery) = link.recv().await? {
                let subject = delivery
                    .message()
                    .properties
                    .as_ref()
                    .and_then(|p| p.subject.as_deref())
                    .unwrap_or("<none>");
                println!(
                    "received delivery #{} on '{target_addr}' (subject={subject})",
                    delivery.delivery_id()
                );
                delivery.accept().await?;
            }
        }

        conn.close(None).await?;
        Ok::<_, Box<dyn Error + Send + Sync>>(())
    });

    let mut cli_cfg = EngineConfig::client("simple-client");
    cli_cfg.client_sasl = SaslClientConfig::Anonymous;
    let client = AmqpClient::connect(addr, cli_cfg).await?;
    let session = client.begin_session().await?;

    let link = session
        .attach_link(LinkConfig::sender("orders-tx", "orders"))
        .await?;

    let mut msg = AmqpMessage::with_data(Bytes::from_static(br#"{"orderId":101}"#));
    msg.properties = Some(MessageProperties {
        subject: Some("OrderCreated".to_owned()),
        ..MessageProperties::default()
    });

    let outcome = link.send(&msg).await?;
    assert_eq!(outcome, DeliveryState::Accepted);
    println!("client received disposition: {outcome:?}");

    link.detach(true, None).await?;
    session.end(None).await?;
    client.close(None).await?;

    server.await??;
    Ok(())
}
