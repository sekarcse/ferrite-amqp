//! Small in-memory AMQP queue demo with a local producer and consumer.

use std::{collections::VecDeque, error::Error, io};

use bytes::Bytes;
use ferrite_amqp::{
    AmqpClient, AmqpListener, AmqpMessage, DeliveryState, EngineConfig, LinkConfig,
    MessageProperties, Role, SaslClientConfig, SaslServerPolicy, sasl_mechanism,
};

const QUEUE_ADDRESS: &str = "orders";
const MESSAGE_COUNT: u32 = 3;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let listener = AmqpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    println!("in-memory AMQP queue broker listening on {addr}");

    let server = tokio::spawn(async move {
        let mut config = EngineConfig::server("queue-broker");
        config.server_sasl = SaslServerPolicy::Required {
            mechanisms: vec![sasl_mechanism::ANONYMOUS.to_owned()],
            plain_credentials: None,
        };

        let mut connection = listener.accept(config).await?;
        let mut session = connection
            .accept_session()
            .await?
            .ok_or("client closed before opening a session")?;
        let mut queue = VecDeque::new();

        while let Some(incoming) = session.accept_link().await? {
            let remote_role = incoming.remote_role();
            let address = match remote_role {
                Role::Sender => incoming
                    .target()
                    .and_then(|target| target.address.as_deref()),
                Role::Receiver => incoming
                    .source()
                    .and_then(|source| source.address.as_deref()),
            }
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "link must specify a queue address",
                )
            })?;

            if address != QUEUE_ADDRESS {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("unknown queue address '{address}'"),
                )
                .into());
            }

            let mut link = incoming.accept(None, None).await?;
            match remote_role {
                Role::Sender => {
                    link.grant_credit(MESSAGE_COUNT).await?;
                    while let Some(delivery) = link.recv().await? {
                        queue.push_back(delivery.message().clone());
                        delivery.accept().await?;
                    }
                    println!("queued {} message(s)", queue.len());
                }
                Role::Receiver => {
                    while let Some(message) = queue.pop_front() {
                        let outcome = link.send(&message).await?;
                        if outcome != DeliveryState::Accepted {
                            return Err(io::Error::other(format!(
                                "consumer did not accept a message: {outcome:?}"
                            ))
                            .into());
                        }
                    }
                }
            }
        }

        connection.close(None).await?;
        Ok::<_, Box<dyn Error + Send + Sync>>(())
    });

    let mut client_config = EngineConfig::client("queue-demo-client");
    client_config.client_sasl = SaslClientConfig::Anonymous;
    let client = AmqpClient::connect(addr, client_config).await?;
    let session = client.begin_session().await?;

    let producer = session
        .attach_link(LinkConfig::sender("orders-producer", QUEUE_ADDRESS))
        .await?;
    for (order_id, subject) in [
        (101, "OrderCreated"),
        (102, "OrderUpdated"),
        (103, "OrderCancelled"),
    ] {
        let mut message =
            AmqpMessage::with_data(Bytes::from(format!(r#"{{"orderId":{order_id}}}"#)));
        message.properties = Some(MessageProperties {
            subject: Some(subject.to_owned()),
            ..MessageProperties::default()
        });
        let outcome = producer.send(&message).await?;
        assert_eq!(outcome, DeliveryState::Accepted);
        println!("producer sent order {order_id}: {subject}");
    }
    producer.detach(true, None).await?;

    let mut consumer = session
        .attach_link(LinkConfig::receiver("orders-consumer", QUEUE_ADDRESS))
        .await?;
    consumer.grant_credit(MESSAGE_COUNT).await?;
    for expected_subject in ["OrderCreated", "OrderUpdated", "OrderCancelled"] {
        let delivery = consumer
            .recv()
            .await?
            .ok_or("queue closed before all messages were received")?;
        let subject = delivery
            .message()
            .properties
            .as_ref()
            .and_then(|properties| properties.subject.as_deref())
            .ok_or("message had no subject")?;
        assert_eq!(subject, expected_subject);
        println!("consumer received: {subject}");
        delivery.accept().await?;
    }

    consumer.detach(true, None).await?;
    session.end(None).await?;
    client.close(None).await?;
    server.await??;
    Ok(())
}
