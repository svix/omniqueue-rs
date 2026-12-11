use std::time::{Duration, Instant};

use futures_util::{FutureExt, StreamExt};
use lapin::{options::ConfirmSelectOptions, types::AMQPValue, Confirmation};
pub use lapin::{
    options::{
        BasicAckOptions, BasicConsumeOptions, BasicNackOptions, BasicPublishOptions,
        BasicQosOptions,
    },
    types::FieldTable,
    Acker as LapinAcker, BasicProperties, Channel, Connection, ConnectionProperties, Consumer,
};
use serde::Serialize;

use crate::{
    queue::{Acker, Delivery},
    QueueError, Result,
};

#[derive(Clone)]
pub struct RabbitMqConfig {
    pub uri: String,
    pub connection_properties: ConnectionProperties,

    pub publish_exchange: String,
    pub publish_routing_key: String,
    pub publish_options: BasicPublishOptions,
    pub publish_properties: BasicProperties,

    pub consume_queue: String,
    pub consumer_tag: String,
    pub consume_options: BasicConsumeOptions,
    pub consume_arguments: FieldTable,

    pub consume_prefetch_count: Option<u16>,
    pub requeue_on_nack: bool,
}

pub struct RabbitMqBackend;

impl RabbitMqBackend {
    /// Creates a new RabbitMQ queue builder with the given configuration.
    pub fn builder(config: RabbitMqConfig) -> RabbitMqBackendBuilder {
        RabbitMqBackendBuilder::new(config)
    }
}

pub struct RabbitMqBackendBuilder {
    config: RabbitMqConfig,
}

impl RabbitMqBackendBuilder {
    fn new(config: RabbitMqConfig) -> Self {
        Self { config }
    }

    pub async fn build_pair(self) -> Result<(RabbitMqProducer, RabbitMqConsumer)> {
        let conn = Connection::connect(&self.config.uri, self.config.connection_properties.clone())
            .await
            .map_err(QueueError::generic)?;

        Ok((
            producer(&conn, self.config.clone()).await?,
            consumer(&conn, self.config).await?,
        ))
    }

    pub async fn build_producer(self) -> Result<RabbitMqProducer> {
        let conn = Connection::connect(&self.config.uri, self.config.connection_properties.clone())
            .await
            .map_err(QueueError::generic)?;

        producer(&conn, self.config).await
    }

    pub async fn build_consumer(self) -> Result<RabbitMqConsumer> {
        let conn = Connection::connect(&self.config.uri, self.config.connection_properties.clone())
            .await
            .map_err(QueueError::generic)?;

        consumer(&conn, self.config).await
    }
}

async fn consumer(conn: &Connection, cfg: RabbitMqConfig) -> Result<RabbitMqConsumer> {
    let channel_rx = conn.create_channel().await.map_err(QueueError::generic)?;

    if let Some(n) = cfg.consume_prefetch_count {
        channel_rx
            .basic_qos(n, BasicQosOptions::default())
            .await
            .map_err(QueueError::generic)?;
    }

    Ok(RabbitMqConsumer {
        consumer: channel_rx
            .basic_consume(
                cfg.consume_queue.as_str().into(),
                cfg.consumer_tag.as_str().into(),
                cfg.consume_options,
                cfg.consume_arguments.clone(),
            )
            .await
            .map_err(QueueError::generic)?,
        requeue_on_nack: cfg.requeue_on_nack,
    })
}

async fn producer(conn: &Connection, cfg: RabbitMqConfig) -> Result<RabbitMqProducer> {
    let channel_tx = conn.create_channel().await.map_err(QueueError::generic)?;
    // Without this, `basic_publish` resolves to `Confirmation::NotRequested`
    // as soon as the frame is written and never waits for the broker.
    channel_tx
        .confirm_select(ConfirmSelectOptions::default())
        .await
        .map_err(QueueError::generic)?;
    Ok(RabbitMqProducer {
        channel: channel_tx,
        exchange: cfg.publish_exchange.clone(),
        routing_key: cfg.publish_routing_key.clone(),
        options: cfg.publish_options,
        properties: cfg.publish_properties.clone(),
    })
}

pub struct RabbitMqProducer {
    channel: Channel,
    exchange: String,
    routing_key: String,
    options: BasicPublishOptions,
    properties: BasicProperties,
}

impl RabbitMqProducer {
    async fn send_raw_with_headers(
        &self,
        payload: &[u8],
        headers: Option<FieldTable>,
    ) -> Result<()> {
        let mut properties = self.properties.clone();
        #[cfg(feature = "rabbitmq-with-message-ids")]
        {
            use svix_ksuid::{KsuidLike as _, KsuidMs};

            let id = KsuidMs::now(None);
            properties = properties.with_message_id(id.to_string().into());
        }
        if let Some(headers) = headers {
            properties = properties.with_headers(headers);
        }

        let confirm = self
            .channel
            .basic_publish(
                self.exchange.as_str().into(),
                self.routing_key.as_str().into(),
                self.options,
                payload,
                properties,
            )
            .await
            .map_err(QueueError::generic)?;

        // `basic_publish` only waits until the frame is written. The returned
        // future is the broker's ack or nack.
        match confirm.await.map_err(QueueError::generic)? {
            Confirmation::Ack(None) => Ok(()),
            // Mandatory (or immediate) publishes that the broker cannot route
            // come back as a basic.return attached to the confirm.
            Confirmation::Ack(Some(_)) => Err(QueueError::Generic(
                "RabbitMQ returned the published message as unroutable".into(),
            )),
            Confirmation::Nack(_) => Err(QueueError::Generic(
                "RabbitMQ nacked the published message".into(),
            )),
            Confirmation::NotRequested => Err(QueueError::Generic(
                "RabbitMQ publisher confirm was not requested".into(),
            )),
        }
    }

    #[tracing::instrument(
        name = "send",
        skip_all,
        fields(payload_size = payload.len())
    )]
    pub async fn send_raw(&self, payload: &[u8]) -> Result<()> {
        self.send_raw_with_headers(payload, None).await
    }

    pub async fn send_serde_json<P: Serialize + Sync>(&self, payload: &P) -> Result<()> {
        let payload = serde_json::to_vec(payload)?;
        self.send_raw(&payload).await
    }

    #[tracing::instrument(
        name = "send",
        skip_all,
        fields(payload_size = payload.len(), delay)
    )]
    pub async fn send_raw_scheduled(&self, payload: &[u8], delay: Duration) -> Result<()> {
        let mut headers = FieldTable::default();

        let delay_ms: u32 = delay
            .as_millis()
            .try_into()
            .map_err(|_| QueueError::Generic("delay is too large".into()))?;
        headers.insert("x-delay".into(), AMQPValue::LongUInt(delay_ms));

        self.send_raw_with_headers(payload, Some(headers)).await
    }

    pub async fn send_serde_json_scheduled<P: Serialize + Sync>(
        &self,
        payload: &P,
        delay: Duration,
    ) -> Result<()> {
        let payload = serde_json::to_vec(payload)?;
        self.send_raw_scheduled(&payload, delay).await
    }

    pub async fn redrive_dlq(&self) -> Result<()> {
        Err(QueueError::Unsupported(
            "redrive_dlq is not supported by RabbitMqBackend",
        ))
    }
}

impl crate::QueueProducer for RabbitMqProducer {
    type Payload = Vec<u8>;
    omni_delegate!(send_raw, send_serde_json, redrive_dlq);
}
impl crate::ScheduledQueueProducer for RabbitMqProducer {
    omni_delegate!(send_raw_scheduled, send_serde_json_scheduled);
}

pub struct RabbitMqConsumer {
    consumer: Consumer,
    requeue_on_nack: bool,
}

impl RabbitMqConsumer {
    fn wrap_delivery(&self, delivery: lapin::message::Delivery) -> Delivery {
        Delivery::new(
            delivery.data,
            RabbitMqAcker {
                acker: Some(delivery.acker),
                requeue_on_nack: self.requeue_on_nack,
            },
        )
    }

    pub async fn receive(&mut self) -> Result<Delivery> {
        let mut stream =
            self.consumer
                .clone()
                .map(|l: Result<lapin::message::Delivery, lapin::Error>| {
                    let l = l.map_err(QueueError::generic)?;
                    Ok(self.wrap_delivery(l))
                });

        stream.next().await.ok_or(QueueError::NoData)?
    }

    pub async fn receive_all(
        &mut self,
        max_messages: usize,
        deadline: Duration,
    ) -> Result<Vec<Delivery>> {
        let mut stream = self.consumer.clone().map(
            |l: Result<lapin::message::Delivery, lapin::Error>| -> Result<Delivery> {
                let l = l.map_err(QueueError::generic)?;
                Ok(self.wrap_delivery(l))
            },
        );
        let start = Instant::now();
        let mut out = Vec::with_capacity(max_messages);
        match tokio::time::timeout(deadline, stream.next()).await {
            Ok(Some(x)) => out.push(x?),
            // Timeouts and stream termination
            Err(_) | Ok(None) => return Ok(out),
        }

        if max_messages > 1 {
            // `now_or_never` will break the loop if no ready items are already
            // buffered in the stream. This should allow us to opportunistically
            // fill up the buffer in the remaining time.
            while let Some(Some(x)) = stream.next().now_or_never() {
                out.push(x?);
                if out.len() >= max_messages || start.elapsed() >= deadline {
                    break;
                }
            }
        }
        Ok(out)
    }
}

impl crate::QueueConsumer for RabbitMqConsumer {
    type Payload = Vec<u8>;
    omni_delegate!(receive, receive_all);
}

struct RabbitMqAcker {
    acker: Option<LapinAcker>,
    requeue_on_nack: bool,
}

impl Acker for RabbitMqAcker {
    async fn ack(&mut self) -> Result<()> {
        self.acker
            .take()
            .ok_or(QueueError::CannotAckOrNackTwice)?
            .ack(BasicAckOptions { multiple: false })
            .await
            .map(|_| ())
            .map_err(QueueError::generic)
    }

    async fn nack(&mut self) -> Result<()> {
        self.acker
            .take()
            .ok_or(QueueError::CannotAckOrNackTwice)?
            .nack(BasicNackOptions {
                requeue: self.requeue_on_nack,
                multiple: false,
            })
            .await
            .map(|_| ())
            .map_err(QueueError::generic)
    }

    async fn set_ack_deadline(&mut self, _duration: Duration) -> Result<()> {
        Err(QueueError::Unsupported(
            "set_ack_deadline is not supported by RabbitMQ",
        ))
    }
}
