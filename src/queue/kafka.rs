use super::*;
use rdkafka::{
    consumer::{CommitMode, Consumer, StreamConsumer},
    producer::{FutureProducer, FutureRecord},
    ClientConfig, Message, Offset, TopicPartitionList,
};
use std::{sync::Arc, time::Duration};

const TIMEOUT: Duration = Duration::from_secs(10);

/// One dedicated ordered partition and stable consumer group for this stream.
/// The caller may supply TLS and authentication options in ClientConfig.
pub struct KafkaQueue {
    producer: FutureProducer,
    consumer: Arc<StreamConsumer>,
    topic: String,
    partition: i32,
    stream: String,
    cursor: tokio::sync::Mutex<Cursor>,
}
struct Cursor {
    offset: i64,
    pending: Option<Delivery>,
}

impl KafkaQueue {
    pub async fn connect(
        config: ClientConfig,
        topic: &str,
        partition: i32,
        group: &str,
        stream: &str,
    ) -> StoreResult<Self> {
        let mut producer_config = config.clone();
        producer_config
            .set("enable.idempotence", "true")
            .set("acks", "all")
            .set("message.timeout.ms", "10000");
        let producer = producer_config.create()?;
        let mut consumer_config = config;
        consumer_config
            .set("group.id", group)
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("auto.offset.reset", "error")
            .set("enable.partition.eof", "false");
        let consumer = Arc::new(consumer_config.create::<StreamConsumer>()?);
        let topic = topic.to_owned();
        let read = consumer.clone();
        let name = topic.clone();
        let offset = tokio::task::spawn_blocking(move || -> StoreResult<i64> {
            let mut list = TopicPartitionList::new();
            list.add_partition(&name, partition);
            let (low, high) = read.fetch_watermarks(&name, partition, TIMEOUT)?;
            let committed = read.committed_offsets(list, TIMEOUT)?;
            let entry = committed
                .find_partition(&name, partition)
                .ok_or("Kafka partition missing")?;
            entry.error()?;
            let offset = match entry.offset() {
                Offset::Offset(n) if n >= low && n <= high => n,
                Offset::Invalid if low == 0 => 0,
                _ => return Err("Kafka queue offset outside retained history".into()),
            };
            let mut assignment = TopicPartitionList::new();
            assignment.add_partition_offset(&name, partition, Offset::Offset(offset))?;
            read.assign(&assignment)?;
            Ok(offset)
        })
        .await??;
        Ok(Self {
            producer,
            consumer,
            topic,
            partition,
            stream: stream.into(),
            cursor: tokio::sync::Mutex::new(Cursor {
                offset,
                pending: None,
            }),
        })
    }
}
#[async_trait]
impl WriteQueue for KafkaQueue {
    async fn enqueue(&self, record: Record) -> StoreResult<()> {
        let data = serde_json::to_vec(&record)?;
        let message = FutureRecord::to(&self.topic)
            .partition(self.partition)
            .key(&self.stream)
            .payload(&data);
        self.producer
            .send(message, TIMEOUT)
            .await
            .map_err(|(err, _)| err)?;
        Ok(())
    }
    async fn receive(&self) -> StoreResult<Option<Delivery>> {
        let mut cursor = self.cursor.lock().await;
        if let Some(pending) = &cursor.pending {
            return Ok(Some(pending.clone()));
        }
        let read = self.consumer.clone();
        let topic = self.topic.clone();
        let partition = self.partition;
        let (low, high) =
            tokio::task::spawn_blocking(move || read.fetch_watermarks(&topic, partition, TIMEOUT))
                .await??;
        if cursor.offset < low || cursor.offset > high {
            return Err("Kafka queue offset outside retained history".into());
        }
        if cursor.offset == high {
            return Ok(None);
        }
        let message = tokio::time::timeout(TIMEOUT, self.consumer.recv()).await??;
        if message.offset() != cursor.offset || message.key() != Some(self.stream.as_bytes()) {
            return Err("unexpected record in dedicated Kafka queue partition".into());
        }
        let delivery = Delivery {
            record: serde_json::from_slice(
                message.payload().ok_or("Kafka queue payload missing")?,
            )?,
            receipt: message.offset().to_string(),
        };
        cursor.pending = Some(delivery.clone());
        Ok(Some(delivery))
    }
    async fn acknowledge(&self, delivery: &Delivery) -> StoreResult<()> {
        let mut cursor = self.cursor.lock().await;
        if cursor.pending.as_ref() != Some(delivery) {
            return Err("Kafka queue acknowledgement mismatch".into());
        }
        let next = cursor
            .offset
            .checked_add(1)
            .ok_or("Kafka offset exhausted")?;
        let mut list = TopicPartitionList::new();
        list.add_partition_offset(&self.topic, self.partition, Offset::Offset(next))?;
        let consumer = self.consumer.clone();
        tokio::task::spawn_blocking(move || consumer.commit(&list, CommitMode::Sync)).await??;
        cursor.pending = None;
        cursor.offset = next;
        Ok(())
    }
}
