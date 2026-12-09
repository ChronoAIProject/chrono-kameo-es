use super::*;
use rdkafka::{
    consumer::{CommitMode, Consumer, StreamConsumer},
    error::RDKafkaErrorCode,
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
    uncommitted_history_end: Option<i64>,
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
        let (offset, uncommitted_history_end) = tokio::task::spawn_blocking(move || -> StoreResult<(i64, Option<i64>)> {
            let mut list = TopicPartitionList::new();
            list.add_partition(&name, partition);
            let (low, high) = read.fetch_watermarks(&name, partition, TIMEOUT)?;
            let position = committed_offset(&read, &list, &name, partition)?;
            let committed = match position {
                Offset::Offset(n) => Some(n),
                Offset::Invalid => None,
                other => return Err(format!("unexpected Kafka committed offset {other:?}").into()),
            };
            let offset = crate::recovery_policy::kafka_start(low, high, committed)
                .ok_or_else(|| format!("Kafka committed offset {committed:?} outside retained history [{low}, {high}]; restore the group's verified next offset before reopening"))?;
            let mut assignment = TopicPartitionList::new();
            assignment.add_partition_offset(&name, partition, Offset::Offset(offset))?;
            read.assign(&assignment)?;
            Ok((offset, committed.is_none().then_some(high)))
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
                uncommitted_history_end,
            }),
        })
    }
}
// A new group coordinator may still be loading the offsets partition. Only
// retry this read, and keep every attempt inside the initial lookup deadline.
fn committed_offset(
    consumer: &StreamConsumer,
    list: &TopicPartitionList,
    topic: &str,
    partition: i32,
) -> StoreResult<Offset> {
    let deadline = std::time::Instant::now() + TIMEOUT;
    let mut backoff = Duration::from_millis(100);
    loop {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        let result = consumer
            .committed_offsets(list.clone(), remaining)
            .and_then(|offsets| {
                let entry = offsets.find_partition(topic, partition).ok_or(
                    rdkafka::error::KafkaError::MetadataFetch(RDKafkaErrorCode::UnknownPartition),
                )?;
                entry.error()?;
                Ok(entry.offset())
            });
        match result {
            Err(err)
                if matches!(
                    err.rdkafka_error_code(),
                    Some(
                        RDKafkaErrorCode::NotCoordinator
                            | RDKafkaErrorCode::CoordinatorNotAvailable
                            | RDKafkaErrorCode::CoordinatorLoadInProgress
                    )
                ) && deadline.saturating_duration_since(std::time::Instant::now()) > backoff =>
            {
                std::thread::sleep(backoff);
                backoff = (backoff * 2).min(Duration::from_secs(1));
            }
            result => return Ok(result?),
        }
    }
}

#[async_trait]
impl WriteQueue for KafkaQueue {
    async fn advance_pruned_history(&self, delivery: &Delivery) -> StoreResult<bool> {
        let mut cursor = self.cursor.lock().await;
        if !storage_policy::pending_matches(cursor.pending.as_ref(), delivery) {
            return Ok(false);
        }
        let Some(next) = crate::recovery_policy::next_history_offset(
            cursor.offset,
            cursor.uncommitted_history_end,
        ) else {
            return Ok(false);
        };
        cursor.offset = next;
        cursor.pending = None;
        Ok(true)
    }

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
        let available = storage_policy::kafka_available(low, high, cursor.offset)
            .ok_or("Kafka queue offset outside retained history")?;
        if !available {
            return Ok(None);
        }
        let message = tokio::time::timeout(TIMEOUT, self.consumer.recv()).await??;
        if !storage_policy::expected_message(
            cursor.offset,
            self.stream.as_bytes(),
            message.offset(),
            message.key(),
        ) {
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
        if !storage_policy::pending_matches(cursor.pending.as_ref(), delivery) {
            return Err("Kafka queue acknowledgement mismatch".into());
        }
        let next = crate::recovery_policy::command_policy::next_revision(cursor.offset)
            .ok_or("Kafka offset exhausted")?;
        let mut list = TopicPartitionList::new();
        list.add_partition_offset(&self.topic, self.partition, Offset::Offset(next))?;
        let consumer = self.consumer.clone();
        tokio::task::spawn_blocking(move || consumer.commit(&list, CommitMode::Sync)).await??;
        cursor.uncommitted_history_end = None;
        cursor.pending = None;
        cursor.offset = next;
        Ok(())
    }
}
