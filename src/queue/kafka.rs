use super::*;
use crate::recovery_policy::{self, Cursor};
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
    cursor: tokio::sync::Mutex<Cursor<Delivery>>,
}

impl KafkaQueue {
    // verus-boundary e9547fc52181361fb2bece9897356ecb24ef03cc9e1924fc5012e5562cd43635 Obtains rdkafka watermarks and assigns the offset chosen by kafka_start.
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
        let cursor = tokio::task::spawn_blocking(move || -> StoreResult<Cursor<Delivery>> {
            let mut list = TopicPartitionList::new();
            list.add_partition(&name, partition);
            let (low, high) = read.fetch_watermarks(&name, partition, TIMEOUT)?;
            let position = committed_offset(&read, &list, &name, partition)?;
            let committed = match position {
                Offset::Offset(n) => Some(n),
                Offset::Invalid => None,
                other => return Err(format!("unexpected Kafka committed offset {other:?}").into()),
            };
            let cursor = recovery_policy::kafka_start(low, high, committed)
                .ok_or_else(|| format!("Kafka committed offset {committed:?} outside retained history [{low}, {high}]; restore the group's verified next offset before reopening"))?;
            let mut assignment = TopicPartitionList::new();
            assignment.add_partition_offset(&name, partition, Offset::Offset(cursor.offset))?;
            read.assign(&assignment)?;
            Ok(cursor)
        })
        .await??;
        Ok(Self {
            producer,
            consumer,
            topic,
            partition,
            stream: stream.into(),
            cursor: tokio::sync::Mutex::new(cursor),
        })
    }
}
// A new group coordinator may still be loading the offsets partition. Only
// retry this read, and keep every attempt inside the initial lookup deadline.
// verus-boundary d1e021f57c822e596d13dcf966b1672df8479d8d130d51a09d2ffc73b338220c Reads rdkafka group state and sleeps according to kafka_retry and the monotonic clock.
fn committed_offset(
    consumer: &StreamConsumer,
    list: &TopicPartitionList,
    topic: &str,
    partition: i32,
) -> StoreResult<Offset> {
    let deadline = std::time::Instant::now() + TIMEOUT;
    let mut backoff_ms = 100;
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
        let err = match result {
            Ok(offset) => return Ok(offset),
            Err(err) => err,
        };
        let transient = matches!(
            err.rdkafka_error_code(),
            Some(
                RDKafkaErrorCode::NotCoordinator
                    | RDKafkaErrorCode::CoordinatorNotAvailable
                    | RDKafkaErrorCode::CoordinatorLoadInProgress
            )
        );
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        let Some(next) = recovery_policy::kafka_retry(transient, remaining.as_nanos(), backoff_ms)
        else {
            return Err(err.into());
        };
        std::thread::sleep(Duration::from_millis(backoff_ms));
        backoff_ms = next;
    }
}

#[async_trait]
impl WriteQueue for KafkaQueue {
    // verus-boundary 10eb9b752920d92116242d3a186a1e5e75a7bc3392485a4ccdfbbe6f26174dcd Locks the consumer cursor for the verified skip_pruned transition.
    async fn advance_pruned_history(&self, delivery: &Delivery) -> StoreResult<bool> {
        let mut cursor = self.cursor.lock().await;
        Ok(recovery_policy::skip_pruned(&mut cursor, delivery))
    }

    // verus-boundary 84b90d4a1664c26ed56998941f9b43f4a51baf446650d809fe61262939e4239b Encodes the record and awaits rdkafka producer acknowledgement.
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
    // verus-boundary 95d75bd3b3b7f9ba64452e2743fffa71ff6acbdf1ed62ebc5632712a90f5b172 Reads broker watermarks and messages under kafka_available and expected_message.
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
    // verus-boundary becfb8cd3a501761944cd12e4007903bf68b8282a2fed84a21c1113d90cbcbde Commits the matched receipt through rdkafka and passes the broker result to finish_commit.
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
        let commit =
            tokio::task::spawn_blocking(move || consumer.commit(&list, CommitMode::Sync)).await?;
        recovery_policy::finish_commit(&mut cursor, next, commit)?;
        Ok(())
    }
}
