//! A FIFO for a single owned event stream. Queue selection is independent of event storage.
use crate::{recovery_policy::storage_policy, Record, StoreResult};
use async_trait::async_trait;
use std::{
    collections::{HashMap, VecDeque},
    num::NonZeroUsize,
    sync::{Arc, Mutex},
};

mod redis;
pub use redis::RedisQueue;
#[cfg(feature = "kafka")]
mod kafka;
#[cfg(feature = "kafka")]
pub use kafka::KafkaQueue;

/// Select the writer's FIFO independently from its journal. Use one stable name per stream.
pub async fn provider(
    stream: &str,
    capacity: NonZeroUsize,
    settings: &HashMap<String, String>,
) -> StoreResult<Arc<dyn WriteQueue>> {
    let required = |key: &str| settings.get(key).ok_or_else(|| format!("missing {key}"));
    match settings
        .get("WRITE_QUEUE_PROVIDER")
        .map(String::as_str)
        .unwrap_or("memory")
    {
        "memory" => Ok(Arc::new(MemoryQueue::for_writer(capacity))),
        "redis" => Ok(Arc::new(
            RedisQueue::connect(
                required("WRITE_QUEUE_REDIS_URL")?,
                stream,
                settings
                    .get("WRITE_QUEUE_REDIS_AOF_REPLICAS")
                    .map_or(Ok(0), |s| s.parse())?,
            )
            .await?,
        )),
        #[cfg(feature = "kafka")]
        "kafka" => {
            let mut config = rdkafka::ClientConfig::new();
            config.set("bootstrap.servers", required("WRITE_QUEUE_KAFKA_BROKERS")?);
            Ok(Arc::new(
                KafkaQueue::connect(
                    config,
                    required("WRITE_QUEUE_KAFKA_TOPIC")?,
                    required("WRITE_QUEUE_KAFKA_PARTITION")?.parse()?,
                    required("WRITE_QUEUE_KAFKA_GROUP")?,
                    stream,
                )
                .await?,
            ))
        }
        #[cfg(not(feature = "kafka"))]
        "kafka" => Err("enable the kafka Cargo feature to use the Kafka queue".into()),
        _ => Err("WRITE_QUEUE_PROVIDER must be memory, redis or kafka".into()),
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub struct Delivery {
    pub record: Record,
    pub receipt: String,
}

#[async_trait]
/// A FIFO with one consumer. Durable implementations must preserve the
/// admitted records and their order across the broker failures they support.
pub trait WriteQueue: Send + Sync {
    /// Success confirms admission. A transport error can have an unknown outcome.
    async fn enqueue(&self, record: Record) -> StoreResult<()>;
    /// Read the oldest visible pending item, or None if caught up. Keep it until ack.
    /// A visibility-only read is enough after this consumer has confirmed the
    /// preceding acknowledgement.
    async fn receive(&self) -> StoreResult<Option<Delivery>>;
    /// Read the first item on recovery. Success, including None, requires that
    /// all earlier consumption skipped by this observation is already durable.
    /// The default uses receive. Override it if receive can skip acknowledgements
    /// that could be rolled back on a supported restart or failover.
    async fn receive_for_recovery(&self) -> StoreResult<Option<Delivery>> {
        self.receive().await
    }
    /// During cursor reconstruction only, advance locally over a pruned
    /// snapshot-covered predecessor. Leave the broker cursor untouched until
    /// a later delivery can be confirmed. Other queues require an exact match.
    async fn advance_pruned_history(&self, _delivery: &Delivery) -> StoreResult<bool> {
        Ok(false)
    }
    /// Confirm consumption of the oldest delivery. Success settles this receipt
    /// and its predecessors according to the queue's durability policy. After
    /// an error or cancellation, recover before advancing to another delivery.
    async fn acknowledge(&self, delivery: &Delivery) -> StoreResult<()>;
}

/// Bounded FIFO for a single owner. Capacity includes the oldest unacknowledged item.
pub struct MemoryQueue {
    capacity: NonZeroUsize,
    records: Mutex<VecDeque<Record>>,
}
impl MemoryQueue {
    pub fn new(capacity: NonZeroUsize) -> Self {
        Self {
            capacity,
            records: Mutex::default(),
        }
    }
    pub(crate) fn for_writer(waiting: NonZeroUsize) -> Self {
        Self::new(waiting.saturating_add(1))
    }
}

#[async_trait]
impl WriteQueue for MemoryQueue {
    async fn enqueue(&self, record: Record) -> StoreResult<()> {
        let mut records = self.records.lock().unwrap();
        if !storage_policy::enqueue(&mut records, self.capacity.get(), record) {
            return Err("memory queue full".into());
        }
        Ok(())
    }
    async fn receive(&self) -> StoreResult<Option<Delivery>> {
        Ok(self
            .records
            .lock()
            .unwrap()
            .front()
            .cloned()
            .map(|record| Delivery {
                receipt: record.revision.to_string(),
                record,
            }))
    }
    async fn acknowledge(&self, delivery: &Delivery) -> StoreResult<()> {
        let mut fifo = self.records.lock().unwrap();
        let record_matches = fifo.front() == Some(&delivery.record);
        let receipt_matches = delivery.receipt == delivery.record.revision.to_string();
        if !storage_policy::acknowledge_front(&mut fifo, record_matches, receipt_matches) {
            return Err("memory queue acknowledgement mismatch".into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
