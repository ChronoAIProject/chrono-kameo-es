//! A FIFO for a single owned event stream. Queue selection is independent of event storage.
use crate::{Record, StoreResult};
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
pub trait WriteQueue: Send + Sync {
    /// Success confirms admission. A transport error can have an unknown outcome.
    async fn enqueue(&self, record: Record) -> StoreResult<()>;
    /// Read the oldest pending item, or None if caught up. Keep it until ack.
    async fn receive(&self) -> StoreResult<Option<Delivery>>;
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
        if records.len() == self.capacity.get() {
            return Err("memory queue full".into());
        }
        records.push_back(record);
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
        if fifo.front() != Some(&delivery.record)
            || delivery.receipt != delivery.record.revision.to_string()
        {
            return Err("memory queue acknowledgement mismatch".into());
        }
        fifo.pop_front();
        Ok(())
    }
}

#[cfg(test)]
mod tests;
