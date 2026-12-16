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
// verus-boundary ac57d887a5bf78d6e29cf7d5f9cf126f771a58c3bc2c259cd80db99011c1835c Reads queue settings and connects the backend selected by queue_provider.
pub async fn provider(
    stream: &str,
    capacity: NonZeroUsize,
    settings: &HashMap<String, String>,
) -> StoreResult<Arc<dyn WriteQueue>> {
    let required = |key: &str| settings.get(key).ok_or_else(|| format!("missing {key}"));
    use crate::recovery_policy::{queue_provider, QueueProvider};
    match queue_provider(settings.get("WRITE_QUEUE_PROVIDER").map(String::as_str)) {
        Some(QueueProvider::Memory) => Ok(Arc::new(MemoryQueue::for_writer(capacity))),
        Some(QueueProvider::Redis) => Ok(Arc::new(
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
        Some(QueueProvider::Kafka) => {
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
        Some(QueueProvider::Kafka) => {
            Err("enable the kafka Cargo feature to use the Kafka queue".into())
        }
        None => Err("WRITE_QUEUE_PROVIDER must be memory, redis or kafka".into()),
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
    // verus-boundary 7c2516b83108064ddc34a70a1e13aa3ba029a6f894b62386fa1cbacbcc165384 Default recovery delegates to the implementer's asynchronous receive barrier.
    async fn receive_for_recovery(&self) -> StoreResult<Option<Delivery>> {
        self.receive().await
    }
    /// During cursor reconstruction only, advance locally over a pruned
    /// snapshot-covered predecessor. Leave the broker cursor untouched until
    /// a later delivery can be confirmed. Other queues require an exact match.
    // verus-boundary 37d2af5b93919caa26f031b553d09b103b1eb6bd4f1a2791e4d1463217b745e8 The default queue protocol offers no broker cursor reconstruction capability.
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
    // verus-boundary 52feb47451ab06fa449a4428b0bd95904c10d64bbf1883c3871249891b071f9d Allocates the mutex protecting the bounded FIFO.
    pub fn new(capacity: NonZeroUsize) -> Self {
        Self {
            capacity,
            records: Mutex::default(),
        }
    }
    // verus-boundary 4612e62ba12a5aaa8d680640273e238b5bf929f469011063fe8bde6891336013 Converts writer_capacity to the nonzero capacity used by the mutex-backed FIFO.
    pub(crate) fn for_writer(waiting: NonZeroUsize) -> Self {
        let capacity = storage_policy::writer_capacity(waiting.get());
        Self::new(NonZeroUsize::new(capacity).expect("writer reserves one in-flight slot"))
    }
}

#[async_trait]
impl WriteQueue for MemoryQueue {
    // verus-boundary f21b889e2fec38cb0676af203e95ae4fcad9c474527462f49c19d772871da727 Acquires the FIFO lock and translates enqueue rejection to a boxed error.
    async fn enqueue(&self, record: Record) -> StoreResult<()> {
        let mut records = self.records.lock().unwrap();
        if !storage_policy::enqueue(&mut records, self.capacity.get(), record) {
            return Err("memory queue full".into());
        }
        Ok(())
    }
    // verus-boundary c2ccdaf90f24ce2938b35781f7ebffeaada717b11dea30ba1f2c6315559d19a2 Clones the locked queue head and encodes its decimal receipt.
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
    // verus-boundary c0062afb1febb753414be8243cd8472a3492691cefdacf2c3d8435354b470dee Locks the FIFO and checks the decimal receipt before acknowledge_front compares the record.
    async fn acknowledge(&self, delivery: &Delivery) -> StoreResult<()> {
        let mut fifo = self.records.lock().unwrap();
        let receipt_matches = delivery.receipt == delivery.record.revision.to_string();
        if !storage_policy::acknowledge_front(&mut fifo, &delivery.record, receipt_matches) {
            return Err("memory queue acknowledgement mismatch".into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
