//! Stream-scoped persistence contracts. Payloads are serialized domain values.
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{error::Error, sync::Arc};

mod entity;
mod write_behind;
pub use entity::{CheckpointPolicy, CommandError, Entity, IDLE};
mod journal;
mod providers;
pub use journal::{Aggregate, Journal, ReplayError, Versioned};
pub use providers::providers;

pub mod messaging;
pub mod projection;
pub mod queue;

mod mongo;
mod recovery_policy;
mod redis;
pub use mongo::{mongo_event_max_payload_bytes, MongoEventTooLarge};
pub use redis::RedisStreamFull;
#[cfg(test)]
mod tests;

pub const PAGE: usize = 256;
pub type StoreResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

#[derive(Debug, PartialEq, Eq, Clone, Serialize, Deserialize)]
pub struct Record {
    pub revision: i64,
    pub payload: String,
}

#[async_trait]
pub trait EventStore: Send + Sync {
    /// The visible head. Its events may still need confirmation before replay.
    async fn head(&self) -> StoreResult<i64>;
    /// False means another writer won. Success requires a durable append.
    /// MongoDB checks [mongo_event_max_payload_bytes] before writing and
    /// returns [MongoEventTooLarge] for payloads above the limit.
    async fn append(&self, expected: i64, payload: &str) -> StoreResult<bool>;
    /// Validate a serialized event before a write-behind queue admits it.
    /// Implementations use this hook for limits that are cheaper and safer to
    /// check before the caller observes queue admission.
    fn validate_payload(&self, _payload: &str) -> StoreResult<()> {
        Ok(())
    }
    /// One ordered page of visible records in the range (after, through].
    async fn read(&self, after: i64, through: i64) -> StoreResult<Vec<Record>>;
    /// One ordered page whose events have reached the store's durability policy.
    /// The default assumes that confirming its last record confirms earlier writes.
    /// An empty page lets catch-up detect concurrent pruning.
    async fn read_for_replay(&self, after: i64, through: i64) -> StoreResult<Vec<Record>> {
        let page = self.read(after, through).await?;
        match page.last() {
            Some(last) if !self.confirmed(last).await? => Ok(Vec::new()),
            _ => Ok(page),
        }
    }
    /// Verify an earlier append on redelivery. Implementations with reads that
    /// can observe unconfirmed writes must add a durability barrier for
    /// this exact record.
    async fn confirmed(&self, record: &Record) -> StoreResult<bool> {
        if record.revision < 1 {
            return Ok(false);
        }
        Ok(self
            .read(record.revision - 1, record.revision)
            .await?
            .first()
            == Some(record))
    }
    /// Remove at most one page. The caller must bound removal by a durable
    /// snapshot and, for FIFO streams, by confirmed queue consumption.
    /// Preserve the logical head revision.
    async fn prune(&self, through: i64) -> StoreResult<bool>;

    /// Remove at most `limit` retained events covered by the caller's safe
    /// revision. A true result schedules another bounded pass.
    async fn prune_batch(&self, through: i64, limit: std::num::NonZeroUsize) -> StoreResult<bool> {
        if limit.get() >= PAGE {
            return self.prune(through).await;
        }
        let eligible = self.read(0, through).await?;
        let Some(first) = eligible.first() else {
            return Ok(false);
        };
        // Revisions are strictly increasing, even when another owner prunes
        // part of this prefix between the read and the delete.
        let end = recovery_policy::storage_policy::batch_end(first.revision, through, limit.get())
            .ok_or("event store returned a prune boundary outside the requested range")?;
        let more = self.prune(end).await?;
        Ok(more || end < through)
    }
}

#[async_trait]
pub trait StateStore: Send + Sync {
    async fn load(&self) -> StoreResult<Option<Record>>;
    /// Success confirms a durable snapshot at this revision or a newer one.
    async fn save(&self, snapshot: &Record) -> StoreResult<()>;
}

#[derive(Clone)]
pub struct Stores {
    pub events: Arc<dyn EventStore>,
    pub states: Arc<dyn StateStore>,
}

#[cfg(test)]
mod modes_tests;
