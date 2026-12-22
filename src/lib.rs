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

pub mod crud;
#[cfg(test)]
mod crud_tests;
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

pub use recovery_policy::storage_policy::PAGE;
pub use recovery_policy::{StorageScenario, WriteMode};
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
    // verus-boundary 22e7095ba294f0a6445ee5b4c7967fa0d3e7df1cf88d540a3022019fa55c7b08 Default EventStore hook has no backend-specific payload restriction.
    fn validate_payload(&self, _payload: &str) -> StoreResult<()> {
        Ok(())
    }
    /// One ordered page of visible records in the range (after, through].
    async fn read(&self, after: i64, through: i64) -> StoreResult<Vec<Record>>;
    /// One ordered page whose events have reached the store's durability policy.
    /// The default assumes that confirming its last record confirms earlier writes.
    /// An empty page lets catch-up detect concurrent pruning.
    // verus-boundary 4449e91498185347ca6835a8ed403fe58b50dd7c95da8ff572e2555fb72d356f Calls the store's page reader and durability barrier for the last record.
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
    // verus-boundary 4836b3b3ca1368b6968ad221c7cd5ffb4a09e356ff74e23d5ed253c93bdb54a2 Reads the confirmation_start interval and passes the actual record to pending_matches.
    async fn confirmed(&self, record: &Record) -> StoreResult<bool> {
        let Some(after) = recovery_policy::confirmation_start(record.revision) else {
            return Ok(false);
        };
        let page = self.read(after, record.revision).await?;
        Ok(recovery_policy::storage_policy::pending_matches(
            page.first(),
            record,
        ))
    }
    /// Remove at most one page. The caller must bound removal by a durable
    /// snapshot and, for FIFO streams, by confirmed queue consumption.
    /// Preserve the logical head revision.
    async fn prune(&self, through: i64) -> StoreResult<bool>;

    /// Remove at most `limit` retained events covered by the caller's safe
    /// revision. A true result schedules another bounded pass.
    // verus-boundary 804a63969b2bcb7b847daa487c80d661de9f0f7c9449b546dca0f7284444ded2 Invokes dynamic store pruning with batch_end and prune_again.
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
        Ok(recovery_policy::storage_policy::prune_again(
            more, end, through,
        ))
    }
}

/// A missing provider binding is different from an established stream with
/// no saved snapshot. Only the latter can safely replay a nonempty log.
pub enum ProjectionSource {
    Unbound,
    Bound(Option<Record>),
}

#[async_trait]
pub trait StateStore: Send + Sync {
    /// Read a snapshot without claiming an unbound stream. Reject an existing
    /// binding to a different provider, even if no snapshot has been saved.
    async fn load(&self) -> StoreResult<Option<Record>>;

    /// Stores with one fixed provider are always bound. Wrappers around
    /// stores that select a provider must forward this and `load_for_write`.
    // verus-boundary ce1a8d27378d8bbfef0e0ff99e3725dbb3d9308d796d3f54df1594620feb544e The default store has a fixed provider and delegates snapshot retrieval to load.
    async fn load_for_projection(&self) -> StoreResult<ProjectionSource> {
        self.load().await.map(ProjectionSource::Bound)
    }

    /// Claim the configured event store before restoring a writer or checkpointer.
    /// Stores without a separate provider binding only need to implement `load`.
    // verus-boundary 10314f147781e7f9f23f08c29c41d5af473708f08988653bf00f1cebb43ee0c6 Forward to the snapshot reader for stores without a provider binding.
    async fn load_for_write(&self) -> StoreResult<Option<Record>> {
        self.load().await
    }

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
#[cfg(test)]
mod retention_tests;
