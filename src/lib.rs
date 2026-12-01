//! Stream-scoped persistence contracts. Payloads are serialized domain values.
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{error::Error, sync::Arc};

mod entity;
mod write_behind;
pub use entity::{CommandError, Entity, IDLE};
mod journal;
mod providers;
pub use journal::{Aggregate, Journal, Versioned};
pub use providers::providers;

pub mod projection;

mod mongo;
mod redis;
#[cfg(test)]
mod tests;

pub const PAGE: usize = 256;
pub type StoreResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

#[derive(Clone, Serialize, Deserialize)]
pub struct Record {
    pub revision: i64,
    pub payload: String,
}

#[async_trait]
pub trait EventStore: Send + Sync {
    async fn head(&self) -> StoreResult<i64>;
    /// False means another writer won. Success requires a durable append.
    async fn append(&self, expected: i64, payload: &str) -> StoreResult<bool>;
    /// One ordered page in the range (after, through].
    async fn read(&self, after: i64, through: i64) -> StoreResult<Vec<Record>>;
    /// Remove at most one page through a durable snapshot. Preserve the head.
    async fn prune(&self, through: i64) -> StoreResult<bool>;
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
