use super::*;
use serde::de::DeserializeOwned;

/// The domain supplies the same deterministic fold for live events and replay.
pub trait Aggregate: Default + Serialize + DeserializeOwned {
    type Event: Serialize + DeserializeOwned;
    fn apply(&mut self, event: Self::Event) -> StoreResult<()>;
}

#[derive(Default)]
pub struct Versioned<A> {
    pub revision: i64,
    pub state: A,
}

#[derive(Clone)]
pub struct Journal(pub Stores);

impl Journal {
    /// Open a MongoDB event stream and its snapshot with the existing database handle.
    pub fn mongo(db: &mongodb::Database, stream: &str) -> StoreResult<Self> {
        Ok(Self(providers(db, stream, &Default::default())?))
    }

    /// Rebuild one query document from the newest snapshot and subsequent events.
    /// This also works after pruning when the document can be derived from aggregate state.
    pub async fn project<A: Aggregate>(
        &self,
        target: &dyn projection::ProjectionStore,
        id: &str,
        select: impl FnOnce(&A) -> serde_json::Value,
    ) -> StoreResult<i64> {
        let (current, _) = self.restore::<A>().await?;
        if current.revision > 0 {
            target
                .put(id, current.revision, select(&current.state))
                .await?;
        }
        Ok(current.revision)
    }

    pub async fn commit<A: Aggregate>(
        &self,
        current: &mut Versioned<A>,
        event: A::Event,
    ) -> StoreResult<bool> {
        let next = current.revision.checked_add(1).ok_or("stream exhausted")?;
        let payload = serde_json::to_string(&event)?;
        if !self.0.events.append(current.revision, &payload).await? {
            return Ok(false);
        }
        current.state.apply(event)?;
        current.revision = next;
        Ok(true)
    }

    pub async fn restore<A: Aggregate>(&self) -> StoreResult<(Versioned<A>, i64)> {
        let mut current = match self.0.states.load().await? {
            Some(snapshot) => Versioned {
                revision: snapshot.revision,
                state: serde_json::from_str(&snapshot.payload)?,
            },
            None => Versioned::default(),
        };
        let previous = current.revision;
        if !self.catch_up(&mut current).await? {
            return Err("missing event after snapshot".into());
        }
        Ok((current, previous))
    }

    /// False asks an existing projection to reload a snapshot after pruning.
    pub async fn catch_up<A: Aggregate>(&self, current: &mut Versioned<A>) -> StoreResult<bool> {
        let end = self.0.events.head().await?;
        if end < current.revision {
            return Err("stream head behind snapshot".into());
        }
        while current.revision < end {
            let page = self.0.events.read_for_replay(current.revision, end).await?;
            if page.is_empty() {
                return Ok(false);
            }
            for record in page {
                if record.revision != current.revision + 1 || record.revision > end {
                    return Ok(false);
                }
                current
                    .state
                    .apply(serde_json::from_str(&record.payload)?)?;
                current.revision = record.revision;
            }
        }
        Ok(true)
    }

    /// Save a durable snapshot. Standalone cleanup keeps its last event for
    /// a FIFO writer that appended it but may still owe a consumption ACK.
    /// A true result means there is more eligible log to remove.
    pub async fn checkpoint<A: Aggregate>(&self, prune: bool) -> StoreResult<bool> {
        self.checkpoint_through::<A>(prune, None).await
    }

    pub(crate) async fn checkpoint_through<A: Aggregate>(
        &self,
        prune: bool,
        acknowledged: Option<i64>,
    ) -> StoreResult<bool> {
        let (current, previous) = self.restore::<A>().await?;
        if current.revision == 0 || acknowledged.is_some_and(|ack| current.revision > ack) {
            return Ok(false);
        }
        if current.revision > previous {
            let snapshot = Record {
                revision: current.revision,
                payload: serde_json::to_string(&current.state)?,
            };
            self.0.states.save(&snapshot).await?;
        }
        // One FIFO owner acknowledges an append before appending its successor.
        let through = if acknowledged.is_some() {
            current.revision
        } else {
            current.revision - 1
        };
        if prune && through > 0 {
            return self.0.events.prune(through).await;
        }
        Ok(false)
    }
}
