use super::*;
use serde::de::DeserializeOwned;
use std::fmt;

type StoreError = Box<dyn Error + Send + Sync>;

/// The domain supplies the same deterministic fold for live events and replay.
/// State used by the fold and command decisions must round-trip through JSON.
pub trait Aggregate: Default + Serialize + DeserializeOwned {
    type Event: Serialize + DeserializeOwned;
    fn apply(&mut self, event: Self::Event) -> StoreResult<()>;
}

#[derive(Default)]
pub struct Versioned<A> {
    pub revision: i64,
    pub state: A,
}

/// A persisted event could not be decoded or applied while replaying this journal.
#[derive(Debug)]
pub struct ReplayError {
    /// The revision within the caller's stream.
    pub revision: i64,
    cause: StoreError,
}

impl fmt::Display for ReplayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "cannot replay event at revision {}: {}",
            self.revision, self.cause
        )
    }
}

impl Error for ReplayError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(self.cause.as_ref())
    }
}

pub(crate) enum CommitError {
    BeforeAppend(StoreError),
    Append(StoreError),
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

    /// Stage the fold before appending and update `current` only on confirmation.
    /// False means the caller must refresh its expected revision before trying again.
    /// An append error may leave storage ahead of `current`. Restore before retrying.
    pub async fn commit<A: Aggregate>(
        &self,
        current: &mut Versioned<A>,
        event: A::Event,
    ) -> StoreResult<bool> {
        self.try_commit(current, event)
            .await
            .map_err(|err| match err {
                CommitError::BeforeAppend(cause) | CommitError::Append(cause) => cause,
            })
    }

    pub(crate) async fn try_commit<A: Aggregate>(
        &self,
        current: &mut Versioned<A>,
        event: A::Event,
    ) -> Result<bool, CommitError> {
        use CommitError::{Append, BeforeAppend};

        let next = current
            .revision
            .checked_add(1)
            .ok_or_else(|| BeforeAppend("stream exhausted".into()))?;
        let payload = serde_json::to_string(&event).map_err(|err| BeforeAppend(err.into()))?;
        let mut state: A = serde_json::to_vec(&current.state)
            .and_then(|snapshot| serde_json::from_slice(&snapshot))
            .map_err(|err| BeforeAppend(err.into()))?;
        if let Err(err) = state.apply(event) {
            // A stale fold can fail even though the command is valid on the current head.
            if self.0.events.head().await.map_err(BeforeAppend)? != current.revision {
                return Ok(false);
            }
            return Err(BeforeAppend(err));
        }
        if !self
            .0
            .events
            .append(current.revision, &payload)
            .await
            .map_err(Append)?
        {
            return Ok(false);
        }
        *current = Versioned {
            revision: next,
            state,
        };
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
    /// Discard `current` on replay error because a failing fold may have partially mutated it.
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
                let context = |cause| ReplayError {
                    revision: record.revision,
                    cause,
                };
                let event =
                    serde_json::from_str(&record.payload).map_err(|err| context(err.into()))?;
                current.state.apply(event).map_err(context)?;
                current.revision = record.revision;
            }
        }
        Ok(true)
    }

    /// Save a durable snapshot. Standalone cleanup keeps the head event for
    /// a FIFO writer that may still owe its consumption ACK. A queue used on
    /// this stream must establish the consumption guarantees of
    /// [`WriteQueue::receive_for_recovery`](crate::queue::WriteQueue::receive_for_recovery).
    /// Before pruning after an upgrade, drain any backlog left by an older
    /// writer that may have advanced past unconfirmed deletions.
    /// A true result means there is more eligible log to remove.
    pub async fn checkpoint<A: Aggregate>(&self, prune: bool) -> StoreResult<bool> {
        self.checkpoint_through::<A>(prune, None).await
    }

    /// An owner can prune through its last confirmed command or queue receipt.
    pub(crate) async fn checkpoint_through<A: Aggregate>(
        &self,
        prune: bool,
        confirmed: Option<i64>,
    ) -> StoreResult<bool> {
        let (current, previous) = self.restore::<A>().await?;
        if current.revision == 0 {
            return Ok(false);
        }
        if current.revision > previous {
            let snapshot = Record {
                revision: current.revision,
                payload: serde_json::to_string(&current.state)?,
            };
            self.0.states.save(&snapshot).await?;
        }
        let through = confirmed.map_or(current.revision - 1, |rev| rev.min(current.revision));
        if prune && through > 0 {
            return self.0.events.prune(through).await;
        }
        Ok(false)
    }
}
