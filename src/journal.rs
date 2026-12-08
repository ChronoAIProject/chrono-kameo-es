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

const SNAPSHOT_RELOAD_LIMIT: usize = 3;

pub(crate) enum Replay {
    Complete,
    Gap,
    InvalidPage,
}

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

    /// Return the recovered state and the revision of the snapshot used, or zero
    /// for an empty snapshot. Concurrent pruning can trigger a bounded reload.
    pub async fn restore<A: Aggregate>(&self) -> StoreResult<(Versioned<A>, i64)> {
        let mut snapshot = self.0.states.load().await?;
        let mut reloads = 0;
        loop {
            let mut current = match snapshot {
                Some(snapshot) => Versioned {
                    revision: snapshot.revision,
                    state: serde_json::from_str(&snapshot.payload)?,
                },
                None => Versioned::default(),
            };
            let previous = current.revision;
            match self.replay(&mut current).await? {
                Replay::Complete => return Ok((current, previous)),
                Replay::InvalidPage => return Err("missing event after snapshot".into()),
                Replay::Gap => {}
            }
            if reloads == SNAPSHOT_RELOAD_LIMIT {
                return Err("snapshot reload limit reached".into());
            }
            // The new snapshot must include the first missing revision, even
            // if replay already applied part of the tail before finding it.
            snapshot = self
                .0
                .states
                .load()
                .await?
                .filter(|snapshot| snapshot.revision > current.revision);
            if snapshot.is_none() {
                return Err("missing event after snapshot".into());
            }
            reloads += 1;
        }
    }

    /// False asks an existing projection to reload a snapshot after pruning.
    /// Discard `current` on replay error because a failing fold may have partially mutated it.
    pub async fn catch_up<A: Aggregate>(&self, current: &mut Versioned<A>) -> StoreResult<bool> {
        Ok(matches!(self.replay(current).await?, Replay::Complete))
    }

    pub(crate) async fn replay<A: Aggregate>(
        &self,
        current: &mut Versioned<A>,
    ) -> StoreResult<Replay> {
        let end = self.0.events.head().await?;
        if end < current.revision {
            return Err("stream head behind snapshot".into());
        }
        while current.revision < end {
            let page = self.0.events.read_for_replay(current.revision, end).await?;
            if page.is_empty() {
                return Ok(Replay::Gap);
            }
            for (index, record) in page.iter().enumerate() {
                if record.revision <= current.revision || record.revision > end {
                    return Ok(Replay::InvalidPage);
                }
                if record.revision != current.revision + 1 {
                    let remaining = &page[index..];
                    if remaining
                        .windows(2)
                        .any(|pair| pair[1].revision <= pair[0].revision || pair[1].revision > end)
                    {
                        return Ok(Replay::InvalidPage);
                    }
                    return Ok(Replay::Gap);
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
        Ok(Replay::Complete)
    }

    /// Save a durable snapshot. Standalone cleanup keeps the head event for
    /// a FIFO writer that may still owe its consumption ACK. A queue used on
    /// this stream must establish the consumption guarantees of
    /// [`WriteQueue::receive_for_recovery`](crate::queue::WriteQueue::receive_for_recovery).
    /// Before pruning after an upgrade, drain any backlog left by an older
    /// writer that may have advanced past unconfirmed deletions.
    /// A true result means there is more eligible log to remove.
    pub async fn checkpoint<A: Aggregate>(&self, prune: bool) -> StoreResult<bool> {
        let policy = CheckpointPolicy::from(prune);
        Ok(self.checkpoint_through::<A>(policy, None).await?.1)
    }

    /// An owner can prune through its last confirmed command or queue receipt.
    pub(crate) async fn checkpoint_through<A: Aggregate>(
        &self,
        policy: CheckpointPolicy,
        confirmed: Option<i64>,
    ) -> StoreResult<(i64, bool)> {
        let (current, previous) = self.restore::<A>().await?;
        if current.revision == 0 {
            return Ok((0, false));
        }
        if current.revision > previous {
            let snapshot = Record {
                revision: current.revision,
                payload: serde_json::to_string(&current.state)?,
            };
            self.0.states.save(&snapshot).await?;
        }
        let through = confirmed.map_or(current.revision - 1, |rev| rev.min(current.revision));
        let more = if policy.prune && through > 0 {
            self.0
                .events
                .prune_batch(through, policy.prune_batch)
                .await?
        } else {
            false
        };
        Ok((current.revision, more))
    }
}
