use super::*;
use crate::recovery_policy::command_policy::{self, Checkpoint, DurableSnapshot, PageStep};
use crate::recovery_policy::storage_policy::{
    check_unbound_head, projection_action, valid_minimum, ProjectionAction,
};
use serde::de::DeserializeOwned;
use std::fmt;

type StoreError = Box<dyn Error + Send + Sync>;

/// The domain supplies the same deterministic fold for live events and replay.
/// State used by the fold and command decisions must round-trip through JSON.
pub trait Aggregate: Default + Serialize + DeserializeOwned {
    type Event: Serialize + DeserializeOwned;
    fn apply(&mut self, event: Self::Event) -> StoreResult<()>;
}

pub use crate::recovery_policy::command_policy::Versioned;

/// A persisted event could not be decoded or applied while replaying this journal.
#[derive(Debug)]
pub struct ReplayError {
    /// The revision within the caller's stream.
    pub revision: i64,
    cause: StoreError,
}

impl fmt::Display for ReplayError {
    // verus-boundary 3faac008818307b3ce7df994fccb2c70c7b9f9b5497812527aa2913377a8836a Formats the failing revision and dynamic replay cause for std::fmt.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "cannot replay event at revision {}: {}",
            self.revision, self.cause
        )
    }
}

impl Error for ReplayError {
    // verus-boundary dfe9e0d1c9dfc6abbfaff1844c7e3035474b2fea6a829ce57572a092d9148b98 Borrows the original dynamic error as a std::error::Error source.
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

pub(crate) enum Replay {
    Complete,
    Gap,
    InvalidPage,
}

impl Journal {
    /// Open a MongoDB event stream and its snapshot with the existing database handle.
    // verus-boundary 36ffb7efb600b557ec31ad52a671ca117f8ef1c8e94de7d4fe03e4582883ac0c Constructs the journal from a MongoDB handle and provider settings.
    pub fn mongo(db: &mongodb::Database, stream: &str) -> StoreResult<Self> {
        Ok(Self(providers(db, stream, &Default::default())?))
    }

    /// Rebuild one query document from the newest snapshot and subsequent events.
    /// This also works after pruning when the document can be derived from aggregate state.
    // verus-boundary 24358c9094e1180095a4d45a9deb74f62c0e779d2ece672a48fddf650c8b71ff Forwards the selector to the asynchronous projection API with no minimum revision.
    pub async fn project<A: Aggregate>(
        &self,
        target: &dyn projection::ProjectionStore,
        id: &str,
        select: impl FnOnce(&A) -> serde_json::Value,
    ) -> StoreResult<i64> {
        self.project_at_least::<A>(target, id, 0, select).await
    }

    /// Project the latest recoverable state only if it covers the requested revision.
    /// On error leave the notification unacknowledged. Zero allows an empty stream.
    /// Snapshot reads validate existing provider bindings without creating one.
    // verus-boundary 052ca18d1b651f60d15820e063dede7552aa8eea27fa052daa2fb13e88908c32 Restores the stream and invokes the selector and projection store only for projection_action's Put outcome.
    pub async fn project_at_least<A: Aggregate>(
        &self,
        target: &dyn projection::ProjectionStore,
        id: &str,
        min_revision: i64,
        select: impl FnOnce(&A) -> serde_json::Value,
    ) -> StoreResult<i64> {
        if !valid_minimum(min_revision) {
            return Err("negative projection revision".into());
        }
        let current = match self.0.states.load_for_projection().await? {
            ProjectionSource::Bound(snapshot) => self.restore_from::<A>(snapshot).await?.0,
            ProjectionSource::Unbound => {
                check_unbound_head(self.0.events.head().await?)?;
                Versioned::default()
            }
        };
        match projection_action(current.revision, min_revision) {
            ProjectionAction::Behind => {
                return Err(format!(
                    "stream revision {} is behind requested revision {min_revision}",
                    current.revision
                )
                .into());
            }
            ProjectionAction::Empty => {}
            ProjectionAction::Put => {
                target
                    .put(id, current.revision, select(&current.state))
                    .await?;
            }
        }
        Ok(current.revision)
    }

    /// Stage the fold before appending and update `current` only on confirmation.
    /// False means the caller must refresh its expected revision before trying again.
    /// Obtain `current` from this journal's `restore` to claim the provider first.
    /// An append error may leave storage ahead of `current`. Restore before retrying.
    // verus-boundary 89a4fdc6430867607163e842c047760a9a34c0bc9bb0aef2cd60316af2634fd8 Maps the two journal failure phases into the public boxed error.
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

    // verus-boundary a861d529259a81806e41be8fcce1042ff4b7c6f3a8097cbfd69b53322163448e Serializes application state, calls the fold and forwards the append receipt to publish_durable.
    pub(crate) async fn try_commit<A: Aggregate>(
        &self,
        current: &mut Versioned<A>,
        event: A::Event,
    ) -> Result<bool, CommitError> {
        use CommitError::{Append, BeforeAppend};

        let next = command_policy::next_revision(current.revision)
            .ok_or_else(|| BeforeAppend("stream exhausted".into()))?;
        let payload = serde_json::to_string(&event).map_err(|err| BeforeAppend(err.into()))?;
        let mut state: A = serde_json::to_vec(&current.state)
            .and_then(|snapshot| serde_json::from_slice(&snapshot))
            .map_err(|err| BeforeAppend(err.into()))?;
        if let Err(err) = state.apply(event) {
            // A stale fold can fail even though the command is valid on the current head.
            let head = self.0.events.head().await.map_err(BeforeAppend)?;
            if !matches!(
                command_policy::refreshed(current.revision, head),
                command_policy::Refreshed::SameRevision
            ) {
                return Ok(false);
            }
            return Err(BeforeAppend(err));
        }
        let acknowledged = self
            .0
            .events
            .append(current.revision, &payload)
            .await
            .map_err(Append)?;
        Ok(command_policy::publish_durable(
            current,
            Versioned {
                revision: next,
                state,
            },
            acknowledged,
        ))
    }

    /// Open for writing, claiming the event provider even on an empty stream.
    /// Return the recovered state and the revision of the snapshot used, or zero
    /// for an empty snapshot. Concurrent pruning can trigger a bounded reload.
    // verus-boundary 96ea128b20300abb3ad13e34fe297e96e2c8d7312a4fd40cd48b27f28ddd9843 Awaits storage recovery and exposes the saved_revision of its snapshot.
    pub async fn restore<A: Aggregate>(&self) -> StoreResult<(Versioned<A>, i64)> {
        let (current, snapshot) = self.restore_for_write::<A>().await?;
        Ok((current, command_policy::saved_revision(&snapshot)))
    }

    // verus-boundary a708de35eab8ac31d5778a5e5cd72a6065d13576751fd33dc29dc54941fee601 Claim the provider before replay for writers and checkpoint maintenance.
    async fn restore_for_write<A: Aggregate>(
        &self,
    ) -> StoreResult<(Versioned<A>, DurableSnapshot)> {
        let snapshot = self.0.states.load_for_write().await?;
        self.restore_from(snapshot).await
    }

    // verus-boundary 8d303d8835650ea41f3672adc00b0dc42bfefd683f1c8090700eebf295b8568a Decode snapshots and retry read-only loads on gaps using snapshot_reload and advances.
    async fn restore_from<A: Aggregate>(
        &self,
        mut snapshot: Option<Record>,
    ) -> StoreResult<(Versioned<A>, DurableSnapshot)> {
        let mut reloads = 0;
        loop {
            let previous = command_policy::loaded_snapshot(snapshot.as_ref().map(|s| s.revision));
            let mut current = match snapshot {
                Some(snapshot) => Versioned {
                    revision: snapshot.revision,
                    state: serde_json::from_str(&snapshot.payload)?,
                },
                None => Versioned::default(),
            };
            match self.replay(&mut current).await? {
                Replay::Complete => return Ok((current, previous)),
                Replay::InvalidPage => return Err("missing event after snapshot".into()),
                Replay::Gap => {}
            }
            reloads =
                command_policy::snapshot_reload(reloads).ok_or("snapshot reload limit reached")?;
            // The new snapshot must include the first missing revision, even
            // if replay already applied part of the tail before finding it.
            snapshot =
                self.0.states.load().await?.filter(|snapshot| {
                    command_policy::advances(current.revision, snapshot.revision)
                });
            if snapshot.is_none() {
                return Err("missing event after snapshot".into());
            }
        }
    }

    /// False asks an existing projection to reload a snapshot after pruning.
    /// Discard `current` on replay error because a failing fold may have partially mutated it.
    // verus-boundary 41146dc16266747283f51a4a260dcba30b9c9eca71c741f82964db8185660dc0 Translates the asynchronous replay outcome to the public catch-up result.
    pub async fn catch_up<A: Aggregate>(&self, current: &mut Versioned<A>) -> StoreResult<bool> {
        Ok(matches!(self.replay(current).await?, Replay::Complete))
    }

    // verus-boundary 8afcc25efc5e7c2721d6377a9ae0ae77dfbebd47d2cd0b4564bdef9b2c6b86d1 Fetches pages and invokes user folds under replay_page, observe and has_gap.
    pub(crate) async fn replay<A: Aggregate>(
        &self,
        current: &mut Versioned<A>,
    ) -> StoreResult<Replay> {
        let end = self.0.events.head().await?;
        let mut cursor =
            command_policy::replay_page(current.revision, end).ok_or(if current.revision < 0 {
                "invalid snapshot revision"
            } else {
                "stream head behind snapshot"
            })?;
        while current.revision < end {
            let page = self.0.events.read_for_replay(current.revision, end).await?;
            if page.is_empty() {
                return Ok(Replay::Gap);
            }
            for record in &page {
                match command_policy::observe(&mut cursor, record.revision) {
                    PageStep::Fold => {}
                    PageStep::Skip => continue,
                    PageStep::Invalid => return Ok(Replay::InvalidPage),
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
            if command_policy::has_gap(&cursor) {
                return Ok(Replay::Gap);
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
    // verus-boundary 1d053648364296b898b79249a4c611e1c690ecd0792a78860fa77eb4f8383ef9 Converts the public pruning option for the asynchronous checkpoint API.
    pub async fn checkpoint<A: Aggregate>(&self, prune: bool) -> StoreResult<bool> {
        let policy = CheckpointPolicy::from(prune);
        Ok(self.checkpoint_through::<A>(policy, None).await?.1)
    }

    /// An owner can prune through its last confirmed command or queue receipt.
    // verus-boundary d5aed5416e68580a7ad31559812d6cf523f014114f310cb8859cf85008fdba74 Connects snapshot storage and pruning through saved_snapshot, after_confirmation and plan_cleanup.
    pub(crate) async fn checkpoint_through<A: Aggregate>(
        &self,
        policy: CheckpointPolicy,
        confirmed: Option<i64>,
    ) -> StoreResult<(Checkpoint, bool)> {
        let (current, previous) = self.restore_for_write::<A>().await?;
        let persist = async {
            if command_policy::advances(command_policy::saved_revision(&previous), current.revision)
            {
                let snapshot = Record {
                    revision: current.revision,
                    payload: serde_json::to_string(&current.state)?,
                };
                command_policy::saved_snapshot(
                    snapshot.revision,
                    self.0.states.save(&snapshot).await,
                )
            } else {
                Ok(previous)
            }
        };
        command_policy::after_confirmation(persist, |durable| async move {
            let checkpoint = command_policy::plan_cleanup(durable, confirmed, policy.prune);
            let more = self
                .prune_checkpoint(&checkpoint, policy.prune_batch)
                .await?;
            Ok((checkpoint, more))
        })
        .await
    }

    // verus-boundary 37cdf2b48881ba41fdeccae0370c5d2d111d692bf5abdc02c6e2a011fad99793 Dispatches prune_through to the selected asynchronous event store.
    pub(crate) async fn prune_checkpoint(
        &self,
        checkpoint: &Checkpoint,
        batch: std::num::NonZeroUsize,
    ) -> StoreResult<bool> {
        let through = command_policy::prune_through(checkpoint);
        if through == 0 {
            Ok(false)
        } else {
            self.0.events.prune_batch(through, batch).await
        }
    }
}
