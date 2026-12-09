//! Cached command handling for one logical stream. The caller serializes local access.
use crate::journal::{CommitError, Replay};
use crate::recovery_policy::command_policy;
use crate::{Aggregate, Journal, StoreResult, Versioned};
use std::time::Duration;
use tokio::sync::watch;

pub const IDLE: Duration = Duration::from_secs(5);

#[derive(Debug)]
pub enum CommandError<E> {
    Rejected(E),
    Unavailable(Box<dyn std::error::Error + Send + Sync>),
}

impl<E: std::fmt::Debug> std::fmt::Display for CommandError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Rejected(reason) => write!(f, "command rejected: {reason:?}"),
            Self::Unavailable(error) => write!(f, "event store unavailable: {error}"),
        }
    }
}
impl<E: std::fmt::Debug> std::error::Error for CommandError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Rejected(_) => None,
            Self::Unavailable(error) => Some(error.as_ref()),
        }
    }
}

use crate::write_behind::{Local, Writer};
use std::num::NonZeroUsize;

/// Checkpoint schedule and retention for one entity's stream.
#[derive(Clone, Copy, Debug)]
pub struct CheckpointPolicy {
    pub(crate) prune: bool,
    idle: Duration,
    every_events: Option<NonZeroUsize>,
    pub(crate) prune_batch: NonZeroUsize,
}

impl CheckpointPolicy {
    /// Checkpoint after an idle interval or this many events beyond a saved snapshot.
    /// Each prune removes at most `prune_batch` covered and acknowledged events.
    pub fn new(
        prune: bool,
        idle: Duration,
        every_events: Option<NonZeroUsize>,
        prune_batch: NonZeroUsize,
    ) -> StoreResult<Self> {
        if idle.is_zero() {
            return Err("checkpoint idle interval must be positive".into());
        }
        Ok(Self {
            prune,
            idle,
            every_events,
            prune_batch,
        })
    }

    fn due(self, revision: i64, snapshot: i64) -> bool {
        command_policy::checkpoint_due(revision, snapshot, self.every_events.map(NonZeroUsize::get))
    }
}

impl From<bool> for CheckpointPolicy {
    fn from(prune: bool) -> Self {
        Self {
            prune,
            idle: IDLE,
            every_events: None,
            prune_batch: NonZeroUsize::new(crate::PAGE).unwrap(),
        }
    }
}

/// One locally serialized state machine. Choose the acknowledgement policy at construction.
pub struct Entity<A>(Mode<A>);

enum Mode<A> {
    Memory(Local<A>),
    WriteBehind(Local<A>, Writer),
    Durable(Durable<A>),
}

impl<A: Aggregate + Send + Sync + 'static> Entity<A>
where
    A::Event: Send,
{
    pub fn memory() -> Self {
        Self(Mode::Memory(Local::new(Versioned::default())))
    }

    pub async fn write_behind(
        journal: Journal,
        capacity: NonZeroUsize,
        prune: bool,
    ) -> StoreResult<Self> {
        Self::write_behind_with_policy(journal, capacity, prune.into()).await
    }

    pub async fn write_behind_with_policy(
        journal: Journal,
        capacity: NonZeroUsize,
        policy: CheckpointPolicy,
    ) -> StoreResult<Self> {
        Self::write_behind_with_queue_and_policy(
            journal,
            capacity,
            policy,
            std::sync::Arc::new(crate::queue::MemoryQueue::for_writer(capacity)),
        )
        .await
    }

    pub async fn write_behind_with_queue(
        journal: Journal,
        capacity: NonZeroUsize,
        prune: bool,
        queue: std::sync::Arc<dyn crate::queue::WriteQueue>,
    ) -> StoreResult<Self> {
        Self::write_behind_with_queue_and_policy(journal, capacity, prune.into(), queue).await
    }

    pub async fn write_behind_with_queue_and_policy(
        journal: Journal,
        capacity: NonZeroUsize,
        policy: CheckpointPolicy,
        queue: std::sync::Arc<dyn crate::queue::WriteQueue>,
    ) -> StoreResult<Self> {
        let (current, writer) = Writer::open::<A>(journal, capacity, policy, queue).await?;
        Ok(Self(Mode::WriteBehind(Local::new(current), writer)))
    }

    /// Stage the fold and persist before publishing state. Safe for multiple stream owners.
    pub fn open(journal: Journal, prune: bool) -> Self {
        Self::open_with_policy(journal, prune.into())
    }

    pub fn open_with_policy(journal: Journal, policy: CheckpointPolicy) -> Self {
        Self(Mode::Durable(Durable::open(journal, policy)))
    }

    /// Durable mode checks a cached rejection against the stream head and can
    /// rerun the decision after catching up. Keep external side effects outside it.
    pub async fn execute<E>(
        &mut self,
        decide: impl Fn(&A) -> Result<A::Event, E>,
    ) -> Result<i64, CommandError<E>> {
        match &mut self.0 {
            Mode::Memory(local) => local.execute(None, decide).await,
            Mode::WriteBehind(local, writer) => local.execute(Some(writer), decide).await,
            Mode::Durable(entity) => entity.execute(decide).await,
        }
    }

    /// Wait for all writes already acknowledged by this handle. Memory mode has no writes to drain.
    pub async fn flush(&self) -> StoreResult<()> {
        if let Mode::WriteBehind(local, writer) = &self.0 {
            writer.flush(local.revision()?).await?;
        }
        Ok(())
    }
}

struct Durable<A> {
    journal: Journal,
    current: Option<Versioned<A>>,
    activity: watch::Sender<CheckpointProgress>,
    policy: CheckpointPolicy,
}

impl<A> Durable<A>
where
    A: Aggregate + Send + Sync + 'static,
    A::Event: Send,
{
    /// Opens one stream in the current Tokio runtime. Dropping it releases its idle worker.
    pub fn open(journal: Journal, policy: CheckpointPolicy) -> Self {
        let activity =
            start_checkpoints::<A>(journal.clone(), policy, CheckpointProgress::default());
        Self {
            journal,
            current: None,
            activity,
            policy,
        }
    }

    /// Run the decision again if the stream has advanced.
    /// The decision must have no external side effects.
    pub async fn execute<E>(
        &mut self,
        decide: impl Fn(&A) -> Result<A::Event, E>,
    ) -> Result<i64, CommandError<E>> {
        use CommandError::{Rejected, Unavailable};
        self.activity.send_modify(|_| {});
        // Cancellation during append can also leave the storage outcome unknown.
        let mut cached = self.current.take();
        for _ in 0..8 {
            if cached.is_none() {
                let (current, snapshot) = self.journal.restore().await.map_err(Unavailable)?;
                self.activity.send_modify(|progress| {
                    progress.snapshot = snapshot;
                    progress.revision = current.revision;
                });
                cached = Some(current);
            }
            let current = cached.as_mut().expect("restored above");
            let rejection =
                match decide(&current.state) {
                    Ok(event) => match self.journal.try_commit(current, event).await {
                        Ok(true) => {
                            let revision = current.revision;
                            self.activity.send_modify(|progress| {
                                progress.revision = revision;
                                progress.confirmed = Some(revision);
                            });
                            self.current = cached;
                            return Ok(revision);
                        }
                        Ok(false) => None,
                        Err(CommitError::BeforeAppend(err)) => {
                            self.current = cached;
                            return Err(Unavailable(err));
                        }
                        Err(CommitError::Append(err)) => {
                            if self.policy.prune && err.is::<crate::RedisStreamFull>() {
                                // Preserve a foreign head for FIFO redelivery. Older
                                // revisions are safe under the standalone checkpoint rule.
                                let through =
                                    self.activity.borrow().confirmed.unwrap_or(0).max(
                                        command_policy::checkpoint_limit(current.revision, None),
                                    );
                                self.journal
                                    .checkpoint_through::<A>(self.policy, Some(through))
                                    .await
                                    .map_err(Unavailable)?;
                            }
                            return Err(Unavailable(err));
                        }
                    },
                    Err(reason) => Some(reason),
                };
            let previous = current.revision;
            match self.journal.replay(current).await.map_err(Unavailable)? {
                Replay::Complete => match command_policy::refreshed(previous, current.revision) {
                    command_policy::Refreshed::Advanced => self
                        .activity
                        .send_modify(|progress| progress.revision = current.revision),
                    command_policy::Refreshed::SameRevision => {
                        if let Some(reason) = rejection {
                            self.current = cached;
                            return Err(Rejected(reason));
                        }
                    }
                    command_policy::Refreshed::Regressed => {
                        return Err(Unavailable("stream head behind snapshot".into()));
                    }
                },
                Replay::Gap => cached = None,
                Replay::InvalidPage => {
                    return Err(Unavailable("missing event after snapshot".into()));
                }
            }
        }
        Err(Unavailable("stream contention".into()))
    }
}

#[derive(Clone, Copy, Default)]
pub(crate) struct CheckpointProgress {
    pub(crate) revision: i64,
    pub(crate) snapshot: i64,
    pub(crate) confirmed: Option<i64>,
}

pub(crate) fn start_checkpoints<A: Aggregate + Send + Sync + 'static>(
    journal: Journal,
    policy: CheckpointPolicy,
    initial: CheckpointProgress,
) -> watch::Sender<CheckpointProgress> {
    let (activity, receiver) = watch::channel(initial);
    tokio::spawn(maintain::<A>(journal, policy, receiver));
    activity
}

async fn maintain<A: Aggregate + Send + Sync>(
    journal: Journal,
    policy: CheckpointPolicy,
    mut activity: watch::Receiver<CheckpointProgress>,
) {
    let mut snapshot = 0;
    let mut drain = false;
    while activity.has_changed().is_ok() {
        let progress = *activity.borrow_and_update();
        snapshot = snapshot.max(progress.snapshot);
        if !(drain || policy.due(progress.revision, snapshot)) {
            match tokio::time::timeout(policy.idle, activity.changed()).await {
                Ok(Ok(())) => continue,
                Ok(Err(_)) => return,
                Err(_) => {}
            }
        }
        match journal
            .checkpoint_through::<A>(policy, progress.confirmed)
            .await
        {
            Ok((checkpoint, more)) => {
                snapshot = command_policy::checkpoint_revision(&checkpoint);
                // Count-triggered cleanup can drain covered history even on a busy stream.
                drain = more && policy.every_events.is_some();
                if !more && activity.changed().await.is_err() {
                    return;
                }
            }
            Err(error) => {
                eprintln!("Event stream checkpoint failed: {error}");
                // Do not repeat a failing store operation for each hot command.
                // Retain updates while backing off, and retry even if no command arrives.
                if tokio::time::timeout(Duration::from_secs(30), activity.wait_for(|_| false))
                    .await
                    .is_ok()
                {
                    return;
                }
                drain = true;
            }
        }
    }
}
