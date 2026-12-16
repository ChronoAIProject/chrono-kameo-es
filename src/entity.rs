//! Cached command handling for one logical stream. The caller serializes local access.
use crate::journal::{CommitError, Replay};
use crate::recovery_policy::command_policy::{self, CheckpointProgress, Local};
use crate::{Aggregate, Journal, StoreResult, Versioned};
use std::time::Duration;
use tokio::sync::watch;

pub const IDLE: Duration = Duration::from_secs(command_policy::IDLE_SECONDS);

#[derive(Debug)]
pub enum CommandError<E> {
    Rejected(E),
    Unavailable(Box<dyn std::error::Error + Send + Sync>),
}

impl<E: std::fmt::Debug> std::fmt::Display for CommandError<E> {
    // verus-boundary 036153a6493d38e468fa5868231975db5fb08a841927f96c73c41361e519a293 Formats the application rejection or boxed store error through std::fmt.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Rejected(reason) => write!(f, "command rejected: {reason:?}"),
            Self::Unavailable(error) => write!(f, "event store unavailable: {error}"),
        }
    }
}
impl<E: std::fmt::Debug> std::error::Error for CommandError<E> {
    // verus-boundary 7914eaa8204a4ac87c3899273096fbc41c46baa01e3e036895341a476088ae0c Exposes the underlying dynamic store error via std::error::Error.
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Rejected(_) => None,
            Self::Unavailable(error) => Some(error.as_ref()),
        }
    }
}

use crate::write_behind::Writer;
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
    // verus-boundary 38accf5959516fd3476c0cd4f6e24172d0164463802eeadc92b39616a82948c2 Converts Duration to nanoseconds for valid_interval and wraps the public nonzero settings.
    pub fn new(
        prune: bool,
        idle: Duration,
        every_events: Option<NonZeroUsize>,
        prune_batch: NonZeroUsize,
    ) -> StoreResult<Self> {
        if !command_policy::valid_interval(idle.as_nanos()) {
            return Err("checkpoint idle interval must be positive".into());
        }
        Ok(Self {
            prune,
            idle,
            every_events,
            prune_batch,
        })
    }
}

impl From<bool> for CheckpointPolicy {
    // verus-boundary 241bf1a384f9f89e15772295167bc28027f46af12a39db564f2df86a985d32cc Adapts the public bool option to Duration and NonZeroUsize using IDLE and PAGE.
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
    // verus-boundary 1c1711bb03389537c602c7537c0bfc1ea7218b1d2f09908cee72e4940ac95053 Invokes the application Default implementation before local_state initializes the handle.
    pub fn memory() -> Self {
        Self(Mode::Memory(command_policy::local_state(
            Versioned::default(),
        )))
    }

    // verus-boundary c74a3184535f47902e0c25d87ee9234eb490c41b5885c17f89054375b77230a2 Forwards the public bool option into asynchronous writer startup.
    pub async fn write_behind(
        journal: Journal,
        capacity: NonZeroUsize,
        prune: bool,
    ) -> StoreResult<Self> {
        Self::write_behind_with_policy(journal, capacity, prune.into()).await
    }

    // verus-boundary 6e2e0394ddd9d3dfedba8c0cd459ec7b51ac30160d0cbff1ff83790084caddfc Allocates the shared memory FIFO and awaits startup with the selected policy.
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

    // verus-boundary 109345ddf13aff7a134529c5be51f58ce67e651d28b7f669d243cffcca78ad92 Forwards an application-supplied WriteQueue and bool option to writer startup.
    pub async fn write_behind_with_queue(
        journal: Journal,
        capacity: NonZeroUsize,
        prune: bool,
        queue: std::sync::Arc<dyn crate::queue::WriteQueue>,
    ) -> StoreResult<Self> {
        Self::write_behind_with_queue_and_policy(journal, capacity, prune.into(), queue).await
    }

    // verus-boundary f98289599472626270f141e6569261d4696be411282c6036fdc7d729710615c8 Awaits broker recovery and wraps the restored aggregate via local_state.
    pub async fn write_behind_with_queue_and_policy(
        journal: Journal,
        capacity: NonZeroUsize,
        policy: CheckpointPolicy,
        queue: std::sync::Arc<dyn crate::queue::WriteQueue>,
    ) -> StoreResult<Self> {
        let (current, writer) = Writer::open::<A>(journal, capacity, policy, queue).await?;
        Ok(Self(Mode::WriteBehind(
            command_policy::local_state(current),
            writer,
        )))
    }

    /// Stage the fold and persist before publishing state. Safe for multiple stream owners.
    // verus-boundary 1da7d930b0ae18cd8e602cc046b9d53ad6dc64526387dcebd871edac22137f8f Converts the public option for the Tokio-backed durable handle.
    pub fn open(journal: Journal, prune: bool) -> Self {
        Self::open_with_policy(journal, prune.into())
    }

    // verus-boundary d307fdeff2ccbc235c66a82b544cba2bff16444c32f84c72c2d2f07c4556763e Owns the journal and starts the Tokio checkpoint worker.
    pub fn open_with_policy(journal: Journal, policy: CheckpointPolicy) -> Self {
        Self(Mode::Durable(Durable::open(journal, policy)))
    }

    /// Durable mode checks a cached rejection against the stream head and can
    /// rerun the decision after catching up. Keep external side effects outside it.
    // verus-boundary 28a9a8b731e480ac56fc38c5ce9710051d14ab46be11b464f8c353f0a02efc2a Dispatches the application callback to the selected asynchronous command implementation.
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
    // verus-boundary 120f7d0a7887c9ab44e6dcace7887fde95ecaa089bd2c06a77c7498abd7c81a0 Awaits writer progress for the revision obtained from Local.
    pub async fn flush(&self) -> StoreResult<()> {
        if let Mode::WriteBehind(local, writer) = &self.0 {
            let revision = local.revision().ok_or("local state requires reopening")?;
            writer.flush(revision).await?;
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
    // verus-boundary f92b98a96b1f1c4d81829268bcfe81ffd5f8dc0b3dae3d2031008d28aff81aa6 Initializes the watch channel and spawns checkpoint maintenance.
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
    // verus-boundary c8ec13e79fc7451db389316d3ea1f70b8e838adbad2e66d02e3503992450eaf5 Runs user decisions and journal I/O with refreshed, standalone_cleanup and record_confirmation.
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
            let rejection = match decide(&current.state) {
                Ok(event) => match self.journal.try_commit(current, event).await {
                    Ok(true) => {
                        let revision = current.revision;
                        self.activity.send_modify(|progress| {
                            command_policy::record_confirmation(progress, revision, revision);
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
                        let cleanup = command_policy::standalone_cleanup(
                            self.policy.prune,
                            err.is::<crate::RedisStreamFull>(),
                            current.revision,
                            self.activity.borrow().confirmed,
                        );
                        if let Some(through) = cleanup {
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

// verus-boundary aed9e1a67f5bacc1b0ea657f7985ced19cac84f837d83a0fedc06feb8ab357af Connects Tokio watch endpoints to the spawned maintenance task.
pub(crate) fn start_checkpoints<A: Aggregate + Send + Sync + 'static>(
    journal: Journal,
    policy: CheckpointPolicy,
    initial: CheckpointProgress,
) -> watch::Sender<CheckpointProgress> {
    let (activity, receiver) = watch::channel(initial);
    tokio::spawn(maintain::<A>(journal, policy, receiver));
    activity
}

// verus-boundary 2c4da1b81da468d02d7d4d0c0c22c1ec290c79c519d5301d2706a550750d6d60 Coordinates Tokio timers and store I/O using checkpoint_now and after_checkpoint.
async fn maintain<A: Aggregate + Send + Sync>(
    journal: Journal,
    policy: CheckpointPolicy,
    mut activity: watch::Receiver<CheckpointProgress>,
) {
    let mut snapshot = 0;
    let mut drain = false;
    while activity.has_changed().is_ok() {
        let progress = *activity.borrow_and_update();
        if !command_policy::checkpoint_now(
            progress,
            &mut snapshot,
            drain,
            policy.every_events.map(NonZeroUsize::get),
        ) {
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
                use command_policy::Maintenance;
                drain = match command_policy::after_checkpoint(more, policy.every_events.is_some())
                {
                    Maintenance::Drain => true,
                    Maintenance::WaitForIdle => false,
                    Maintenance::WaitForWrite => {
                        if activity.changed().await.is_err() {
                            return;
                        }
                        false
                    }
                };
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
