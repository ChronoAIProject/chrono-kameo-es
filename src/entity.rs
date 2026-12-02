//! Cached command handling for one logical stream. The caller serializes local access.
use crate::journal::{CommitError, Replay};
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
        Self::write_behind_with_queue(
            journal,
            capacity,
            prune,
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
        let (current, writer) = Writer::open::<A>(journal, capacity, prune, queue).await?;
        Ok(Self(Mode::WriteBehind(Local::new(current), writer)))
    }

    /// Stage the fold and persist before publishing state. Safe for multiple stream owners.
    pub fn open(journal: Journal, prune: bool) -> Self {
        Self(Mode::Durable(Durable::open(journal, prune)))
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
    activity: watch::Sender<Option<i64>>,
}

impl<A> Durable<A>
where
    A: Aggregate + Send + Sync + 'static,
    A::Event: Send,
{
    /// Opens one stream in the current Tokio runtime. Dropping it releases its idle worker.
    pub fn open(journal: Journal, prune: bool) -> Self {
        let (activity, receiver) = watch::channel(None);
        tokio::spawn(checkpoint_when_idle::<A>(journal.clone(), prune, receiver));
        Self {
            journal,
            current: None,
            activity,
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
                cached = Some(self.journal.restore().await.map_err(Unavailable)?.0);
            }
            let current = cached.as_mut().expect("restored above");
            let rejection = match decide(&current.state) {
                Ok(event) => match self.journal.try_commit(current, event).await {
                    Ok(true) => {
                        let revision = current.revision;
                        self.activity.send_replace(Some(revision));
                        self.current = cached;
                        return Ok(revision);
                    }
                    Ok(false) => None,
                    Err(CommitError::BeforeAppend(err)) => {
                        self.current = cached;
                        return Err(Unavailable(err));
                    }
                    Err(CommitError::Append(err)) => return Err(Unavailable(err)),
                },
                Err(reason) => Some(reason),
            };
            let previous = current.revision;
            match self.journal.replay(current).await.map_err(Unavailable)? {
                Replay::Complete => {
                    if let Some(reason) = rejection.filter(|_| current.revision == previous) {
                        self.current = cached;
                        return Err(Rejected(reason));
                    }
                }
                Replay::Gap => cached = None,
                Replay::InvalidPage => {
                    return Err(Unavailable("missing event after snapshot".into()));
                }
            }
        }
        Err(Unavailable("stream contention".into()))
    }
}

async fn checkpoint_when_idle<A: Aggregate + Send + Sync>(
    journal: Journal,
    prune: bool,
    mut activity: watch::Receiver<Option<i64>>,
) {
    let mut delay = IDLE;
    loop {
        let confirmed = *activity.borrow();
        match tokio::time::timeout(delay, activity.changed()).await {
            Ok(Ok(())) => {
                delay = IDLE;
                continue;
            }
            Ok(Err(_)) => return,
            Err(_) => {}
        }
        delay = IDLE;
        let more = journal.checkpoint_through::<A>(prune, confirmed).await;
        match more {
            Ok(true) => {}
            Ok(false) => {
                if activity.changed().await.is_err() {
                    return;
                }
            }
            Err(_) => {
                eprintln!("Event stream checkpoint unavailable, retrying after idle");
                delay = Duration::from_secs(30);
            }
        }
    }
}
