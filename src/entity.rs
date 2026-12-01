//! Cached command handling for one logical stream. The caller serializes local access.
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
impl<E: std::fmt::Debug> std::error::Error for CommandError<E> {}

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

    /// Persist before applying the event. Safe for multiple owners of the same stream.
    pub fn open(journal: Journal, prune: bool) -> Self {
        Self(Mode::Durable(Durable::open(journal, prune)))
    }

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
    activity: watch::Sender<()>,
}

impl<A> Durable<A>
where
    A: Aggregate + Send + Sync + 'static,
    A::Event: Send,
{
    /// Opens one stream in the current Tokio runtime. Dropping it releases its idle worker.
    pub fn open(journal: Journal, prune: bool) -> Self {
        let (activity, receiver) = watch::channel(());
        tokio::spawn(checkpoint_when_idle::<A>(journal.clone(), prune, receiver));
        Self {
            journal,
            current: None,
            activity,
        }
    }

    /// On a version conflict, run the decision again against fresh state.
    /// The decision must have no external side effects.
    pub async fn execute<E>(
        &mut self,
        decide: impl Fn(&A) -> Result<A::Event, E>,
    ) -> Result<i64, CommandError<E>> {
        self.activity.send_replace(());
        let result = self.execute_inner(decide).await;
        if matches!(result, Err(CommandError::Unavailable(_))) {
            self.current = None;
        }
        result
    }

    async fn execute_inner<E>(
        &mut self,
        decide: impl Fn(&A) -> Result<A::Event, E>,
    ) -> Result<i64, CommandError<E>> {
        use CommandError::{Rejected, Unavailable};
        for _ in 0..8 {
            if self.current.is_none() {
                self.current = Some(self.journal.restore().await.map_err(Unavailable)?.0);
            }
            let current = self.current.as_mut().expect("restored above");
            let event = decide(&current.state).map_err(Rejected)?;
            if self
                .journal
                .commit(current, event)
                .await
                .map_err(Unavailable)?
            {
                return Ok(current.revision);
            }
            if !self.journal.catch_up(current).await.map_err(Unavailable)? {
                self.current = None;
            }
        }
        Err(Unavailable("stream contention".into()))
    }
}

async fn checkpoint_when_idle<A: Aggregate + Send + Sync>(
    journal: Journal,
    prune: bool,
    mut activity: watch::Receiver<()>,
) {
    let mut delay = IDLE;
    loop {
        match tokio::time::timeout(delay, activity.changed()).await {
            Ok(Ok(())) => {
                delay = IDLE;
                continue;
            }
            Ok(Err(_)) => return,
            Err(_) => {}
        }
        delay = IDLE;
        let more: StoreResult<bool> = journal.checkpoint::<A>(prune).await;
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
