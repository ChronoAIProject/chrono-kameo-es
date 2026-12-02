//! One bounded FIFO writer per stream owner.
use crate::{Aggregate, Journal, Record, StoreResult, Versioned};
use std::num::NonZeroUsize;
use tokio::sync::{mpsc, watch};

use crate::queue::{Delivery, WriteQueue};
use std::sync::Arc;

pub(crate) struct Writer {
    queue: Arc<dyn WriteQueue>,
    events: Arc<dyn crate::EventStore>,
    tx: mpsc::Sender<()>,
    progress: watch::Receiver<Result<i64, String>>,
}

impl Writer {
    pub(crate) async fn open<A: Aggregate + Send + Sync + 'static>(
        journal: Journal,
        capacity: NonZeroUsize,
        prune: bool,
        queue: Arc<dyn WriteQueue>,
    ) -> StoreResult<(Versioned<A>, Self)>
    where
        A::Event: Send,
    {
        if capacity.get() > tokio::sync::Semaphore::MAX_PERMITS {
            return Err("write queue too large".into());
        }
        let (mut current, snapshot) = journal.restore::<A>().await?;
        // Preserve the head until this owner confirms a receipt. Recovery's
        // first read must also settle skipped receipts from earlier owners.
        let mut prune_through = current.revision.saturating_sub(1);
        let mut pending = queue.receive_for_recovery().await?;
        // Recover both sides of the append/ack crash boundary before admitting commands.
        while let Some(delivery) = pending {
            let r = &delivery.record;
            if r.revision <= 0 {
                return Err("invalid queued revision".into());
            }
            if r.revision <= current.revision {
                if !journal.0.events.confirmed(r).await? {
                    let covered = crate::recovery_policy::covered_history(
                        r.revision,
                        snapshot,
                        current.revision,
                    );
                    if covered
                        && journal
                            .0
                            .events
                            .read(r.revision - 1, r.revision)
                            .await?
                            .is_empty()
                        && queue.advance_pruned_history(&delivery).await?
                    {
                        pending = queue.receive().await?;
                        continue;
                    }
                    return Err("redelivery does not match a confirmed event".into());
                }
            } else {
                let event = serde_json::from_str(&r.payload)?;
                current.state.apply(event)?;
                append(&journal, current.revision, &delivery).await?;
                current.revision = r.revision;
            }
            queue.acknowledge(&delivery).await?;
            prune_through = r.revision;
            pending = queue.receive().await?;
        }
        let (tx, rx) = mpsc::channel(capacity.get());
        let (status, progress) = watch::channel(Ok(current.revision));
        let events = journal.0.events.clone();
        tokio::spawn(run::<A>(
            journal,
            queue.clone(),
            current.revision,
            prune_through,
            rx,
            status,
            prune,
        ));
        Ok((
            current,
            Self {
                queue,
                events,
                tx,
                progress,
            },
        ))
    }
    pub(crate) fn reserve(&self) -> StoreResult<mpsc::Permit<'_, ()>> {
        if let Err(reason) = &*self.progress.borrow() {
            return Err(reason.clone().into());
        }
        Ok(self.tx.try_reserve().map_err(|err| match err {
            mpsc::error::TrySendError::Full(_) => "write-behind queue full",
            mpsc::error::TrySendError::Closed(_) => "write-behind writer stopped",
        })?)
    }
    pub(crate) async fn flush(&self, through: i64) -> StoreResult<()> {
        let mut reader = self.progress.clone();
        loop {
            match reader.borrow_and_update().clone() {
                Ok(confirmed) if confirmed >= through => return Ok(()),
                Ok(_) => {}
                Err(reason) => return Err(reason.into()),
            }
            reader
                .changed()
                .await
                .map_err(|_| "write-behind writer stopped")?;
        }
    }
}

async fn append(journal: &Journal, expected: i64, delivery: &Delivery) -> StoreResult<()> {
    let record = &delivery.record;
    if expected.checked_add(1) != Some(record.revision) {
        return Err("queued event revision gap".into());
    }
    if !journal.0.events.append(expected, &record.payload).await? {
        return Err("write-behind stream has a competing writer".into());
    }
    Ok(())
}

async fn run<A: Aggregate + Send + Sync>(
    journal: Journal,
    queue: Arc<dyn WriteQueue>,
    mut revision: i64,
    mut prune_through: i64,
    mut rx: mpsc::Receiver<()>,
    status: watch::Sender<Result<i64, String>>,
    prune: bool,
) {
    let mut idle = Some(crate::IDLE);
    loop {
        let ticket = if let Some(delay) = idle {
            match tokio::time::timeout(delay, rx.recv()).await {
                Ok(ticket) => ticket,
                Err(_) => {
                    idle = match journal
                        .checkpoint_through::<A>(prune, Some(prune_through))
                        .await
                    {
                        Ok(true) => Some(crate::IDLE),
                        Ok(false) => None,
                        Err(_) => Some(std::time::Duration::from_secs(30)),
                    };
                    continue;
                }
            }
        } else {
            rx.recv().await
        };
        if ticket.is_none() {
            return;
        }
        // This worker serializes consumption acknowledgement with pruning. A
        // failed ack leaves the exact event available to verify on reopening.
        let result: StoreResult<i64> = async {
            let delivery = queue
                .receive()
                .await?
                .ok_or("accepted queue record missing")?;
            append(&journal, revision, &delivery).await?;
            queue.acknowledge(&delivery).await?;
            Ok(delivery.record.revision)
        }
        .await;
        match result {
            Ok(next) => {
                revision = next;
                prune_through = next;
                let _ = status.send_replace(Ok(next));
                idle = Some(crate::IDLE);
            }
            Err(err) => {
                let _ = status.send_replace(Err(err.to_string()));
                return;
            }
        }
    }
}

/// A failing user fold may already have mutated some state. Poison the instance
/// in that case and require a fresh open before processing another command.
pub(crate) struct Local<A> {
    current: Versioned<A>,
    poisoned: bool,
}
impl<A: Aggregate> Local<A> {
    pub(crate) fn new(current: Versioned<A>) -> Self {
        Self {
            current,
            poisoned: false,
        }
    }
    pub(crate) fn revision(&self) -> StoreResult<i64> {
        if self.poisoned {
            return Err("local state requires reopening".into());
        }
        Ok(self.current.revision)
    }
    pub(crate) async fn execute<E>(
        &mut self,
        writer: Option<&Writer>,
        decide: impl Fn(&A) -> Result<A::Event, E>,
    ) -> Result<i64, crate::CommandError<E>> {
        use crate::CommandError::{Rejected, Unavailable};
        if self.poisoned {
            return Err(Unavailable("local state requires reopening".into()));
        }
        let revision = self
            .current
            .revision
            .checked_add(1)
            .ok_or_else(|| Unavailable("stream exhausted".into()))?;
        let slot = match writer {
            Some(writer) => Some((writer, writer.reserve().map_err(Unavailable)?)),
            None => None,
        };
        let event = decide(&self.current.state).map_err(Rejected)?;
        let pending = match slot {
            Some((writer, permit)) => {
                let payload = serde_json::to_string(&event).map_err(|e| Unavailable(e.into()))?;
                writer
                    .events
                    .validate_payload(&payload)
                    .map_err(Unavailable)?;
                Some((&writer.queue, permit, Record { revision, payload }))
            }
            None => None,
        };
        if let Err(error) = self.current.state.apply(event) {
            self.poisoned = true;
            return Err(Unavailable(error));
        }
        if let Some((queue, permit, record)) = pending {
            // Cancellation or an ambiguous enqueue requires restoring the queue
            // before another decision can observe this speculative state.
            self.poisoned = true;
            queue.enqueue(record).await.map_err(Unavailable)?;
            permit.send(());
            self.poisoned = false;
        }
        self.current.revision = revision;
        Ok(revision)
    }
}
