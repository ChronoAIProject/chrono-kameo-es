//! One bounded FIFO writer per stream owner.
use crate::entity::{start_checkpoints, CheckpointPolicy, CheckpointProgress};
use crate::recovery_policy::command_policy::{self, ConfirmedDelivery, DeliveryAction};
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
        policy: CheckpointPolicy,
        queue: Arc<dyn WriteQueue>,
    ) -> StoreResult<(Versioned<A>, Self)>
    where
        A::Event: Send,
    {
        if capacity.get() > tokio::sync::Semaphore::MAX_PERMITS {
            return Err("write queue too large".into());
        }
        let (mut current, mut snapshot) = journal.restore::<A>().await?;
        // Preserve the head until this owner confirms a receipt. Recovery's
        // first read must also settle skipped receipts from earlier owners.
        let mut pending = queue.receive_for_recovery().await?;
        let mut prune_through = command_policy::recovery_prune_limit(
            current.revision,
            pending.as_ref().map(|delivery| delivery.record.revision),
        );
        let activity = start_checkpoints::<A>(
            journal.clone(),
            policy,
            CheckpointProgress {
                revision: current.revision,
                snapshot,
                confirmed: Some(prune_through),
            },
        );
        // Recover both sides of the append/ack crash boundary before admitting commands.
        while let Some(delivery) = pending {
            let r = &delivery.record;
            let persist = async {
                let confirmed = match command_policy::delivery_action(current.revision, r.revision)
                {
                    DeliveryAction::InvalidRevision => return Err("invalid queued revision".into()),
                    DeliveryAction::Gap => return Err("queued event revision gap".into()),
                    DeliveryAction::CheckConfirmation => {
                        let Some(confirmed) = command_policy::confirm_delivery(
                            &delivery,
                            journal.0.events.confirmed(r).await?,
                        ) else {
                            if snapshot < r.revision && r.revision < current.revision {
                                // A concurrent checkpoint may now cover pruned history
                                // that the snapshot loaded at startup did not cover.
                                if let Some(newer) = journal.0.states.load().await? {
                                    snapshot = snapshot.max(newer.revision);
                                }
                            }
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
                                return Ok(None);
                            }
                            return Err("redelivery does not match a confirmed event".into());
                        };
                        confirmed
                    }
                    DeliveryAction::Append => {
                        let event = serde_json::from_str(&r.payload)?;
                        current.state.apply(event)?;
                        let confirmed = append::<A>(
                            &journal,
                            current.revision,
                            &delivery,
                            policy,
                            prune_through,
                        )
                        .await?;
                        current.revision = r.revision;
                        confirmed
                    }
                };
                Ok(Some(confirmed))
            };
            let acknowledged = command_policy::after_confirmation(persist, |confirmed| async {
                match confirmed {
                    Some(confirmed) => acknowledge(queue.as_ref(), confirmed).await.map(Some),
                    None => Ok(None),
                }
            })
            .await?;
            let Some(revision) = acknowledged else {
                pending = queue.receive().await?;
                continue;
            };
            prune_through = revision;
            activity.send_modify(|progress| {
                progress.revision = current.revision;
                progress.confirmed = Some(prune_through);
            });
            pending = queue.receive().await?;
        }
        let (tx, rx) = mpsc::channel(capacity.get());
        let (status, progress) = watch::channel(Ok(current.revision));
        let events = journal.0.events.clone();
        tokio::spawn(run::<A>(
            journal,
            queue.clone(),
            policy,
            activity,
            rx,
            status,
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
                Ok(confirmed) if command_policy::flush_complete(confirmed, through) => {
                    return Ok(())
                }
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

async fn acknowledge(
    queue: &dyn WriteQueue,
    confirmed: ConfirmedDelivery<&Delivery>,
) -> StoreResult<i64> {
    let result = queue
        .acknowledge(command_policy::delivery_for_ack(&confirmed))
        .await;
    Ok(command_policy::finish_ack(confirmed, result)?
        .record
        .revision)
}

async fn append<'a, A: Aggregate>(
    journal: &Journal,
    expected: i64,
    delivery: &'a Delivery,
    policy: CheckpointPolicy,
    confirmed: i64,
) -> StoreResult<ConfirmedDelivery<&'a Delivery>> {
    let record = &delivery.record;
    if command_policy::next_revision(expected) != Some(record.revision) {
        return Err("queued event revision gap".into());
    }
    let append = || journal.0.events.append(expected, &record.payload);
    let appended = match append().await {
        Err(err) => {
            let Some(full) = err.downcast_ref::<crate::RedisStreamFull>() else {
                return Err(err);
            };
            // Keep room for one new entry. The fixed endpoint cannot move
            // with new writes, and a lower configured cap can require several batches.
            let Some(through) =
                command_policy::capacity_cleanup_limit(expected, full.max_entries, confirmed)
                    .filter(|_| policy.prune)
            else {
                return Err(err);
            };
            let (checkpoint, mut more) = journal
                .checkpoint_through::<A>(policy, Some(through))
                .await?;
            let through = command_policy::prune_through(&checkpoint);
            let mut previous_first = 0;
            while more {
                let page = journal.0.events.read(0, through).await?;
                let Some(first) = page.first() else { break };
                if first.revision <= previous_first {
                    return Err("capacity cleanup made no progress".into());
                }
                previous_first = first.revision;
                more = journal
                    .prune_checkpoint(&checkpoint, policy.prune_batch)
                    .await?;
            }
            append().await?
        }
        Ok(applied) => applied,
    };
    command_policy::confirm_delivery(delivery, appended)
        .ok_or_else(|| "write-behind stream has a competing writer".into())
}

async fn run<A: Aggregate + Send + Sync>(
    journal: Journal,
    queue: Arc<dyn WriteQueue>,
    policy: CheckpointPolicy,
    activity: watch::Sender<CheckpointProgress>,
    mut rx: mpsc::Receiver<()>,
    status: watch::Sender<Result<i64, String>>,
) {
    while rx.recv().await.is_some() {
        let progress = *activity.borrow();
        let result: StoreResult<i64> = async {
            let delivery = queue
                .receive()
                .await?
                .ok_or("accepted queue record missing")?;
            let persist = append::<A>(
                &journal,
                progress.revision,
                &delivery,
                policy,
                progress.confirmed.unwrap_or(0),
            );
            command_policy::after_confirmation(persist, |confirmed| {
                acknowledge(queue.as_ref(), confirmed)
            })
            .await
        }
        .await;
        match result {
            Ok(next) => {
                activity.send_modify(|progress| {
                    progress.revision = next;
                    progress.confirmed = Some(next);
                });
                let _ = status.send_replace(Ok(next));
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
    current: Option<Versioned<A>>,
}
impl<A: Aggregate> Local<A> {
    pub(crate) fn new(current: Versioned<A>) -> Self {
        Self {
            current: Some(current),
        }
    }
    fn current(&self) -> StoreResult<&Versioned<A>> {
        self.current
            .as_ref()
            .ok_or_else(|| "local state requires reopening".into())
    }
    pub(crate) fn revision(&self) -> StoreResult<i64> {
        Ok(self.current()?.revision)
    }
    pub(crate) async fn execute<E>(
        &mut self,
        writer: Option<&Writer>,
        decide: impl Fn(&A) -> Result<A::Event, E>,
    ) -> Result<i64, crate::CommandError<E>> {
        use crate::CommandError::{Rejected, Unavailable};
        let current = self.current().map_err(Unavailable)?;
        let revision = command_policy::next_revision(current.revision)
            .ok_or_else(|| Unavailable("stream exhausted".into()))?;
        let slot = match writer {
            Some(writer) => Some((writer, writer.reserve().map_err(Unavailable)?)),
            None => None,
        };
        let event = decide(&current.state).map_err(Rejected)?;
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
        let mut staged = command_policy::stage_local(&mut self.current, revision)
            .ok_or_else(|| Unavailable("local state requires reopening".into()))?;
        staged.state.apply(event).map_err(Unavailable)?;
        if let Some((queue, permit, record)) = pending {
            queue.enqueue(record).await.map_err(Unavailable)?;
            permit.send(());
        }
        self.current = Some(staged);
        Ok(revision)
    }
}
