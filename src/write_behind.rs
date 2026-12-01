//! One bounded FIFO writer per stream owner.
use crate::{Aggregate, Journal, Record, StoreResult, Versioned};
use std::num::NonZeroUsize;
use tokio::sync::{mpsc, watch};

pub(crate) struct Writer {
    tx: mpsc::Sender<Record>,
    progress: watch::Receiver<Result<i64, String>>,
}

impl Writer {
    pub(crate) fn start(
        journal: Journal,
        revision: i64,
        capacity: NonZeroUsize,
        activity: watch::Sender<()>,
    ) -> StoreResult<Self> {
        if capacity.get() > tokio::sync::Semaphore::MAX_PERMITS {
            return Err("write queue too large".into());
        }
        let (tx, mut rx) = mpsc::channel::<Record>(capacity.get());
        let (status, progress) = watch::channel(Ok(revision));
        tokio::spawn(async move {
            while let Some(record) = rx.recv().await {
                let result = journal
                    .0
                    .events
                    .append(record.revision - 1, &record.payload)
                    .await;
                let error = match result {
                    Ok(true) => {
                        let _ = status.send_replace(Ok(record.revision));
                        activity.send_replace(());
                        continue;
                    }
                    Ok(false) => "write-behind stream has a competing writer".to_owned(),
                    Err(error) => format!("write-behind append was not confirmed: {error}"),
                };
                let _ = status.send_replace(Err(error));
                break;
            }
        });
        Ok(Self { tx, progress })
    }

    pub(crate) fn reserve(&self) -> StoreResult<mpsc::Permit<'_, Record>> {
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
    pub(crate) fn revision(&self) -> i64 {
        self.current.revision
    }
    pub(crate) fn execute<E>(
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
        let permit = writer
            .map(Writer::reserve)
            .transpose()
            .map_err(Unavailable)?;
        let event = decide(&self.current.state).map_err(Rejected)?;
        let pending = match permit {
            Some(permit) => Some((
                permit,
                Record {
                    revision,
                    payload: serde_json::to_string(&event).map_err(|e| Unavailable(e.into()))?,
                },
            )),
            None => None,
        };
        if let Err(error) = self.current.state.apply(event) {
            self.poisoned = true;
            return Err(Unavailable(error));
        }
        if let Some((permit, record)) = pending {
            permit.send(record);
        }
        self.current.revision = revision;
        Ok(revision)
    }
}
