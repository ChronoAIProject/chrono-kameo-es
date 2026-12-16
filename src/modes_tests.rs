use crate::*;
use std::{
    cell::Cell,
    collections::HashMap,
    num::NonZeroUsize,
    sync::{
        atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering},
        Mutex,
    },
};
use tokio::sync::Semaphore;

#[derive(Default, Serialize, Deserialize)]
struct Counter(i64);
impl Aggregate for Counter {
    type Event = i64;
    fn apply(&mut self, delta: i64) -> StoreResult<()> {
        self.0 += delta;
        if delta < 0 {
            return Err("invalid increment".into());
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
enum EventCall {
    Head,
    Append(i64),
    Read(i64, i64),
}

struct Gate {
    log: Mutex<Vec<Record>>,
    head_calls: AtomicUsize,
    entered: Semaphore,
    permit: Semaphore,
    lose_next_confirmation: AtomicBool,
    calls: Mutex<Vec<EventCall>>,
    fail_head: AtomicBool,
    fail_read: AtomicBool,
    reject_validation: AtomicBool,
    max_entries: AtomicUsize,
    pruned_through: AtomicI64,
    pruned: Semaphore,
}

impl Gate {
    fn calls(&self) -> Vec<EventCall> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }
}

#[async_trait]
impl EventStore for Gate {
    async fn head(&self) -> StoreResult<i64> {
        self.head_calls.fetch_add(1, Ordering::Relaxed);
        self.calls.lock().unwrap().push(EventCall::Head);
        if self.fail_head.load(Ordering::Relaxed) {
            return Err("cannot read event head".into());
        }
        Ok(self.log.lock().unwrap().len() as i64)
    }
    async fn append(&self, expected: i64, value: &str) -> StoreResult<bool> {
        self.calls.lock().unwrap().push(EventCall::Append(expected));
        self.entered.add_permits(1);
        self.permit.acquire().await.map_err(|_| "offline")?.forget();
        let mut log = self.log.lock().unwrap();
        if expected != log.len() as i64 {
            return Ok(false);
        }
        let limit = self.max_entries.load(Ordering::Relaxed);
        if limit > 0 && log.len() - self.pruned_through.load(Ordering::Relaxed) as usize >= limit {
            return Err(RedisStreamFull {
                max_entries: limit as u32,
            }
            .into());
        }
        log.push(Record {
            revision: expected + 1,
            payload: value.into(),
        });
        if self.lose_next_confirmation.swap(false, Ordering::Relaxed) {
            return Err("lost append confirmation".into());
        }
        Ok(true)
    }
    fn validate_payload(&self, _payload: &str) -> StoreResult<()> {
        if self.reject_validation.load(Ordering::Relaxed) {
            return Err("payload rejected before queue admission".into());
        }
        Ok(())
    }
    async fn read(&self, after: i64, through: i64) -> StoreResult<Vec<Record>> {
        self.calls
            .lock()
            .unwrap()
            .push(EventCall::Read(after, through));
        if self.fail_read.load(Ordering::Relaxed) {
            return Err("cannot read event page".into());
        }
        let after = after.max(self.pruned_through.load(Ordering::Relaxed));
        Ok(self
            .log
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.revision > after && r.revision <= through)
            .cloned()
            .collect())
    }
    async fn read_for_replay(&self, after: i64, through: i64) -> StoreResult<Vec<Record>> {
        // Appended records in this store are immediately durable.
        self.read(after, through).await
    }
    async fn prune(&self, through: i64) -> StoreResult<bool> {
        self.pruned_through.fetch_max(through, Ordering::Relaxed);
        self.pruned.add_permits(1);
        Ok(false)
    }
}
#[derive(Default)]
struct Snapshots(Mutex<Option<Record>>);
#[async_trait]
impl StateStore for Snapshots {
    async fn load(&self) -> StoreResult<Option<Record>> {
        Ok(self.0.lock().unwrap().clone())
    }
    async fn save(&self, snapshot: &Record) -> StoreResult<()> {
        *self.0.lock().unwrap() = Some(snapshot.clone());
        Ok(())
    }
}
fn setup() -> (Arc<Gate>, Journal) {
    let gate = Arc::new(Gate {
        log: Mutex::default(),
        head_calls: AtomicUsize::new(0),
        entered: Semaphore::new(0),
        permit: Semaphore::new(0),
        lose_next_confirmation: AtomicBool::new(false),
        calls: Mutex::default(),
        fail_head: AtomicBool::new(false),
        fail_read: AtomicBool::new(false),
        reject_validation: AtomicBool::new(false),
        max_entries: AtomicUsize::new(0),
        pruned_through: AtomicI64::new(0),
        pruned: Semaphore::new(0),
    });
    (
        gate.clone(),
        Journal(Stores {
            events: gate,
            states: Arc::new(Snapshots::default()),
        }),
    )
}

#[tokio::test]
async fn durable_commit_discards_a_fold_that_mutated_before_failing() {
    let (gate, journal) = setup();
    gate.permit.add_permits(3);
    let mut current = Versioned::<Counter>::default();
    assert!(journal.commit(&mut current, 4).await.unwrap());
    assert_eq!(gate.head_calls.load(Ordering::Relaxed), 0);
    assert_eq!(gate.entered.available_permits(), 1);
    assert_eq!(
        journal
            .commit(&mut current, -1)
            .await
            .unwrap_err()
            .to_string(),
        "invalid increment"
    );
    assert_eq!(gate.head().await.unwrap(), 1);
    assert_eq!(gate.head_calls.load(Ordering::Relaxed), 2);
    assert_eq!((current.revision, current.state.0), (1, 4));
    assert_eq!(gate.entered.available_permits(), 1);
    assert!(journal.commit(&mut current, 2).await.unwrap());
    let (restored, _) = journal.restore::<Counter>().await.unwrap();
    assert_eq!((restored.revision, restored.state.0), (2, 6));
}

#[tokio::test]
async fn durable_entity_accepts_a_valid_command_after_a_failed_fold() {
    let (gate, journal) = setup();
    gate.permit.add_permits(3);
    let mut entity = Entity::<Counter>::open(journal.clone(), false);
    assert_eq!(entity.execute(|_| Ok::<_, ()>(4)).await.unwrap(), 1);
    let error = entity.execute(|_| Ok::<_, ()>(-1)).await.unwrap_err();
    assert!(
        matches!(error, CommandError::Unavailable(err) if err.to_string() == "invalid increment")
    );
    assert_eq!(gate.head().await.unwrap(), 1);
    assert_eq!(gate.entered.available_permits(), 1);
    assert_eq!(
        entity
            .execute(|state| {
                assert_eq!(state.0, 4);
                Ok::<_, ()>(2)
            })
            .await
            .unwrap(),
        2
    );
    let (restored, _) = journal.restore::<Counter>().await.unwrap();
    assert_eq!((restored.revision, restored.state.0), (2, 6));
}

#[tokio::test]
async fn durable_conflicts_leave_direct_state_unchanged_and_retry_entity_decisions() {
    let (gate, journal) = setup();
    gate.permit.add_permits(5);
    let mut stale = Versioned::<Counter>::default();
    let mut entity = Entity::<Counter>::open(journal.clone(), false);
    assert_eq!(entity.execute(|_| Ok::<_, ()>(2)).await.unwrap(), 1);
    assert!(!journal.commit(&mut stale, 10).await.unwrap());
    assert_eq!((stale.revision, stale.state.0), (0, 0));

    let mut winner = journal.restore::<Counter>().await.unwrap().0;
    assert!(journal.commit(&mut winner, 3).await.unwrap());
    let observed = Mutex::new(Vec::new());
    let revision = entity
        .execute(|state| {
            observed.lock().unwrap().push(state.0);
            Ok::<_, ()>(state.0)
        })
        .await
        .unwrap();
    assert_eq!(observed.into_inner().unwrap(), [2, 5]);
    assert_eq!(revision, 3);
    assert_eq!(journal.restore::<Counter>().await.unwrap().0.state.0, 10);
}

#[tokio::test]
async fn durable_conflict_retries_a_fold_that_failed_on_stale_state() {
    let (gate, journal) = setup();
    gate.permit.add_permits(4);
    let mut entity = Entity::<Counter>::open(journal.clone(), false);
    assert_eq!(entity.execute(|_| Ok::<_, ()>(2)).await.unwrap(), 1);
    let mut winner = journal.restore::<Counter>().await.unwrap().0;
    assert!(journal.commit(&mut winner, 3).await.unwrap());
    let observed = Mutex::new(Vec::new());
    let revision = entity
        .execute(|state| {
            observed.lock().unwrap().push(state.0);
            Ok::<_, ()>(state.0 - 3)
        })
        .await
        .unwrap();
    assert_eq!(observed.into_inner().unwrap(), [2, 5]);
    assert_eq!(revision, 3);
    assert_eq!(journal.restore::<Counter>().await.unwrap().0.state.0, 7);
}

#[tokio::test]
async fn durable_ambiguous_append_leaves_direct_state_and_reloads_entity() {
    let (gate, journal) = setup();
    gate.permit.add_permits(5);
    let mut current = Versioned::<Counter>::default();
    gate.lose_next_confirmation.store(true, Ordering::Relaxed);
    assert_eq!(
        journal
            .commit(&mut current, 4)
            .await
            .unwrap_err()
            .to_string(),
        "lost append confirmation"
    );
    assert_eq!((current.revision, current.state.0), (0, 0));
    assert_eq!(gate.head().await.unwrap(), 1);

    let mut entity = Entity::<Counter>::open(journal.clone(), false);
    gate.lose_next_confirmation.store(true, Ordering::Relaxed);
    let error = entity.execute(|_| Ok::<_, ()>(2)).await.unwrap_err();
    assert!(
        matches!(error, CommandError::Unavailable(err) if err.to_string() == "lost append confirmation")
    );
    assert_eq!(gate.head().await.unwrap(), 2);
    assert!(gate.append(2, "3").await.unwrap());
    assert_eq!(
        entity
            .execute(|state| {
                assert_eq!(state.0, 9);
                Ok::<_, ()>(1)
            })
            .await
            .unwrap(),
        4
    );
    let (restored, _) = journal.restore::<Counter>().await.unwrap();
    assert_eq!((restored.revision, restored.state.0), (4, 10));
}

#[tokio::test]
async fn durable_replay_identifies_and_preserves_a_legacy_bad_record() {
    const STREAM: &str = "counter/legacy";

    let (gate, journal) = setup();
    let (_, healthy) = setup();
    // Applications supply the stream identity when opening the journal.
    let journals = HashMap::from([(STREAM, journal), ("counter/healthy", healthy)]);
    let journal = &journals[STREAM];
    gate.permit.add_permits(3);
    for (expected, payload) in ["4", "-1", "3"].into_iter().enumerate() {
        assert!(gate.append(expected as i64, payload).await.unwrap());
    }
    let original = gate.read(0, 3).await.unwrap();

    let mut entity = Entity::<Counter>::open(journal.clone(), true);
    let error = entity
        .execute::<()>(|_| panic!("decision ran after replay failed"))
        .await
        .unwrap_err();
    let cause = std::error::Error::source(&error).unwrap();
    let failure = cause.downcast_ref::<ReplayError>().unwrap();
    assert_eq!(failure.revision, 2);
    assert_eq!(
        failure.to_string(),
        "cannot replay event at revision 2: invalid increment"
    );
    assert_eq!(
        std::error::Error::source(failure).unwrap().to_string(),
        "invalid increment"
    );
    assert_eq!(
        gate.read(failure.revision - 1, failure.revision)
            .await
            .unwrap(),
        [original[1].clone()]
    );
    assert_eq!(original[1].payload, "-1");
    assert_eq!(
        journal
            .checkpoint::<Counter>(true)
            .await
            .unwrap_err()
            .to_string(),
        failure.to_string()
    );
    assert_eq!(
        journals["counter/healthy"]
            .restore::<Counter>()
            .await
            .unwrap()
            .0
            .revision,
        0
    );
    assert_eq!(gate.head().await.unwrap(), 3);
    assert_eq!(gate.read(0, 3).await.unwrap(), original);

    #[derive(Default, Serialize, Deserialize)]
    struct RepairedCounter(i64);
    impl Aggregate for RepairedCounter {
        type Event = i64;
        fn apply(&mut self, delta: i64) -> StoreResult<()> {
            // The domain has verified that the historical invalid increment had no effect.
            self.0 += delta.max(0);
            Ok(())
        }
    }

    let (recovery, copy) = setup();
    recovery.permit.add_permits(original.len());
    for record in &original {
        assert!(recovery
            .append(record.revision - 1, &record.payload)
            .await
            .unwrap());
    }
    let restored = copy.restore::<RepairedCounter>().await.unwrap().0;
    assert_eq!((restored.revision, restored.state.0), (3, 7));
    assert_eq!(recovery.read(0, 3).await.unwrap(), original);
    assert_eq!(gate.read(0, 3).await.unwrap(), original);
}

#[tokio::test]
async fn durable_replica_reconsiders_rejection_after_another_commit() {
    use EventCall::{Append, Head, Read};
    let (gate, journal) = setup();
    let mut a = Entity::<Counter>::open(journal.clone(), false);
    let mut b = Entity::<Counter>::open(journal, false);
    gate.permit.add_permits(3);
    assert_eq!(a.execute(|_| Ok::<_, ()>(0)).await.unwrap(), 1);
    assert_eq!(b.execute(|_| Ok::<_, ()>(1)).await.unwrap(), 2);
    gate.calls();

    let result = a
        .execute(|counter| {
            if counter.0 == 1 {
                Ok(2)
            } else {
                Err("requires count 1")
            }
        })
        .await;
    assert!(matches!(result, Ok(3)), "{result:?}");
    assert_eq!(gate.calls(), [Head, Read(1, 2), Append(2)]);
    assert_eq!(gate.head().await.unwrap(), 3);
}

#[tokio::test]
async fn durable_warm_commands_use_one_store_call_on_either_stable_path() {
    let (gate, journal) = setup();
    let mut entity = Entity::<Counter>::open(journal, false);
    gate.permit.add_permits(2);
    assert_eq!(entity.execute(|_| Ok::<_, ()>(3)).await.unwrap(), 1);
    gate.calls();

    assert_eq!(entity.execute(|_| Ok::<_, ()>(1)).await.unwrap(), 2);
    assert_eq!(gate.calls(), [EventCall::Append(1)]);

    let result = entity
        .execute(|counter| {
            assert_eq!(counter.0, 4);
            Err("requires count 0")
        })
        .await;
    assert!(matches!(
        result,
        Err(CommandError::Rejected("requires count 0"))
    ));
    assert_eq!(gate.calls(), [EventCall::Head]);
}

#[tokio::test]
async fn durable_rejection_propagates_store_errors() {
    for (fail_head, expected) in [
        (true, "cannot read event head"),
        (false, "cannot read event page"),
    ] {
        let (gate, journal) = setup();
        let mut a = Entity::<Counter>::open(journal.clone(), false);
        let mut b = Entity::<Counter>::open(journal, false);
        gate.permit.add_permits(2);
        assert_eq!(a.execute(|_| Ok::<_, ()>(0)).await.unwrap(), 1);
        assert_eq!(b.execute(|_| Ok::<_, ()>(1)).await.unwrap(), 2);
        gate.fail_head.store(fail_head, Ordering::Relaxed);
        gate.fail_read.store(!fail_head, Ordering::Relaxed);

        let result = a.execute(|_| Err("no claim")).await;
        assert!(
            matches!(result, Err(CommandError::Unavailable(error)) if error.to_string() == expected)
        );
    }
}

#[tokio::test]
async fn durable_commands_bound_retries_when_every_decision_loses_to_a_writer() {
    use EventCall::{Append, Head, Read};
    for accept in [false, true] {
        let (gate, journal) = setup();
        let mut entity = Entity::<Counter>::open(journal, false);
        gate.permit.add_permits(9);
        assert_eq!(entity.execute(|_| Ok::<_, ()>(0)).await.unwrap(), 1);
        gate.calls();
        let decisions = Cell::new(0);

        let result = entity
            .execute(|counter| {
                let decision = decisions.get() + 1;
                assert!(decision <= 8, "too many decisions under contention");
                assert_eq!(counter.0, decision - 1);
                decisions.set(decision);
                // Interleave a competing commit before the append or head check.
                gate.log.lock().unwrap().push(Record {
                    revision: decision + 1,
                    payload: "1".into(),
                });
                if accept {
                    Ok(10)
                } else {
                    Err("stale rejection")
                }
            })
            .await;
        assert!(
            matches!(result, Err(CommandError::Unavailable(error)) if error.to_string() == "stream contention")
        );
        assert_eq!(decisions.get(), 8);
        let mut expected = Vec::new();
        for revision in 1..=8 {
            if accept {
                expected.push(Append(revision));
            }
            expected.extend([Head, Read(revision, revision + 1)]);
        }
        assert_eq!(gate.calls(), expected);
        assert_eq!(gate.head().await.unwrap(), 9);
    }
}

#[tokio::test]
async fn volatile_state_uses_no_store_and_starts_empty() {
    let mut e = Entity::<Counter>::memory();
    assert_eq!(e.execute(|_| Ok::<_, ()>(4)).await.unwrap(), 1);
    e.execute(|s| {
        assert_eq!(s.0, 4);
        Ok::<_, ()>(2)
    })
    .await
    .unwrap();
    drop(e);
    Entity::<Counter>::memory()
        .execute(|s| {
            assert_eq!(s.0, 0);
            Ok::<_, ()>(1)
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn projection_cannot_confirm_a_revision_still_in_the_write_queue() -> StoreResult<()> {
    #[derive(Default)]
    struct View(Mutex<Vec<(i64, serde_json::Value)>>);
    #[async_trait]
    impl projection::ProjectionStore for View {
        async fn put(&self, _: &str, revision: i64, fields: serde_json::Value) -> StoreResult<()> {
            self.0.lock().unwrap().push((revision, fields));
            Ok(())
        }
    }
    let (gate, journal) = setup();
    let view = View::default();
    let mut owner =
        Entity::<Counter>::write_behind(journal.clone(), NonZeroUsize::MIN, false).await?;
    let rev = owner.execute(|_| Ok::<_, ()>(3)).await?;
    gate.entered.acquire().await?.forget();
    let select = |c: &Counter| serde_json::json!({"count": c.0});
    assert_eq!(journal.project::<Counter>(&view, "one", select).await?, 0);
    assert!(journal
        .project_at_least::<Counter>(&view, "one", rev, select)
        .await
        .is_err());
    gate.permit.add_permits(1);
    owner.flush().await?;
    for invalid in [-1, rev + 1] {
        assert!(journal
            .project_at_least::<Counter>(&view, "one", invalid, select)
            .await
            .is_err());
    }
    assert_eq!(
        journal
            .project_at_least::<Counter>(&view, "one", rev, select)
            .await?,
        rev
    );
    assert_eq!(
        *view.0.lock().unwrap(),
        [(rev, serde_json::json!({"count":3}))]
    );
    Ok(())
}

#[tokio::test]
async fn buffered_commands_ack_before_disk_and_reject_overflow_before_applying() {
    let (gate, journal) = setup();
    let mut e = Entity::<Counter>::write_behind(journal.clone(), NonZeroUsize::MIN, false)
        .await
        .unwrap();
    assert_eq!(e.execute(|_| Ok::<_, ()>(3)).await.unwrap(), 1);
    gate.entered.acquire().await.unwrap().forget();
    assert_eq!(gate.head().await.unwrap(), 0);
    assert_eq!(
        e.execute(|s| {
            assert_eq!(s.0, 3);
            Ok::<_, ()>(5)
        })
        .await
        .unwrap(),
        2
    );
    assert!(e.execute(|_| Ok::<_, ()>(99)).await.is_err());
    gate.permit.add_permits(2);
    e.flush().await.unwrap();
    let (state, _) = journal.restore::<Counter>().await.unwrap();
    assert_eq!((state.revision, state.state.0), (2, 8));
    gate.permit.add_permits(1);
    assert_eq!(
        e.execute(|s| {
            assert_eq!(s.0, 8);
            Ok::<_, ()>(1)
        })
        .await
        .unwrap(),
        3
    );
    e.flush().await.unwrap();
}

#[tokio::test]
async fn write_behind_rejects_store_invalid_payload_before_admission() {
    let (gate, journal) = setup();
    gate.reject_validation.store(true, Ordering::Relaxed);
    let mut entity = Entity::<Counter>::write_behind(journal.clone(), NonZeroUsize::MIN, false)
        .await
        .unwrap();
    assert!(entity.execute(|_| Ok::<_, ()>(1)).await.is_err());
    assert_eq!(gate.head().await.unwrap(), 0);
    gate.reject_validation.store(false, Ordering::Relaxed);
    gate.permit.add_permits(1);
    assert_eq!(
        entity
            .execute(|state| {
                assert_eq!(state.0, 0);
                Ok::<_, ()>(3)
            })
            .await
            .unwrap(),
        1
    );
    entity.flush().await.unwrap();
    assert_eq!(journal.restore::<Counter>().await.unwrap().0.state.0, 3);
}

#[tokio::test]
async fn buffered_writers_stop_on_conflict_or_unknown_storage_outcome() {
    for conflict in [false, true] {
        let (gate, journal) = setup();
        let mut e = Entity::<Counter>::write_behind(journal.clone(), NonZeroUsize::MIN, false)
            .await
            .unwrap();
        e.execute(|_| Ok::<_, ()>(9)).await.unwrap();
        gate.entered.acquire().await.unwrap().forget();
        if conflict {
            gate.log.lock().unwrap().push(Record {
                revision: 1,
                payload: "2".into(),
            });
            gate.permit.add_permits(1);
        } else {
            gate.permit.close();
        }
        assert!(e.flush().await.is_err());
        assert!(e.execute(|_| Ok::<_, ()>(4)).await.is_err());
        assert_eq!(
            journal.restore::<Counter>().await.unwrap().0.state.0,
            if conflict { 2 } else { 0 }
        );
    }
}

#[tokio::test]
async fn recovery_keeps_an_unreplayable_delivery_out_of_the_journal() -> StoreResult<()> {
    use crate::queue::{MemoryQueue, WriteQueue};
    let (gate, journal) = setup();
    let queue = Arc::new(MemoryQueue::new(NonZeroUsize::MIN));
    queue
        .enqueue(Record {
            revision: 1,
            payload: "-1".into(),
        })
        .await?;
    let pending = queue.receive().await?;
    gate.permit.add_permits(1);
    let error = Entity::<Counter>::write_behind_with_queue(
        journal.clone(),
        NonZeroUsize::MIN,
        false,
        queue.clone(),
    )
    .await
    .err()
    .ok_or("invalid queued increment was accepted")?;
    assert_eq!(error.to_string(), "invalid increment");
    assert_eq!(gate.head().await?, 0);
    assert_eq!(journal.restore::<Counter>().await?.0.state.0, 0);
    assert_eq!(queue.receive().await?, pending);
    Ok(())
}

#[tokio::test]
async fn reopened_queue_recovers_both_sides_of_the_ack_boundary() {
    use crate::queue::{MemoryQueue, WriteQueue};
    let (gate, journal) = setup();
    let queue = Arc::new(MemoryQueue::new(NonZeroUsize::new(2).unwrap()));
    let first = Record {
        revision: 1,
        payload: "2".into(),
    };
    gate.log.lock().unwrap().push(first.clone());
    queue.enqueue(first).await.unwrap();
    queue
        .enqueue(Record {
            revision: 2,
            payload: "3".into(),
        })
        .await
        .unwrap();
    gate.permit.add_permits(1);
    let mut owner = Entity::<Counter>::write_behind_with_queue(
        journal.clone(),
        NonZeroUsize::MIN,
        false,
        queue.clone(),
    )
    .await
    .unwrap();
    assert!(queue.receive().await.unwrap().is_none());
    gate.permit.add_permits(1);
    owner
        .execute(|s| {
            assert_eq!(s.0, 5);
            Ok::<_, ()>(4)
        })
        .await
        .unwrap();
    owner.flush().await.unwrap();
    assert_eq!(journal.restore::<Counter>().await.unwrap().0.state.0, 9);
}

#[tokio::test]
async fn write_behind_idle_preserves_a_head_without_queue_acknowledgement() -> StoreResult<()> {
    use crate::queue::{MemoryQueue, WriteQueue};

    let (gate, journal) = setup();
    let mut current = Versioned::<Counter>::default();
    gate.permit.add_permits(2);
    assert!(journal.commit(&mut current, 7).await?);
    assert!(journal.commit(&mut current, 8).await?);
    let head = Record {
        revision: 2,
        payload: "8".into(),
    };

    // An owner that opens an empty queue retains the journal head until it
    // has acknowledged a receipt.
    let policy = CheckpointPolicy::new(
        true,
        std::time::Duration::from_millis(20),
        None,
        NonZeroUsize::MIN,
    )?;
    let idle =
        Entity::<Counter>::write_behind_with_policy(journal.clone(), NonZeroUsize::MIN, policy)
            .await?;
    tokio::time::timeout(std::time::Duration::from_secs(2), gate.pruned.acquire())
        .await??
        .forget();
    drop(idle);
    assert_eq!(journal.0.states.load().await?.unwrap().revision, 2);
    assert_eq!(gate.read(0, 2).await?, std::slice::from_ref(&head));

    let mismatched = Arc::new(MemoryQueue::new(NonZeroUsize::MIN));
    mismatched
        .enqueue(Record {
            payload: "99".into(),
            ..head.clone()
        })
        .await?;
    let pending = mismatched.receive().await?;
    let error = Entity::<Counter>::write_behind_with_queue(
        journal.clone(),
        NonZeroUsize::MIN,
        true,
        mismatched.clone(),
    )
    .await
    .err()
    .ok_or("mismatched redelivery accepted")?;
    assert_eq!(
        error.to_string(),
        "redelivery does not match a confirmed event"
    );
    assert_eq!(mismatched.receive().await?, pending);

    // The promoted replica can still hold the original, already appended delivery.
    let promoted = Arc::new(MemoryQueue::new(NonZeroUsize::MIN));
    promoted.enqueue(head).await?;
    let recovered = Entity::<Counter>::write_behind_with_queue_and_policy(
        journal.clone(),
        NonZeroUsize::MIN,
        policy,
        promoted.clone(),
    )
    .await?;
    recovered.flush().await?;
    assert!(promoted.receive().await?.is_none());
    tokio::time::timeout(std::time::Duration::from_secs(2), gate.pruned.acquire())
        .await??
        .forget();
    assert!(gate.read(0, 2).await?.is_empty());
    let restored = journal.restore::<Counter>().await?.0;
    assert_eq!((restored.revision, restored.state.0), (2, 15));
    Ok(())
}

#[tokio::test]
async fn ambiguous_queue_admission_stops_commands_and_flush_until_reopen() {
    use crate::queue::{Delivery, MemoryQueue, WriteQueue};
    struct LostReply(Arc<MemoryQueue>);
    #[async_trait]
    impl WriteQueue for LostReply {
        async fn enqueue(&self, record: Record) -> StoreResult<()> {
            self.0.enqueue(record).await?;
            Err("lost broker reply".into())
        }
        async fn receive(&self) -> StoreResult<Option<Delivery>> {
            self.0.receive().await
        }
        async fn acknowledge(&self, delivery: &Delivery) -> StoreResult<()> {
            self.0.acknowledge(delivery).await
        }
    }
    let (gate, journal) = setup();
    let queue = Arc::new(MemoryQueue::new(NonZeroUsize::MIN));
    let mut owner = Entity::<Counter>::write_behind_with_queue(
        journal.clone(),
        NonZeroUsize::MIN,
        true,
        Arc::new(LostReply(queue.clone())),
    )
    .await
    .unwrap();
    assert!(owner.execute(|_| Ok::<_, ()>(4)).await.is_err());
    assert!(owner
        .execute::<()>(|_| panic!("poisoned owner ran a decision"))
        .await
        .is_err());
    assert!(owner.flush().await.is_err());
    drop(owner);
    gate.permit.add_permits(1);
    let recovered =
        Entity::<Counter>::write_behind_with_queue(journal.clone(), NonZeroUsize::MIN, true, queue)
            .await
            .unwrap();
    recovered.flush().await.unwrap();
    assert_eq!(journal.restore::<Counter>().await.unwrap().0.state.0, 4);
}

#[tokio::test]
async fn checkpoint_threshold_counts_recovered_events_from_the_last_snapshot() -> StoreResult<()> {
    use std::time::Duration;
    let idle = Duration::from_secs(3600);
    let batch = NonZeroUsize::MIN;
    assert!(CheckpointPolicy::new(true, Duration::ZERO, None, batch).is_err());
    let policy = CheckpointPolicy::new(true, idle, NonZeroUsize::new(3), batch)?;
    for buffered in [false, true] {
        let (gate, journal) = setup();
        let mut current = Versioned::<Counter>::default();
        gate.permit.add_permits(8);
        for _ in 0..5 {
            assert!(journal.commit(&mut current, 1).await?);
        }
        journal.checkpoint::<Counter>(false).await?;
        assert!(journal.commit(&mut current, 1).await?);
        let mut entity = if buffered {
            Entity::write_behind_with_policy(journal.clone(), batch, policy).await?
        } else {
            Entity::open_with_policy(journal.clone(), policy)
        };
        assert_eq!(
            entity.execute(|_: &Counter| Ok::<_, ()>(1)).await.unwrap(),
            7
        );
        entity.flush().await?;
        tokio::task::yield_now().await;
        assert_eq!(journal.0.states.load().await?.unwrap().revision, 5);
        assert_eq!(entity.execute(|_| Ok::<_, ()>(1)).await.unwrap(), 8);
        entity.flush().await?;
        // The one-hour idle timer cannot have expired. Eight distinct trims
        // prove that work continued after the first one-entry batch.
        tokio::time::timeout(Duration::from_secs(2), gate.pruned.acquire_many(8))
            .await??
            .forget();
        let (state, snapshot) = journal.restore::<Counter>().await?;
        assert_eq!((state.state.0, state.revision, snapshot), (8, 8, 8));
        assert!(gate.read(0, 8).await?.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn full_stream_recovers_queued_events_after_snapshot_failure() -> StoreResult<()> {
    use crate::queue::{MemoryQueue, WriteQueue};
    struct OfflineSnapshots;
    #[async_trait]
    impl StateStore for OfflineSnapshots {
        async fn load(&self) -> StoreResult<Option<Record>> {
            Ok(None)
        }
        async fn save(&self, _: &Record) -> StoreResult<()> {
            Err("snapshot store offline".into())
        }
    }

    let (gate, journal) = setup();

    gate.permit.add_permits(8);
    let mut current = Versioned::<Counter>::default();
    for amount in [1, 2, 3, 4, 5] {
        assert!(journal.commit(&mut current, amount).await?);
    }
    // The cap is lowered on a populated stream. Several batches must drain
    // before recovery can append the next waiting delivery.
    gate.max_entries.store(2, Ordering::Relaxed);
    let queue = Arc::new(MemoryQueue::new(NonZeroUsize::MIN));
    let offline = Journal(Stores {
        events: gate.clone(),
        states: Arc::new(OfflineSnapshots),
    });
    let policy = CheckpointPolicy::new(
        true,
        std::time::Duration::from_secs(3600),
        None,
        NonZeroUsize::MIN,
    )?;
    let mut owner = Entity::<Counter>::write_behind_with_queue_and_policy(
        offline,
        NonZeroUsize::MIN,
        policy,
        queue.clone(),
    )
    .await?;
    assert_eq!(owner.execute(|_| Ok::<_, ()>(7)).await.unwrap(), 6);
    assert_eq!(
        owner.flush().await.unwrap_err().to_string(),
        "snapshot store offline"
    );
    assert_eq!(gate.read(0, 6).await?.len(), 5);
    assert_eq!(queue.receive().await?.unwrap().record.revision, 6);
    drop(owner);
    let reopened = Entity::<Counter>::write_behind_with_queue_and_policy(
        journal.clone(),
        NonZeroUsize::MIN,
        policy,
        queue.clone(),
    )
    .await?;
    reopened.flush().await?;
    assert!(queue.receive().await?.is_none());
    let (restored, snapshot) = journal.restore::<Counter>().await?;
    assert_eq!((restored.revision, restored.state.0, snapshot), (6, 22, 5));
    assert_eq!(gate.read(0, 6).await?[0].revision, 5);
    Ok(())
}

#[tokio::test]
async fn stale_durable_owner_can_reclaim_a_full_stream_while_preserving_its_foreign_head(
) -> StoreResult<()> {
    let (gate, journal) = setup();
    gate.max_entries.store(3, Ordering::Relaxed);
    gate.permit.add_permits(8);
    let policy = CheckpointPolicy::new(
        true,
        std::time::Duration::from_secs(3600),
        None,
        NonZeroUsize::MIN,
    )?;
    let mut owner = Entity::<Counter>::open_with_policy(journal.clone(), policy);
    assert_eq!(owner.execute(|_| Ok::<_, ()>(1)).await.unwrap(), 1);
    let (mut current, _) = journal.restore::<Counter>().await?;
    for _ in 0..2 {
        assert!(journal.commit(&mut current, 1).await?);
    }
    journal.checkpoint::<Counter>(false).await?;
    gate.prune(1).await?;
    assert!(journal.commit(&mut current, 1).await?);
    let full = owner.execute(|_| Ok::<_, ()>(5)).await.unwrap_err();
    assert!(matches!(full, CommandError::Unavailable(err) if err.is::<RedisStreamFull>()));
    let retained = gate.read(0, 4).await?;
    assert_eq!(
        retained.iter().map(|r| r.revision).collect::<Vec<_>>(),
        [3, 4]
    );
    assert_eq!(owner.execute(|_| Ok::<_, ()>(5)).await.unwrap(), 5);
    assert_eq!(journal.restore::<Counter>().await?.0.state.0, 9);
    Ok(())
}
