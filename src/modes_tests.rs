use crate::*;
use std::{num::NonZeroUsize, sync::Mutex};
use tokio::sync::Semaphore;

#[derive(Default, Serialize, Deserialize)]
struct Counter(i64);
impl Aggregate for Counter {
    type Event = i64;
    fn apply(&mut self, delta: i64) -> StoreResult<()> {
        self.0 += delta;
        Ok(())
    }
}

struct Gate {
    log: Mutex<Vec<Record>>,
    entered: Semaphore,
    permit: Semaphore,
}
#[async_trait]
impl EventStore for Gate {
    async fn head(&self) -> StoreResult<i64> {
        Ok(self.log.lock().unwrap().len() as i64)
    }
    async fn append(&self, expected: i64, value: &str) -> StoreResult<bool> {
        self.entered.add_permits(1);
        self.permit.acquire().await.map_err(|_| "offline")?.forget();
        let mut log = self.log.lock().unwrap();
        if expected != log.len() as i64 {
            return Ok(false);
        }
        log.push(Record {
            revision: expected + 1,
            payload: value.into(),
        });
        Ok(true)
    }
    async fn read(&self, after: i64, through: i64) -> StoreResult<Vec<Record>> {
        Ok(self
            .log
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.revision > after && r.revision <= through)
            .cloned()
            .collect())
    }
    async fn prune(&self, _: i64) -> StoreResult<bool> {
        Ok(false)
    }
}
struct Empty;
#[async_trait]
impl StateStore for Empty {
    async fn load(&self) -> StoreResult<Option<Record>> {
        Ok(None)
    }
    async fn save(&self, _: &Record) -> StoreResult<()> {
        Ok(())
    }
}
fn setup() -> (Arc<Gate>, Journal) {
    let gate = Arc::new(Gate {
        log: Mutex::default(),
        entered: Semaphore::new(0),
        permit: Semaphore::new(0),
    });
    (
        gate.clone(),
        Journal(Stores {
            events: gate,
            states: Arc::new(Empty),
        }),
    )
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
