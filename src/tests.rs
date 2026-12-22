use super::*;
use mongodb::bson::{doc, oid::ObjectId};
use std::{collections::VecDeque, sync::Mutex};

#[derive(Serialize, Deserialize, Default)]
struct Counter(i64);
impl Aggregate for Counter {
    type Event = i64;
    fn apply(&mut self, increment: i64) -> StoreResult<()> {
        self.0 += increment;
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
enum RecoveryCall {
    Load,
    Head,
    Read(i64, i64),
}

struct Compaction {
    read_after: i64,
    snapshot_revision: i64,
    prune_through: i64,
}

struct RecoveryLog {
    head: i64,
    snapshot: Option<Record>,
    records: Vec<Record>,
    compactions: VecDeque<Compaction>,
    calls: Vec<RecoveryCall>,
    page_size: usize,
}

impl RecoveryLog {
    fn journal(self) -> (Arc<Mutex<Self>>, Journal) {
        let store = Arc::new(Mutex::new(self));
        let journal = Journal(Stores {
            events: store.clone(),
            states: store.clone(),
        });
        (store, journal)
    }
}

#[async_trait]
impl EventStore for Mutex<RecoveryLog> {
    async fn head(&self) -> StoreResult<i64> {
        let mut store = self.lock().unwrap();
        store.calls.push(RecoveryCall::Head);
        Ok(store.head)
    }

    async fn append(&self, _: i64, _: &str) -> StoreResult<bool> {
        panic!("unexpected append during recovery")
    }

    async fn read(&self, after: i64, through: i64) -> StoreResult<Vec<Record>> {
        let mut store = self.lock().unwrap();
        store.calls.push(RecoveryCall::Read(after, through));
        if let Some(step) = store
            .compactions
            .pop_front_if(|step| step.read_after == after)
        {
            // Another writer saves durably before trimming its covered events.
            store.snapshot = Some(counter_snapshot(step.snapshot_revision));
            store.records.retain(|r| r.revision > step.prune_through);
        }
        Ok(store
            .records
            .iter()
            .filter(|r| r.revision > after && r.revision <= through)
            .take(store.page_size)
            .cloned()
            .collect())
    }

    async fn read_for_replay(&self, after: i64, through: i64) -> StoreResult<Vec<Record>> {
        // This fixture models a log whose visible records are already durable.
        self.read(after, through).await
    }

    async fn prune(&self, _: i64) -> StoreResult<bool> {
        panic!("unexpected prune during recovery")
    }
}

#[async_trait]
impl StateStore for Mutex<RecoveryLog> {
    async fn load(&self) -> StoreResult<Option<Record>> {
        let mut store = self.lock().unwrap();
        store.calls.push(RecoveryCall::Load);
        Ok(store.snapshot.clone())
    }

    async fn save(&self, _: &Record) -> StoreResult<()> {
        panic!("unexpected snapshot write during recovery")
    }
}

fn counter_snapshot(revision: i64) -> Record {
    Record {
        revision,
        payload: revision.to_string(),
    }
}

fn recovery_log(head: i64) -> RecoveryLog {
    RecoveryLog {
        head,
        snapshot: None,
        records: (1..=head)
            .map(|revision| Record {
                revision,
                payload: "1".into(),
            })
            .collect(),
        compactions: Default::default(),
        calls: Vec::new(),
        page_size: PAGE,
    }
}

#[tokio::test]
async fn restore_reloads_a_snapshot_that_covers_concurrent_pruning() {
    use RecoveryCall::{Head, Load, Read};
    let mut log = recovery_log(2);
    log.compactions.push_back(Compaction {
        read_after: 0,
        snapshot_revision: 2,
        prune_through: 1,
    });
    let (store, journal) = log.journal();

    let (state, snapshot) = journal.restore::<Counter>().await.unwrap();
    assert_eq!((state.revision, state.state.0, snapshot), (2, 2, 2));
    let store = store.lock().unwrap();
    assert_eq!(store.records[0].revision, 2);
    assert_eq!(store.calls, [Load, Head, Read(0, 2), Load, Head]);
}

#[tokio::test]
async fn durable_rejection_retries_after_concurrent_pruning() {
    use RecoveryCall::{Head, Load, Read};
    let (store, journal) = recovery_log(1).journal();
    let mut entity = Entity::<Counter>::open(journal, false);
    let decide = |state: &Counter| Err(state.0);
    let result = entity.execute(decide).await;
    assert!(matches!(result, Err(CommandError::Rejected(1))));
    {
        let mut store = store.lock().unwrap();
        store.calls.clear();
        store.head = 2;
        store.records.push(Record {
            revision: 2,
            payload: "1".into(),
        });
        store.compactions.push_back(Compaction {
            read_after: 1,
            snapshot_revision: 2,
            prune_through: 2,
        });
    }

    let result = entity.execute(decide).await;
    assert!(matches!(result, Err(CommandError::Rejected(2))));
    assert_eq!(
        store.lock().unwrap().calls,
        [Head, Read(1, 2), Load, Head, Head]
    );
}

#[tokio::test]
async fn projection_rebuilds_from_a_new_snapshot_and_a_paged_tail() {
    use RecoveryCall::{Head, Load, Read};

    #[derive(Default)]
    struct View(Mutex<Option<(String, i64, serde_json::Value)>>);
    #[async_trait]
    impl projection::ProjectionStore for View {
        async fn put(&self, id: &str, revision: i64, fields: serde_json::Value) -> StoreResult<()> {
            let previous = self
                .0
                .lock()
                .unwrap()
                .replace((id.into(), revision, fields));
            assert!(previous.is_none());
            Ok(())
        }
    }

    let mut log = recovery_log(8);
    log.snapshot = Some(counter_snapshot(1));
    log.page_size = 2;
    log.compactions.push_back(Compaction {
        read_after: 3,
        snapshot_revision: 4,
        prune_through: 4,
    });
    let (store, journal) = log.journal();
    let view = View::default();
    let revision = journal
        .project::<Counter>(
            &view,
            "one",
            |counter| serde_json::json!({"count": counter.0}),
        )
        .await
        .unwrap();
    assert_eq!(revision, 8);
    assert_eq!(
        view.0.into_inner().unwrap().unwrap(),
        ("one".into(), 8, serde_json::json!({"count": 8}))
    );
    assert_eq!(
        store.lock().unwrap().calls,
        [
            Load,
            Head,
            Read(1, 8),
            Read(3, 8),
            Load,
            Head,
            Read(4, 8),
            Read(6, 8)
        ]
    );
}

#[tokio::test]
async fn restore_rejects_a_gap_when_the_snapshot_does_not_cover_it() {
    use RecoveryCall::{Head, Load, Read};

    for snapshot_revision in [1, 2] {
        let mut log = recovery_log(4);
        log.snapshot = Some(counter_snapshot(1));
        log.page_size = 1;
        log.compactions.push_back(Compaction {
            read_after: 2,
            snapshot_revision,
            prune_through: 3,
        });
        let (store, journal) = log.journal();
        let Err(error) = journal.restore::<Counter>().await else {
            panic!("restored across a gap at revision 3");
        };
        assert_eq!(error.to_string(), "missing event after snapshot");
        assert_eq!(
            store.lock().unwrap().calls,
            [Load, Head, Read(1, 4), Read(2, 4), Load]
        );
    }
}

#[tokio::test]
async fn restore_bounds_reloads_while_snapshots_keep_advancing() {
    use RecoveryCall::{Head, Load, Read};
    let mut log = recovery_log(5);
    for revision in 1..=4 {
        log.compactions.push_back(Compaction {
            read_after: revision - 1,
            snapshot_revision: revision,
            prune_through: revision,
        });
    }
    let (store, journal) = log.journal();
    let Err(error) = journal.restore::<Counter>().await else {
        panic!("restored past the reload limit");
    };
    assert_eq!(error.to_string(), "snapshot reload limit reached");
    assert_eq!(
        store.lock().unwrap().calls,
        [
            Load,
            Head,
            Read(0, 5),
            Load,
            Head,
            Read(1, 5),
            Load,
            Head,
            Read(2, 5),
            Load,
            Head,
            Read(3, 5)
        ]
    );
    let (state, snapshot) = journal.restore::<Counter>().await.unwrap();
    assert_eq!((state.revision, state.state.0, snapshot), (5, 5, 4));
}

#[tokio::test]
async fn restore_recovers_an_empty_page_only_if_a_snapshot_covers_it() {
    use RecoveryCall::{Head, Load, Read};
    for covered in [false, true] {
        let mut log = recovery_log(2);
        if covered {
            log.compactions.push_back(Compaction {
                read_after: 0,
                snapshot_revision: 2,
                prune_through: 2,
            });
        } else {
            log.records.clear();
        }
        let (store, journal) = log.journal();
        match journal.restore::<Counter>().await {
            Ok((state, snapshot)) if covered => {
                assert_eq!((state.revision, state.state.0, snapshot), (2, 2, 2));
                assert_eq!(
                    store.lock().unwrap().calls,
                    [Load, Head, Read(0, 2), Load, Head]
                );
            }
            Err(error) if !covered => {
                assert_eq!(error.to_string(), "missing event after snapshot");
                assert_eq!(store.lock().unwrap().calls, [Load, Head, Read(0, 2), Load]);
            }
            _ => panic!("unexpected result for covered={covered}"),
        }
    }
}

#[tokio::test]
async fn negative_snapshot_cannot_seed_replay_or_be_republished() {
    use RecoveryCall::{Head, Load};
    let mut log = recovery_log(0);
    log.snapshot = Some(counter_snapshot(i64::MIN));
    let (store, journal) = log.journal();
    let Err(error) = journal.restore::<Counter>().await else {
        panic!("restored a negative revision");
    };
    assert_eq!(error.to_string(), "invalid snapshot revision");
    assert_eq!(store.lock().unwrap().calls, [Load, Head]);
}

#[tokio::test]
async fn restore_checks_head_and_payload_errors_before_reloading() {
    use RecoveryCall::{Head, Load, Read};
    let mut log = recovery_log(2);
    log.snapshot = Some(counter_snapshot(3));
    let (store, journal) = log.journal();
    let Err(error) = journal.restore::<Counter>().await else {
        panic!("restored a snapshot ahead of the log");
    };
    assert_eq!(error.to_string(), "stream head behind snapshot");
    assert_eq!(store.lock().unwrap().calls, [Load, Head]);

    let mut log = recovery_log(2);
    log.records[0].payload = "invalid JSON".into();
    let (store, journal) = log.journal();
    let Err(error) = journal.restore::<Counter>().await else {
        panic!("restored an unreadable event");
    };
    let replay = error.downcast_ref::<ReplayError>().unwrap();
    assert_eq!(replay.revision, 1);
    assert!(replay
        .source()
        .and_then(|cause| cause.downcast_ref::<serde_json::Error>())
        .is_some());
    assert_eq!(store.lock().unwrap().calls, [Load, Head, Read(0, 2)]);
}

#[tokio::test]
async fn restore_refuses_unordered_pages_even_if_the_snapshot_advances() {
    use RecoveryCall::{Head, Load, Read};
    let mut log = recovery_log(3);
    log.records.swap(1, 2);
    log.compactions.push_back(Compaction {
        read_after: 0,
        snapshot_revision: 2,
        prune_through: 0,
    });
    let (store, journal) = log.journal();
    let Err(error) = journal.restore::<Counter>().await else {
        panic!("restored from an unordered page");
    };
    assert_eq!(error.to_string(), "missing event after snapshot");
    assert_eq!(store.lock().unwrap().calls, [Load, Head, Read(0, 3)]);
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI"]
async fn durable_idle_prunes_confirmed_events_and_restores_claims() -> StoreResult<()> {
    let client = mongodb::Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
    let db = client.database(&format!("test_durable_idle_{}", ObjectId::new()));
    let fresh = Journal::mongo(&db, "fresh")?;
    let legacy = Journal::mongo(&db, "legacy")?;
    let mut seed = legacy.restore::<Counter>().await?.0;
    assert!(legacy.commit(&mut seed, 1).await?);
    legacy.checkpoint::<Counter>(false).await?;
    assert!(!legacy.0.events.prune(1).await?);
    assert!(legacy.0.events.read(0, 1).await?.is_empty());

    let mut first = Entity::<Counter>::open(fresh.clone(), true);
    let mut resumed = Entity::<Counter>::open(legacy.clone(), true);
    assert_eq!(first.execute(|_| Ok::<_, ()>(7)).await.unwrap(), 1);
    assert_eq!(
        resumed
            .execute(|state| {
                assert_eq!(state.0, 1);
                Ok::<_, ()>(6)
            })
            .await
            .unwrap(),
        2
    );
    tokio::time::sleep(IDLE + std::time::Duration::from_secs(1)).await;
    drop((first, resumed));

    for (journal, revision) in [(fresh, 1), (legacy, 2)] {
        assert_eq!(journal.0.states.load().await?.unwrap().revision, revision);
        assert!(journal.0.events.read(0, revision).await?.is_empty());
        let mut restarted = Entity::<Counter>::open(journal, true);
        let duplicate = restarted
            .execute(|state| match state.0 {
                7 => Err("already claimed"),
                _ => Ok(7),
            })
            .await;
        assert!(matches!(
            duplicate,
            Err(CommandError::Rejected("already claimed"))
        ));
    }
    db.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI"]
async fn durable_idle_without_success_preserves_pending_redelivery() -> StoreResult<()> {
    use crate::queue::{MemoryQueue, WriteQueue};
    use std::num::NonZeroUsize;

    let client = mongodb::Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
    let db = client.database(&format!("test_durable_pending_{}", ObjectId::new()));
    let journal = Journal::mongo(&db, "pending")?;
    let queue = Arc::new(MemoryQueue::new(NonZeroUsize::MIN));
    let record = Record {
        revision: 1,
        payload: "7".into(),
    };
    queue.enqueue(record.clone()).await?;
    let pending = queue.receive().await?.unwrap();
    assert!(journal.0.events.append(0, &pending.record.payload).await?);

    let idle = Entity::<Counter>::open(journal.clone(), true);
    let mut rejected = Entity::<Counter>::open(journal.clone(), true);
    assert!(matches!(
        rejected.execute(|_| Err::<i64, _>("already claimed")).await,
        Err(CommandError::Rejected("already claimed"))
    ));
    tokio::time::sleep(IDLE + std::time::Duration::from_secs(1)).await;
    drop((idle, rejected));
    assert_eq!(journal.0.states.load().await?.unwrap().revision, 1);
    assert_eq!(
        journal.0.events.read(0, 1).await?,
        std::slice::from_ref(&record)
    );
    assert!(!journal.checkpoint::<Counter>(true).await?);
    assert_eq!(journal.0.events.read(0, 1).await?, [record]);
    assert_eq!(queue.receive().await?, Some(pending));

    let resumed = Entity::<Counter>::write_behind_with_queue(
        journal.clone(),
        NonZeroUsize::MIN,
        false,
        queue.clone(),
    )
    .await?;
    resumed.flush().await?;
    assert!(queue.receive().await?.is_none());
    let (restored, snapshot) = journal.restore::<Counter>().await?;
    assert_eq!((restored.revision, restored.state.0, snapshot), (1, 7, 1));
    drop(resumed);
    db.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI"]
async fn durable_idle_does_not_prune_past_its_confirmed_revision() -> StoreResult<()> {
    let client = mongodb::Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
    let db = client.database(&format!("test_durable_limit_{}", ObjectId::new()));
    let journal = Journal::mongo(&db, "counter")?;
    let mut owner = Entity::<Counter>::open(journal.clone(), true);
    let mut other = Entity::<Counter>::open(journal.clone(), false);
    assert_eq!(owner.execute(|_| Ok::<_, ()>(7)).await.unwrap(), 1);
    assert_eq!(other.execute(|_| Ok::<_, ()>(2)).await.unwrap(), 2);
    drop(other);
    tokio::time::sleep(IDLE + std::time::Duration::from_secs(1)).await;
    drop(owner);
    assert_eq!(journal.0.states.load().await?.unwrap().revision, 2);
    assert_eq!(
        journal.0.events.read(0, 2).await?,
        [Record {
            revision: 2,
            payload: "2".into()
        }]
    );
    let (restored, snapshot) = journal.restore::<Counter>().await?;
    assert_eq!((restored.revision, restored.state.0, snapshot), (2, 9, 2));
    db.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI"]
async fn unbound_events_cannot_publish_before_provider_recovery() -> StoreResult<()> {
    let client = mongodb::Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
    let db = client.database(&format!("test_orphan_{}", ObjectId::new()));
    let journal = Journal::mongo(&db, "raw")?;
    let view = projection::MongoProjection(db.collection("view"));
    // A raw append can leave a log with no provider binding.
    assert!(journal.0.events.append(0, "7").await?);
    let select = |value: &Counter| serde_json::json!({"count":value.0});
    let result = journal.project::<Counter>(&view, "raw", select).await;
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("unbound nonempty stream"));
    assert_eq!(view.0.count_documents(doc! {}).await?, 0);
    assert_eq!(
        db.collection::<mongodb::bson::Document>("stateSnapshots")
            .count_documents(doc! {})
            .await?,
        0
    );

    let (current, _) = journal.restore::<Counter>().await?;
    assert_eq!((current.revision, current.state.0), (1, 7));
    assert_eq!(
        journal
            .project_at_least::<Counter>(&view, "raw", 1, select)
            .await?,
        1
    );
    assert_eq!(view.0.count_documents(doc! {"count": 7}).await?, 1);
    db.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI and TEST_REDIS_URL"]
async fn first_writers_exclusively_bind_even_before_an_event_exists() -> StoreResult<()> {
    let client = mongodb::Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
    let db = client.database(&format!("test_bind_{}", ObjectId::new()));
    let settings = std::collections::HashMap::from([
        ("EVENT_STORE_PROVIDER".into(), "redis".into()),
        ("REDIS_URL".into(), std::env::var("TEST_REDIS_URL")?),
    ]);
    let mongo = Journal::mongo(&db, "race")?;
    let redis = Journal(providers(&db, "race", &settings)?);
    let snapshots = db.collection::<mongodb::bson::Document>("stateSnapshots");
    let view = projection::MongoProjection(db.collection("view"));
    assert!(mongo.0.states.load().await?.is_none());
    assert!(redis.0.states.load().await?.is_none());
    assert_eq!(snapshots.count_documents(doc! {}).await?, 0);

    let (left, right) = tokio::join!(mongo.restore::<Counter>(), redis.restore::<Counter>());
    let (writer, other, mut current) = match (left, right) {
        (Ok((state, _)), Err(_)) => (&mongo, &redis, state),
        (Err(_), Ok((state, _))) => (&redis, &mongo, state),
        _ => panic!("exactly one backend must claim the empty stream"),
    };
    assert_eq!(current.revision, 0);
    let mismatch = other
        .project::<Counter>(&view, "race", |_| unreachable!())
        .await
        .unwrap_err();
    assert!(mismatch.to_string().contains("already bound"));
    assert!(other.restore::<Counter>().await.is_err());
    assert_eq!(other.0.events.head().await?, 0);
    assert!(writer.commit(&mut current, 7).await?);
    assert_eq!(writer.restore::<Counter>().await?.0.state.0, 7);
    assert_eq!(snapshots.count_documents(doc! {}).await?, 1);

    snapshots
        .insert_one(doc! {"_id": "broken", "revision": 0_i64})
        .await?;
    let broken = Journal::mongo(&db, "broken")?;
    assert!(broken
        .project::<Counter>(&view, "broken", |_| unreachable!())
        .await
        .is_err());
    assert_eq!(view.0.count_documents(doc! {}).await?, 0);
    let mut conn = ::redis::Client::open(settings["REDIS_URL"].as_str())?
        .get_multiplexed_async_connection()
        .await?;
    ::redis::cmd("DEL")
        .arg(format!("chrono:events:v1:{}:race", db.name()))
        .query_async::<()>(&mut conn)
        .await?;
    db.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI and TEST_REDIS_URL"]
async fn both_event_stores_recover_prune_and_keep_expected_versions() {
    let mongo = mongodb::Client::with_uri_str(std::env::var("TEST_MONGODB_URI").unwrap())
        .await
        .unwrap();
    let db = mongo.database(&format!("test_journal_{}", ObjectId::new()));
    let redis_url = std::env::var("TEST_REDIS_URL").unwrap();
    for kind in ["mongo", "redis"] {
        let env = std::collections::HashMap::from([
            ("EVENT_STORE_PROVIDER".into(), kind.into()),
            ("REDIS_URL".into(), redis_url.clone()),
        ]);
        let journal = Journal(providers(&db, kind, &env).unwrap());
        let (mut state, _) = journal.restore::<Counter>().await.unwrap();
        let (mut stale, _) = journal.restore::<Counter>().await.unwrap();
        for _ in 0..=PAGE {
            assert!(journal.commit(&mut state, 1).await.unwrap());
        }
        assert!(!journal.commit(&mut stale, 10).await.unwrap());
        assert_eq!(stale.state.0, 0);
        let watermark = PAGE as i64 + 1;
        assert_eq!(
            journal.restore::<Counter>().await.unwrap().0.state.0,
            watermark
        );
        assert!(!journal.checkpoint::<Counter>(false).await.unwrap());
        assert_eq!(
            journal.0.events.read(0, watermark).await.unwrap().first(),
            Some(&Record {
                revision: 1,
                payload: "1".into(),
            })
        );

        assert!(journal.commit(&mut state, 2).await.unwrap());
        db.run_command(
            doc! {"collMod":"stateSnapshots","validator":{"revision":{"$lte":watermark}}},
        )
        .await
        .unwrap();
        assert!(journal.checkpoint::<Counter>(true).await.is_err());
        assert!(journal.0.events.read(0, watermark).await.unwrap().len() >= PAGE);
        db.run_command(doc! {"collMod":"stateSnapshots","validator":{}})
            .await
            .unwrap();

        // Trim a sealed page, then the covered part of the active page. A later
        // event and the logical head must survive, even if a stale writer resumes.
        assert!(journal.0.events.prune(watermark).await.unwrap());
        assert!(!journal.0.events.prune(watermark).await.unwrap());
        assert!(!journal.commit(&mut stale, 10).await.unwrap());
        assert!(journal
            .0
            .events
            .read(0, watermark)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            journal
                .0
                .events
                .read(watermark, watermark + 1)
                .await
                .unwrap()
                .len(),
            1
        );
        let (restored, snap) = journal.restore::<Counter>().await.unwrap();
        assert_eq!((restored.state.0, snap), (watermark + 2, watermark));
        assert!(!journal.checkpoint::<Counter>(true).await.unwrap());
        assert_eq!(journal.0.events.head().await.unwrap(), watermark + 1);

        // A late snapshot writer cannot roll the state back.
        journal
            .0
            .states
            .save(&Record {
                revision: 1,
                payload: "1".into(),
            })
            .await
            .unwrap();
        assert_eq!(
            journal.0.states.load().await.unwrap().unwrap().revision,
            watermark + 1
        );
        let other = if kind == "mongo" { "redis" } else { "mongo" };
        let mut swapped = env.clone();
        swapped.insert("EVENT_STORE_PROVIDER".into(), other.into());
        assert!(Journal(providers(&db, kind, &swapped).unwrap())
            .restore::<Counter>()
            .await
            .is_err());

        // A missing event after the snapshot fails restoration and checkpointing.
        assert!(journal.commit(&mut state, 3).await.unwrap());
        assert!(journal.commit(&mut state, 4).await.unwrap());
        assert!(!journal.0.events.prune(watermark + 2).await.unwrap());
        assert!(journal.restore::<Counter>().await.is_err());
        assert!(journal.checkpoint::<Counter>(true).await.is_err());
    }
    db.drop().await.unwrap();
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI and TEST_REDIS_URL"]
async fn redis_event_limit_survives_concurrent_writers_checkpoint_failure_and_reopen(
) -> StoreResult<()> {
    use ::redis::AsyncCommands;
    use std::num::NonZeroUsize;

    let mongo = mongodb::Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
    let db = mongo.database(&format!("test_redis_limit_{}", ObjectId::new()));
    let url = std::env::var("TEST_REDIS_URL")?;
    let mut observer = ::redis::Client::open(url.as_str())?
        .get_multiplexed_async_connection()
        .await?;
    let settings = std::collections::HashMap::from([
        ("EVENT_STORE_PROVIDER".into(), "redis".into()),
        ("REDIS_URL".into(), url),
        ("REDIS_EVENT_MAX_ENTRIES".into(), "3".into()),
    ]);
    let open = || providers(&db, "counter", &settings).map(Journal);
    let key = format!("chrono:events:v1:{}:counter", db.name());
    let journal = open()?;
    let mut current = journal.restore::<Counter>().await?.0;
    assert!(journal.commit(&mut current, 1).await?);
    assert!(journal.commit(&mut current, 1).await?);

    // Two separate connections contend for the last slot with the same expectation.
    let other = open()?;
    let (left, right) = tokio::join!(
        journal.0.events.append(2, "1"),
        other.0.events.append(2, "1")
    );
    assert_ne!(left?, right?);
    let events = &journal.0.events;
    assert!(!events.append(2, "9").await?);
    let err = events.append(3, "9").await.unwrap_err();
    assert!(err.is::<RedisStreamFull>(), "{err}");
    assert_eq!(events.head().await?, 3);
    assert_eq!(observer.xlen::<_, usize>(&key).await?, 3);

    db.run_command(doc! {"collMod": "stateSnapshots", "validator": {"revision": {"$lte": 0}}})
        .await?;
    assert!(journal.checkpoint::<Counter>(true).await.is_err());
    assert!(journal.0.states.load().await?.is_none());
    assert_eq!(observer.xlen::<_, usize>(&key).await?, 3);
    let (restored, snapshot) = open()?.restore::<Counter>().await?;
    assert_eq!((restored.revision, restored.state.0, snapshot), (3, 3, 0));

    db.run_command(doc! {"collMod": "stateSnapshots", "validator": {}})
        .await?;
    journal.checkpoint::<Counter>(false).await?;
    assert!(events.prune_batch(2, NonZeroUsize::MIN).await?);
    assert_eq!(observer.xlen::<_, usize>(&key).await?, 2);
    assert!(!events.prune_batch(2, NonZeroUsize::MIN).await?);
    assert_eq!(observer.xlen::<_, usize>(&key).await?, 1);
    assert_eq!(events.read(0, 3).await?[0].revision, 3);

    let reopened = open()?;
    let (mut restored, snapshot) = reopened.restore::<Counter>().await?;
    assert_eq!((restored.revision, restored.state.0, snapshot), (3, 3, 3));
    assert!(reopened.commit(&mut restored, 4).await?);
    let (replayed, snapshot) = open()?.restore::<Counter>().await?;
    assert_eq!((replayed.revision, replayed.state.0, snapshot), (4, 7, 3));
    assert_eq!(observer.xlen::<_, usize>(&key).await?, 2);
    observer.del::<_, usize>(&key).await?;
    db.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI and TEST_REDIS_URL"]
async fn redis_hot_entity_checkpoints_before_idle_and_reopens_with_bounded_history(
) -> StoreResult<()> {
    use ::redis::AsyncCommands;
    use mongodb::{
        event::{command::CommandEvent, EventHandler},
        options::ClientOptions,
    };
    use std::{num::NonZeroUsize, time::Duration};

    // This client writes to MongoDB only to persist a checkpoint. Observe the
    // server's successful update before sending any command that could hit the cap.
    let (updates, mut saved) = tokio::sync::mpsc::unbounded_channel();
    let mut options = ClientOptions::parse(std::env::var("TEST_MONGODB_URI")?).await?;
    options.command_event_handler = Some(EventHandler::callback(move |event| {
        if matches!(event, CommandEvent::Succeeded(reply) if reply.command_name == "update") {
            let _ = updates.send(());
        }
    }));
    let mongo = mongodb::Client::with_options(options)?;
    let db = mongo.database(&format!("test_hot_{}", ObjectId::new()));
    let url = std::env::var("TEST_REDIS_URL")?;
    let mut observer = ::redis::Client::open(url.as_str())?
        .get_multiplexed_async_connection()
        .await?;
    let settings = std::collections::HashMap::from([
        ("EVENT_STORE_PROVIDER".into(), "redis".into()),
        ("REDIS_URL".into(), url),
        ("REDIS_EVENT_MAX_ENTRIES".into(), "4".into()),
    ]);
    let open = || providers(&db, "hot", &settings).map(Journal);
    let policy = CheckpointPolicy::new(
        true,
        Duration::from_secs(3600),
        NonZeroUsize::new(3),
        NonZeroUsize::MIN,
    )?;
    let mut entity = Entity::<Counter>::open_with_policy(open()?, policy);
    let key = format!("chrono:events:v1:{}:hot", db.name());
    for revision in 1..=3 {
        assert_eq!(entity.execute(|_| Ok::<_, ()>(1)).await?, revision);
    }
    tokio::time::timeout(Duration::from_secs(10), saved.recv())
        .await?
        .ok_or("snapshot observer closed")?;
    assert_eq!(open()?.0.states.load().await?, Some(counter_snapshot(3)));

    for revision in 4..=9 {
        let mut result = entity.execute(|_| Ok::<_, ()>(1)).await;
        if matches!(&result, Err(CommandError::Unavailable(error)) if error.is::<RedisStreamFull>())
        {
            // A capacity rejection can precede proactive cleanup. The entity
            // has checkpointed a batch and the refused command is safe to retry.
            result = entity.execute(|_| Ok::<_, ()>(1)).await;
        }
        assert_eq!(result?, revision);
        assert!(observer.xlen::<_, usize>(&key).await? <= 4);
    }
    drop(entity);
    let (recovered, snapshot) = open()?.restore::<Counter>().await?;
    assert_eq!((recovered.revision, recovered.state.0), (9, 9));
    assert!(snapshot >= 3);
    observer.del::<_, usize>(&key).await?;
    db.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MongoDB and AOF Redis with no replicas at startup"]
async fn redis_unconfirmed_tail_cannot_advance_snapshot() -> StoreResult<()> {
    use crate::queue::{RedisQueue, WriteQueue};

    let mongo = mongodb::Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
    let db = mongo.database(&format!("test_ack_{}", ObjectId::new()));
    let redis_url = std::env::var("TEST_REDIS_URL")?;
    let mut settings = std::collections::HashMap::from([
        ("EVENT_STORE_PROVIDER".into(), "redis".into()),
        ("REDIS_URL".into(), redis_url.clone()),
    ]);
    let local = Journal(providers(&db, "ack", &settings)?);
    let mut seed = local.restore::<Counter>().await?.0;
    assert!(local.commit(&mut seed, 7).await?);
    local.checkpoint::<Counter>(false).await?;
    // A snapshot created by the old cleanup policy can have no retained event.
    assert!(!local.0.events.prune(1).await?);
    assert!(local.0.events.read(0, 1).await?.is_empty());

    let untrimmed = Journal(providers(&db, "untrimmed", &settings)?);
    let mut seed = untrimmed.restore::<Counter>().await?.0;
    assert!(untrimmed.commit(&mut seed, 4).await?);
    assert!(untrimmed.commit(&mut seed, 5).await?);
    untrimmed.checkpoint::<Counter>(false).await?;

    settings.insert("REDIS_AOF_REPLICAS".into(), "1".into());
    let untrimmed = Journal(providers(&db, "untrimmed", &settings)?);
    let journal = Journal(providers(&db, "ack", &settings)?);
    let (mut current, snapshot) = journal.restore::<Counter>().await?;
    assert_eq!((current.revision, current.state.0, snapshot), (1, 7, 1));
    let original = Record {
        revision: 2,
        payload: "8".into(),
    };
    let queue_name = ObjectId::new().to_hex();
    let queue = RedisQueue::connect(&redis_url, &queue_name, 0).await?;
    queue.enqueue(original.clone()).await?;
    let first = queue.receive().await?.ok_or("missing queued event")?;
    assert_eq!(first.record, original);
    let append_error = journal.commit(&mut current, 8).await.unwrap_err();
    assert_eq!(
        append_error.to_string(),
        "Redis AOF acknowledgement unavailable"
    );
    assert_eq!((current.revision, current.state.0), (1, 7));
    assert_eq!(journal.0.events.head().await?, 2);
    assert_eq!(
        journal.0.events.read(1, 2).await?,
        std::slice::from_ref(&original)
    );

    let recovery_error = journal
        .restore::<Counter>()
        .await
        .err()
        .ok_or("recovery accepted an unconfirmed tail")?;
    assert_eq!(
        recovery_error.to_string(),
        "Redis event confirmation unavailable"
    );
    let checkpoint_error = journal.checkpoint::<Counter>(true).await.unwrap_err();
    assert_eq!(checkpoint_error.to_string(), recovery_error.to_string());
    assert_eq!(journal.0.states.load().await?.unwrap().revision, 1);
    assert_eq!(
        journal.0.events.read(1, 2).await?,
        std::slice::from_ref(&original)
    );
    assert_eq!(queue.receive().await?.unwrap().record, original);
    drop(queue);
    let trim_error = untrimmed.checkpoint::<Counter>(true).await.unwrap_err();
    assert_eq!(trim_error.to_string(), recovery_error.to_string());
    assert_eq!(untrimmed.0.events.read(0, 2).await?.len(), 2);
    eprintln!("No replica: visible head 2, snapshot and decision state at 1, event 2 and its receipt retained");

    // Only run the replication transition against explicitly supplied private fixtures.
    if let Ok(replica_url) = std::env::var("TEST_REDIS_REPLICA_URL") {
        let primary = ::redis::Client::open(redis_url.as_str())?;
        let ::redis::ConnectionAddr::Tcp(host, port) = primary.get_connection_info().addr() else {
            return Err("test Redis primary must use loopback TCP".into());
        };
        assert_eq!(host, "127.0.0.1");
        let replica = ::redis::Client::open(replica_url.as_str())?;
        let ::redis::ConnectionAddr::Tcp(replica_host, replica_port) =
            replica.get_connection_info().addr()
        else {
            return Err("test Redis replica must use loopback TCP".into());
        };
        assert_eq!(replica_host, "127.0.0.1");
        assert_ne!(port, replica_port);
        ::redis::cmd("REPLICAOF")
            .arg(host)
            .arg(port)
            .query_async::<()>(&mut replica.get_multiplexed_async_connection().await?)
            .await?;
        let config = ::redis::AsyncConnectionConfig::new()
            .set_response_timeout(Some(std::time::Duration::from_secs(20)));
        let mut conn = primary
            .get_multiplexed_async_connection_with_config(&config)
            .await?;
        let (_, (local, replicas)): ((), (u32, u32)) = ::redis::pipe()
            .cmd("SET")
            .arg(format!("test-ack-ready:{queue_name}"))
            .arg("1")
            .arg("PX")
            .arg(60000)
            .cmd("WAITAOF")
            .arg(1)
            .arg(1)
            .arg(15000)
            .query_async(&mut conn)
            .await?;
        assert_eq!((local, replicas), (1, 1));

        assert!(journal.0.events.confirmed(&original).await?);
        assert!(!journal.commit(&mut current, 8).await?);
        let queue = Arc::new(RedisQueue::connect(&redis_url, &queue_name, 0).await?);
        let reopened = Entity::<Counter>::write_behind_with_queue(
            journal.clone(),
            std::num::NonZeroUsize::MIN,
            false,
            queue.clone(),
        )
        .await?;
        reopened.flush().await?;
        assert!(queue.receive().await?.is_none());
        let (recovered, previous) = journal.restore::<Counter>().await?;
        assert_eq!(
            (recovered.revision, recovered.state.0, previous),
            (2, 15, 1)
        );
        journal.checkpoint::<Counter>(true).await?;
        let (recovered, previous) = journal.restore::<Counter>().await?;
        assert_eq!(
            (recovered.revision, recovered.state.0, previous),
            (2, 15, 2)
        );
        assert_eq!(journal.0.events.read(0, 2).await?, [original]);
        untrimmed.checkpoint::<Counter>(true).await?;
        assert!(untrimmed.0.events.read(0, 1).await?.is_empty());
        eprintln!("One AOF replica: exact event 2 confirmed once, queue drained, Mongo snapshot advanced to 2");
        redis_queue_ack_loss_survives_promotion(&db, &redis_url, &replica_url).await?;
    }
    db.drop().await?;
    Ok(())
}

async fn redis_queue_ack_loss_survives_promotion(
    db: &mongodb::Database,
    primary_url: &str,
    replica_url: &str,
) -> StoreResult<()> {
    use crate::queue::{Delivery, RedisQueue, WriteQueue};
    use std::num::NonZeroUsize;
    use std::time::Duration;
    use tokio::sync::Semaphore;

    // Hold the live writer between its first durable append and XDEL while
    // two more commands enter the queue and the replica is disconnected.
    struct PauseAck {
        queue: Arc<RedisQueue>,
        ready: Semaphore,
        resume: Semaphore,
    }
    #[async_trait]
    impl WriteQueue for PauseAck {
        async fn enqueue(&self, record: Record) -> StoreResult<()> {
            self.queue.enqueue(record).await
        }
        async fn receive(&self) -> StoreResult<Option<Delivery>> {
            self.queue.receive().await
        }
        async fn receive_for_recovery(&self) -> StoreResult<Option<Delivery>> {
            self.queue.receive_for_recovery().await
        }
        async fn acknowledge(&self, delivery: &Delivery) -> StoreResult<()> {
            self.ready.add_permits(1);
            self.resume.acquire().await?.forget();
            self.queue.acknowledge(delivery).await
        }
    }

    let journal = Journal::mongo(db, "queue-ack")?;
    let name = ObjectId::new().to_hex();
    let queue = Arc::new(RedisQueue::connect(primary_url, &name, 1).await?);
    let mut current = journal.restore::<Counter>().await?.0;
    assert!(journal.commit(&mut current, 7).await?);
    let paused = Arc::new(PauseAck {
        queue: queue.clone(),
        ready: Semaphore::new(0),
        resume: Semaphore::new(0),
    });
    let mut live = Entity::<Counter>::write_behind_with_queue(
        journal.clone(),
        NonZeroUsize::new(3).unwrap(),
        true,
        paused.clone(),
    )
    .await?;
    for (revision, increment) in [(2, 8), (3, 4), (4, 13)] {
        assert_eq!(live.execute(|_| Ok::<_, ()>(increment)).await?, revision);
    }
    tokio::time::timeout(Duration::from_secs(10), paused.ready.acquire())
        .await??
        .forget();
    let first = queue.receive().await?.ok_or("first receipt missing")?;

    // Connect the replica to a listener with no Redis service. It retains
    // the three receipts it confirmed before the outage.
    let unavailable = std::net::TcpListener::bind(("127.0.0.1", 0))?;
    let replica = ::redis::Client::open(replica_url)?;
    let mut conn = replica.get_multiplexed_async_connection().await?;
    ::redis::cmd("REPLICAOF")
        .arg("127.0.0.1")
        .arg(unavailable.local_addr()?.port())
        .query_async::<()>(&mut conn)
        .await?;

    let ack_error = "Redis queue AOF acknowledgement unavailable";
    paused.resume.add_permits(1);
    assert_eq!(live.flush().await.unwrap_err().to_string(), ack_error);
    drop(live);
    assert_eq!(queue.receive().await?.unwrap().record.revision, 3);
    let reopen = || async {
        let fresh = Arc::new(RedisQueue::connect(primary_url, &name, 1).await?);
        Entity::<Counter>::write_behind_with_queue(journal.clone(), NonZeroUsize::MIN, true, fresh)
            .await
    };
    let error = reopen()
        .await
        .err()
        .ok_or("later receipt opened during outage")?;
    assert_eq!(error.to_string(), ack_error);
    assert_eq!(journal.0.events.head().await?, 2);
    Journal::mongo(db, "queue-ack")?
        .checkpoint::<Counter>(true)
        .await?;
    assert_eq!(
        journal.0.events.read(0, 2).await?,
        std::slice::from_ref(&first.record)
    );
    eprintln!("Live XDEL was visible without replica confirmation. Reopen with a pending backlog stopped at head 2, and independent cleanup retained its exact event.");

    // Model an older writer that reopened twice during this same outage.
    // Both appends reach MongoDB and both deletions are visible on Redis.
    let mut expected = vec![first.record.clone()];
    for revision in 3..=4 {
        let legacy = RedisQueue::connect(primary_url, &name, 1).await?;
        let delivery = legacy.receive().await?.ok_or("legacy receipt missing")?;
        assert_eq!(delivery.record.revision, revision);
        assert!(
            journal
                .0
                .events
                .append(revision - 1, &delivery.record.payload)
                .await?
        );
        assert_eq!(
            legacy.acknowledge(&delivery).await.unwrap_err().to_string(),
            ack_error
        );
        expected.push(delivery.record);
    }
    assert!(queue.receive().await?.is_none());
    let error = reopen()
        .await
        .err()
        .ok_or("empty queue opened during outage")?;
    assert_eq!(error.to_string(), ack_error);
    // During upgrade, allow snapshots while queue-independent pruning
    // stays paused until the original queue is recovered.
    journal.checkpoint::<Counter>(false).await?;
    assert_eq!(journal.0.events.read(0, 4).await?, expected);
    eprintln!("Two further ambiguous legacy deletions left the primary empty. The repaired open still required durability confirmation.");

    ::redis::cmd("REPLICAOF")
        .arg("NO")
        .arg("ONE")
        .query_async::<()>(&mut conn)
        .await?;
    let promoted = Arc::new(RedisQueue::connect(replica_url, &name, 0).await?);
    let pending: usize = ::redis::cmd("XLEN")
        .arg(format!("chrono:write-queue:v1:{name}"))
        .query_async(&mut conn)
        .await?;
    assert_eq!(pending, expected.len());
    assert_eq!(promoted.receive().await?, Some(first));
    let mut recovered = Entity::<Counter>::write_behind_with_queue(
        journal.clone(),
        NonZeroUsize::MIN,
        true,
        promoted.clone(),
    )
    .await?;
    assert_eq!(
        recovered
            .execute(|state| {
                assert_eq!(state.0, 32);
                Ok::<_, ()>(2)
            })
            .await?,
        5
    );
    recovered.flush().await?;
    assert!(promoted.receive().await?.is_none());
    expected.push(Record {
        revision: 5,
        payload: "2".into(),
    });
    assert_eq!(journal.0.events.read(0, 5).await?, expected);
    tokio::time::sleep(IDLE + Duration::from_secs(1)).await;
    drop(recovered);
    assert!(journal.0.events.read(0, 5).await?.is_empty());
    let (restored, snapshot) = journal.restore::<Counter>().await?;
    assert_eq!((restored.revision, restored.state.0, snapshot), (5, 34, 5));
    eprintln!("Promoted replica redelivered all three receipts. Exact log payloads were verified before acknowledgement, event 5 was appended once, and idle cleanup preserved state 34.");
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI"]
async fn mongo_index_can_rebuild_after_compaction_and_ignore_late_updates() {
    use crate::projection::{MongoProjection, ProjectionStore};
    let client = mongodb::Client::with_uri_str(std::env::var("TEST_MONGODB_URI").unwrap())
        .await
        .unwrap();
    let db = client.database(&format!("test_projection_{}", ObjectId::new()));
    let journal = Journal::mongo(&db, "inventory/one").unwrap();
    let mut aggregate = Entity::<Counter>::open(journal.clone(), false);
    aggregate.execute(|_| Ok::<_, ()>(2)).await.unwrap();
    aggregate.execute(|_| Ok::<_, ()>(5)).await.unwrap();
    journal.checkpoint::<Counter>(true).await.unwrap();
    let view = MongoProjection(db.collection("inventorySearch"));
    let filter = doc! {"count":7};
    view.0
        .create_index(
            mongodb::IndexModel::builder()
                .keys(doc! {"count":1})
                .build(),
        )
        .await
        .unwrap();
    let rev = journal
        .project::<Counter>(&view, "one", |c| serde_json::json!({"count":c.0}))
        .await
        .unwrap();
    assert_eq!(rev, 2);
    view.put("one", 1, serde_json::json!({"count":2}))
        .await
        .unwrap();
    assert_eq!(view.0.count_documents(filter).await.unwrap(), 1);
    db.drop().await.unwrap();
}

#[cfg(feature = "elasticsearch")]
async fn put_with_mock_elastic_response(
    status: reqwest::StatusCode,
    headers: &str,
    body: &str,
) -> StoreResult<()> {
    use crate::projection::{elastic::ElasticsearchProjection, ProjectionStore};
    use std::time::Duration;
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
    };

    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let url = format!("http://{}/orders", listener.local_addr().unwrap());
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let view = ElasticsearchProjection::new(client, url.parse().unwrap()).unwrap();
    let serve = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(&mut socket);
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        assert_eq!(
            line,
            "PUT /orders/_doc/one?version=2&version_type=external HTTP/1.1\r\n"
        );
        let mut content_length = None;
        loop {
            line.clear();
            assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            let (name, value) = line.split_once(':').unwrap();
            if name.eq_ignore_ascii_case("content-length") {
                content_length = Some(value.trim().parse().unwrap());
            }
        }
        let mut request_body = vec![0; content_length.unwrap()];
        reader.read_exact(&mut request_body).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&request_body).unwrap(),
            serde_json::json!({"title":"blue jacket","revision":2})
        );
        let response = format!(
            "HTTP/1.1 {status}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{headers}\r\n{body}",
            body.len()
        );
        socket.write_all(response.as_bytes()).await.unwrap();
        socket.shutdown().await.unwrap();
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            view.put("one", 2, serde_json::json!({"title":"blue jacket"})),
            serve
        )
    })
    .await
    .expect("projection client and mock server should finish");
    result
}

#[cfg(feature = "elasticsearch")]
#[tokio::test]
async fn elastic_projection_rejects_unfollowed_redirects() {
    use reqwest::StatusCode;

    for status in [StatusCode::FOUND, StatusCode::TEMPORARY_REDIRECT] {
        let error = put_with_mock_elastic_response(status, "Location: /other-index\r\n", "")
            .await
            .expect_err("an unfollowed redirect must fail the write");
        assert!(error
            .to_string()
            .contains(&format!("HTTP {}", status.as_u16())));
    }
}

#[cfg(feature = "elasticsearch")]
#[tokio::test]
async fn elastic_projection_rejects_a_followed_redirect() {
    use crate::projection::{elastic::ElasticsearchProjection, ProjectionStore};
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
    };

    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let index = format!("http://{}/orders", listener.local_addr().unwrap());
    let server = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(&mut socket);
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        assert!(line.starts_with("PUT /orders/_doc/one?"));
        let mut length = 0;
        loop {
            line.clear();
            if reader.read_line(&mut line).await.unwrap() == 0 || line == "\r\n" {
                break;
            }
            if let Some((name, value)) = line.split_once(':') {
                if name.eq_ignore_ascii_case("content-length") {
                    length = value.trim().parse().unwrap();
                }
            }
        }
        reader.read_exact(&mut vec![0; length]).await.unwrap();
        socket
            .write_all(
                b"HTTP/1.1 303 See Other\r\nLocation: /status\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();
        socket.shutdown().await.unwrap();

        let (mut socket, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(&mut socket);
        line.clear();
        reader.read_line(&mut line).await.unwrap();
        assert_eq!(line, "GET /status HTTP/1.1\r\n");
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK")
            .await
            .unwrap();
    };
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let view = ElasticsearchProjection::new(client, index.parse().unwrap()).unwrap();
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(
            view.put("one", 2, serde_json::json!({"title":"redirected"})),
            server
        )
    })
    .await
    .unwrap();
    assert!(result.unwrap_err().to_string().contains("redirect"));
}

#[cfg(feature = "elasticsearch")]
#[tokio::test]
async fn elastic_projection_accepts_success_and_exact_version_conflict() {
    use reqwest::StatusCode;

    for status in [StatusCode::OK, StatusCode::CREATED] {
        put_with_mock_elastic_response(
            status,
            "",
            r#"{"_id":"one","_version":2,"result":"updated"}"#,
        )
        .await
        .unwrap();
    }
    for receipt in [
        "{}",
        r#"{"_id":"another","_version":2,"result":"updated"}"#,
        r#"{"_id":"one","_version":1,"result":"updated"}"#,
        r#"{"_id":"one","_version":2,"found":true}"#,
    ] {
        assert!(put_with_mock_elastic_response(StatusCode::OK, "", receipt)
            .await
            .is_err());
    }
    let version_conflict = r#"{"error":{"type":"version_conflict_engine_exception"}}"#;
    put_with_mock_elastic_response(StatusCode::CONFLICT, "", version_conflict)
        .await
        .unwrap();
    for body in [
        r#"{"error":{"type":"version_conflict_engine_exception_extra"}}"#,
        "invalid JSON",
    ] {
        assert!(
            put_with_mock_elastic_response(StatusCode::CONFLICT, "", body)
                .await
                .is_err()
        );
    }
    let error =
        put_with_mock_elastic_response(StatusCode::INTERNAL_SERVER_ERROR, "", version_conflict)
            .await
            .unwrap_err();
    assert_eq!(
        error.downcast_ref::<reqwest::Error>().unwrap().status(),
        Some(StatusCode::INTERNAL_SERVER_ERROR)
    );
}

#[cfg(feature = "elasticsearch")]
#[tokio::test]
#[ignore = "requires TEST_ELASTICSEARCH_URL"]
async fn elastic_index_supports_search_and_ignores_stale_revisions() {
    use crate::projection::{elastic::ElasticsearchProjection, ProjectionStore};
    let root = std::env::var("TEST_ELASTICSEARCH_URL").unwrap();
    let url = format!(
        "{}/test-projection-{}",
        root.trim_end_matches('/'),
        ObjectId::new()
    );
    let client = reqwest::Client::new();
    let view = ElasticsearchProjection::new(client.clone(), url.parse().unwrap()).unwrap();
    for (rev, title) in [(2, "blue jacket"), (1, "obsolete"), (2, "blue jacket")] {
        view.put("one", rev, serde_json::json!({"title":title}))
            .await
            .unwrap();
    }
    client
        .post(format!("{url}/_refresh"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let hits: serde_json::Value = client
        .post(format!("{url}/_search"))
        .json(&serde_json::json!({"query":{"match":{"title":"jacket"}}}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(hits["hits"]["hits"][0]["_source"]["revision"], 2);
    client
        .delete(url)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
}

#[derive(Default, Serialize, Deserialize)]
struct PayloadBytes(usize);

impl Aggregate for PayloadBytes {
    type Event = String;

    fn apply(&mut self, payload: String) -> StoreResult<()> {
        self.0 += payload.len();
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI and TEST_REDIS_URL"]
async fn oversized_write_behind_keeps_redis_queue_and_mongo_journal_usable() -> StoreResult<()> {
    use crate::queue::{RedisQueue, WriteQueue};
    use std::num::NonZeroUsize;
    let client = mongodb::Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
    let name = format!("test_admission_{}", ObjectId::new());
    let db = client.database(&name);
    let journal = Journal::mongo(&db, "bounded")?;
    let queue = Arc::new(RedisQueue::connect(&std::env::var("TEST_REDIS_URL")?, &name, 0).await?);
    let mut writer = Entity::<PayloadBytes>::write_behind_with_queue(
        journal.clone(),
        NonZeroUsize::MIN,
        false,
        queue.clone(),
    )
    .await?;
    let max = mongo_event_max_payload_bytes("bounded").unwrap();
    let error = writer
        .execute(|_| Ok::<_, ()>("x".repeat(max - 1)))
        .await
        .unwrap_err();
    let CommandError::Unavailable(error) = error else {
        panic!("expected a storage limit")
    };
    let large = error.downcast_ref::<MongoEventTooLarge>().unwrap();
    assert_eq!(
        (large.payload_bytes, large.max_payload_bytes),
        (max + 1, Some(max))
    );
    assert!(queue.receive().await?.is_none());
    assert_eq!(journal.0.events.head().await?, 0);
    assert_eq!(
        writer
            .execute(|state| {
                assert_eq!(state.0, 0);
                Ok::<_, ()>("ok".to_string())
            })
            .await?,
        1
    );
    writer.flush().await?;
    drop(writer);
    let reopened = Entity::<PayloadBytes>::write_behind_with_queue(
        journal.clone(),
        NonZeroUsize::MIN,
        false,
        queue,
    )
    .await?;
    reopened.flush().await?;
    assert_eq!(journal.restore::<PayloadBytes>().await?.0.state.0, 2);
    db.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI"]
async fn mongo_payloads_roll_by_bytes_and_reject_oversize_before_writing() {
    use mongodb::{
        event::{command::CommandEvent, EventHandler},
        options::{Acknowledgment, ClientOptions, CollectionOptions, ReadConcern, WriteConcern},
    };
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    use std::time::{Duration, Instant};

    let writes = Arc::new(AtomicUsize::new(0));
    let mut options = ClientOptions::parse(std::env::var("TEST_MONGODB_URI").unwrap())
        .await
        .unwrap();
    let counter = writes.clone();
    options.command_event_handler = Some(EventHandler::callback(move |event| match event {
        CommandEvent::Started(event)
            if matches!(event.command_name.as_str(), "update" | "findAndModify") =>
        {
            counter.fetch_add(1, Relaxed);
        }
        _ => {}
    }));
    let client = mongodb::Client::with_options(options).unwrap();
    let db = client.database(&format!("test_mongo_size_{}", ObjectId::new()));
    let logs = db.collection_with_options::<mongodb::bson::Document>(
        "eventStreams",
        CollectionOptions::builder()
            .read_concern(ReadConcern::majority())
            .write_concern(
                WriteConcern::builder()
                    .w(Acknowledgment::Majority)
                    .journal(true)
                    .w_timeout(Duration::from_secs(4))
                    .build(),
            )
            .build(),
    );
    let journal = Journal::mongo(&db, "size").unwrap();
    let events = &journal.0.events;
    let event = "a".repeat(1024 * 1024);
    let payload = serde_json::to_string(&event).unwrap();
    let iterations = 32_i64;

    // Reproduce the v0.3.0 append sequence using its collection and BSON layout.
    let legacy = doc! {"stream": "old!", "bucket": -1_i64};
    let before = writes.load(Relaxed);
    // Warm the same client's connections before measuring the first write.
    db.run_command(doc! {"ping": 1}).await.unwrap();
    let start = Instant::now();
    logs.update_one(
        doc! {"_id": &legacy},
        doc! {"$setOnInsert": {"revision": 0_i64, "events": []}},
    )
    .upsert(true)
    .await
    .unwrap();
    let mut legacy_appends = 0;
    for expected in 0..iterations {
        if expected == 15 {
            eprintln!(
                "v0.3.0 first 15 appends: {} write commands, elapsed {:?}",
                writes.load(Relaxed) - before,
                start.elapsed()
            );
        }
        let next = expected + 1;
        let write = logs
            .update_one(
                doc! {"_id": &legacy, "revision": expected},
                doc! {
                    "$set": {"revision": next},
                    "$push": {"events": {"revision": next, "payload": &payload}}
                },
            )
            .await;
        match write {
            Ok(result) => {
                assert_eq!(result.matched_count, 1);
                legacy_appends += 1;
            }
            Err(error) => {
                assert!(error.to_string().contains("17419"), "{error}");
                break;
            }
        }
    }
    let legacy_write_time = start.elapsed();
    let legacy_writes = writes.load(Relaxed) - before;
    assert_eq!(legacy_appends, 15);
    let legacy_journal = Journal::mongo(&db, "old!").unwrap();
    let start = Instant::now();
    let (legacy_state, _) = legacy_journal.restore::<PayloadBytes>().await.unwrap();
    let legacy_read_time = start.elapsed();
    assert_eq!(legacy_state.revision, legacy_appends);
    assert_eq!(legacy_state.state.0, event.len() * legacy_appends as usize);
    eprintln!(
        "v0.3.0: {legacy_appends} appends, {legacy_writes} write commands, {} payload bytes replayed, append {:?}, restore {:?}",
        payload.len() * legacy_appends as usize, legacy_write_time, legacy_read_time
    );

    let before = writes.load(Relaxed);
    let start = Instant::now();
    for expected in 0..legacy_appends {
        assert!(events.append(expected, &payload).await.unwrap());
    }
    let prefix_write_time = start.elapsed();
    let prefix_writes = writes.load(Relaxed) - before;
    let start = Instant::now();
    let (prefix, _) = journal.restore::<PayloadBytes>().await.unwrap();
    assert_eq!(
        (prefix.revision, prefix.state.0),
        (legacy_state.revision, legacy_state.state.0)
    );
    eprintln!(
        "byte-bound first {legacy_appends} appends: {prefix_writes} write commands, {} payload bytes replayed, append {prefix_write_time:?}, restore {:?}",
        payload.len() * legacy_appends as usize,
        start.elapsed()
    );
    let before_tail = writes.load(Relaxed);
    let start = Instant::now();
    for expected in legacy_appends..iterations {
        assert!(events.append(expected, &payload).await.unwrap());
    }
    let write_time = prefix_write_time + start.elapsed();
    let command_count = prefix_writes + writes.load(Relaxed) - before_tail;
    let start = Instant::now();
    let (state, _) = journal.restore::<PayloadBytes>().await.unwrap();
    let read_time = start.elapsed();
    assert_eq!(state.revision, iterations);
    assert_eq!(state.state.0, event.len() * iterations as usize);
    eprintln!(
        "byte-bound: {iterations} appends, {command_count} write commands, {} payload bytes replayed, append {write_time:?}, restore {read_time:?}",
        payload.len() * iterations as usize
    );
    let mut after = 0;
    while after < iterations {
        let page = events.read(after, iterations).await.unwrap();
        assert!(!page.is_empty());
        for record in page {
            after += 1;
            assert_eq!(record.revision, after);
            assert_eq!(record.payload, payload);
        }
    }
    assert_eq!(after, iterations);

    let stream = "边界";
    let boundary = Journal::mongo(&db, stream).unwrap();
    let events = &boundary.0.events;
    let max = mongo_event_max_payload_bytes(stream).unwrap();
    let oversized = format!("{}é", "a".repeat(max - 1));
    let before = writes.load(Relaxed);
    let error = events.append(0, &oversized).await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<MongoEventTooLarge>(),
        Some(&MongoEventTooLarge {
            payload_bytes: max + 1,
            max_payload_bytes: Some(max),
        }),
    );
    assert_eq!(writes.load(Relaxed), before);
    assert_eq!(events.head().await.unwrap(), 0);
    let at_limit = &oversized[..max - 1];
    let at_limit = format!("{at_limit}a");
    let before = writes.load(Relaxed);
    assert!(events.append(0, &at_limit).await.unwrap());
    assert_eq!(writes.load(Relaxed) - before, 1);
    assert!(events.append(1, &at_limit).await.unwrap());
    let before = writes.load(Relaxed);
    assert!(events
        .append(2, &oversized)
        .await
        .unwrap_err()
        .is::<MongoEventTooLarge>());
    assert_eq!(writes.load(Relaxed), before);
    assert!(events.append(2, "small").await.unwrap());
    assert_eq!(events.read(0, 3).await.unwrap()[0].payload, at_limit);
    assert_eq!(events.read(1, 3).await.unwrap()[0].payload, at_limit);
    assert_eq!(events.read(2, 3).await.unwrap()[0].payload, "small");
    eprintln!("Exact MongoDB limit for the six-byte stream ID: {max} payload bytes");

    // A small event can fit in the page that a larger competitor needs to seal.
    let racing = Journal::mongo(&db, "racing").unwrap();
    let racing = &racing.0.events;
    let nearly_full = "b".repeat(mongo_event_max_payload_bytes("racing").unwrap() - 128);
    assert!(racing.append(0, &nearly_full).await.unwrap());
    let large = "c".repeat(256);
    let (big, small) = tokio::join!(racing.append(1, &large), racing.append(1, "small"));
    let (big, small) = (big.unwrap(), small.unwrap());
    assert_ne!(big, small);
    assert_eq!(racing.head().await.unwrap(), 2);
    assert_eq!(
        racing.read(1, 2).await.unwrap(),
        [Record {
            revision: 2,
            payload: if big { large } else { "small".into() },
        }]
    );

    // A v0.3.0 head can occupy the full BSON budget and hold a payload larger
    // than the new layout's per-event limit.
    let legacy_stream = "max!";
    let legacy_id = doc! {"stream": legacy_stream, "bucket": -1_i64};
    let mut legacy_head = doc! {
        "_id": legacy_id, "revision": 1_i64, "events": [{"revision": 1_i64, "payload": ""}]
    };
    let legacy_overhead = mongodb::bson::serialize_to_vec(&legacy_head).unwrap().len();
    let legacy_payload = "b".repeat(16 * 1024 * 1024 - legacy_overhead);
    legacy_head.insert(
        "events",
        vec![doc! {"revision": 1_i64, "payload": &legacy_payload}],
    );
    logs.insert_one(legacy_head).await.unwrap();
    let legacy = Journal::mongo(&db, legacy_stream).unwrap();
    assert!(legacy.0.events.append(1, "spare").await.unwrap());
    assert_eq!(
        legacy.0.events.read(0, 2).await.unwrap()[0].payload,
        legacy_payload
    );
    assert_eq!(
        legacy.0.events.read(1, 2).await.unwrap()[0].payload,
        "spare"
    );
    db.drop().await.unwrap();
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI"]
async fn mongo_first_append_races_and_resumes_an_empty_head() -> StoreResult<()> {
    let client = mongodb::Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
    let db = client.database(&format!("test_mongo_first_{}", ObjectId::new()));
    let logs = db.collection::<mongodb::bson::Document>("eventStreams");
    // A prior writer could exit between initializing its head and appending event one.
    logs.insert_one(doc! {
        "_id": {"stream": "interrupted", "bucket": -1_i64},
        "revision": 0_i64, "pageAfter": 0_i64, "sealed": false,
        "events": [], "prunedThrough": 0_i64
    })
    .await?;

    for stream in ["fresh", "interrupted"] {
        let journal = Journal::mongo(&db, stream)?;
        let events = &journal.0.events;
        assert_eq!(journal.restore::<Counter>().await?.0.revision, 0);
        let (one, two) = tokio::join!(events.append(0, "1"), events.append(0, "2"));
        let (one, two) = (one?, two?);
        assert_ne!(one, two, "{stream} must accept exactly one writer");
        for payload in ["1", "2"] {
            assert!(!events.append(0, payload).await?);
        }
        let winner = if one { 1 } else { 2 };
        assert_eq!(events.head().await?, 1);
        assert_eq!(
            events.read(0, 2).await?,
            [Record {
                revision: 1,
                payload: winner.to_string()
            }]
        );
        let (restored, _) = journal.restore::<Counter>().await?;
        assert_eq!((restored.revision, restored.state.0), (1, winner));
    }
    db.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI"]
async fn mongo_legacy_pages_recover_and_roll_over_with_concurrent_writers() {
    let client = mongodb::Client::with_uri_str(std::env::var("TEST_MONGODB_URI").unwrap())
        .await
        .unwrap();
    let db = client.database(&format!("test_mongo_legacy_{}", ObjectId::new()));
    let logs = db.collection::<mongodb::bson::Document>("eventStreams");
    let stream = "legacy";
    let end = PAGE as i64 * 2;
    let old_page = |from, through| {
        (from..=through)
            .map(|revision| doc! {"revision": revision, "payload": "1"})
            .collect::<Vec<_>>()
    };
    let old_head = doc! {"stream": stream, "bucket": -1_i64};
    let old_tail = old_page(PAGE as i64 + 1, end);
    logs.insert_many([
        doc! {"_id": {"stream": stream, "bucket": 0_i64}, "events": old_page(1_i64, PAGE as i64)},
        // An interrupted v0.3.0 rollover can leave an archive and head for the same page.
        doc! {"_id": {"stream": stream, "bucket": 1_i64}, "events": &old_tail},
        doc! {"_id": &old_head, "revision": end, "events": &old_tail},
    ])
    .await
    .unwrap();
    let snapshot = PAGE as i64 - 1;
    db.collection::<mongodb::bson::Document>("stateSnapshots")
        .insert_one(doc! {
            "_id": stream, "eventStore": "mongo", "revision": snapshot,
            "payload": snapshot.to_string()
        })
        .await
        .unwrap();
    let journal = Journal::mongo(&db, stream).unwrap();
    let (state, loaded) = journal.restore::<Counter>().await.unwrap();
    assert_eq!(
        (state.revision, state.state.0, loaded),
        (end, end, snapshot)
    );
    let events = &journal.0.events;
    let (left, right) = tokio::join!(events.append(end, "2"), events.append(end, "3"));
    let (left, right) = (left.unwrap(), right.unwrap());
    assert_ne!(left, right);
    let increment = if left { 2 } else { 3 };
    assert_eq!(events.head().await.unwrap(), end + 1);
    assert_eq!(
        journal.restore::<Counter>().await.unwrap().0.state.0,
        end + increment
    );

    // Stop after sealing a new-format page and then race the retries.
    logs.update_one(
        doc! {"_id": &old_head, "revision": end + 1},
        doc! {"$set": {"sealed": true}},
    )
    .await
    .unwrap();
    let (left, right) = tokio::join!(events.append(end + 1, "4"), events.append(end + 1, "5"));
    let (left, right) = (left.unwrap(), right.unwrap());
    assert_ne!(left, right);
    let tip_increment = if left { 4 } else { 5 };
    let total = end + increment + tip_increment;
    let tip = [Record {
        revision: end + 2,
        payload: tip_increment.to_string(),
    }];
    // Standalone checkpointing removes older events and keeps the tip for redelivery.
    assert!(journal.checkpoint::<Counter>(true).await.unwrap());
    assert!(journal.checkpoint::<Counter>(true).await.unwrap());
    assert!(journal.checkpoint::<Counter>(true).await.unwrap());
    assert!(!journal.checkpoint::<Counter>(true).await.unwrap());
    assert_eq!(logs.count_documents(doc! {}).await.unwrap(), 1);
    assert_eq!(events.head().await.unwrap(), end + 2);
    assert!(events.read(0, end + 1).await.unwrap().is_empty());
    assert_eq!(events.read(0, end + 2).await.unwrap(), tip);

    // Simulate a losing writer which reaches its archive upsert after cleanup.
    logs.insert_one(doc! {
        "_id": {"stream": stream, "through": end + 1},
        "events": [{"revision": end + 1, "payload": increment.to_string()}]
    })
    .await
    .unwrap();
    assert_eq!(events.read(0, end + 2).await.unwrap(), tip);
    assert!(journal.checkpoint::<Counter>(true).await.unwrap());
    assert_eq!(logs.count_documents(doc! {}).await.unwrap(), 1);
    assert!(events.append(end + 2, "6").await.unwrap());
    let (state, loaded) = journal.restore::<Counter>().await.unwrap();
    assert_eq!(
        (state.revision, state.state.0, loaded),
        (end + 3, total + 6, end + 2)
    );
    db.drop().await.unwrap();
}
