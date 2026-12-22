use super::*;
use chrono_kameo_es::{projection::ProjectionStore, EventStore, Record};
use mongodb::bson::oid::ObjectId;
use std::{sync::Arc, time::Instant};

#[test]
fn only_positive_confirmed_shipments_can_be_notified() {
    for revision in [-1, 0] {
        assert!(shipment_notice("x", Shipment::Committed(revision)).is_err());
        assert!(shipment_notice(
            "x",
            Shipment::Restored {
                shipped: true,
                revision
            }
        )
        .is_err());
    }
    assert!(shipment_notice(
        "x",
        Shipment::Restored {
            shipped: false,
            revision: 1
        }
    )
    .is_err());
}

async fn commit_without_notice(db: &Database, id: &str) -> StoreResult<Journal> {
    let journal = Journal::mongo(db, &order_stream(id))?;
    assert_eq!(
        ship_and_flush(Entity::open(journal.clone(), false)).await?,
        1
    );
    Ok(journal)
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI and TEST_REDIS_URL"]
async fn empty_projection_leaves_provider_choice_to_the_writer() -> StoreResult<()> {
    let client = Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
    let db = client.database(&format!("test_unbound_{}", ObjectId::new()));
    let view = order_projection(&db).await?;
    let mongo = HashMap::new();
    let redis = HashMap::from([
        ("EVENT_STORE_PROVIDER".into(), "redis".into()),
        ("REDIS_URL".into(), std::env::var("TEST_REDIS_URL")?),
    ]);
    for (id, reader, writer) in [("one", &mongo, &redis), ("two", &redis, &mongo)] {
        let initial = order_journal(&db, id, reader)?;
        assert_eq!(project_order(&initial, &view, id).await?, 0);
        let error = initial
            .project_at_least::<Order>(&view, id, 1, summary)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("behind requested revision"));
        assert_eq!(get(&db, id, 0).await?, QueryResult::Missing);
        let binding = order_bindings(&db)
            .find_one(doc! {"_id": order_stream(id)})
            .await?;
        let chosen = order_journal(&db, id, writer)?;
        let shipment = ship_and_flush(Entity::open(chosen.clone(), false)).await;
        assert!(
            binding.is_none(),
            "unexpected {binding:?}, first ship returned {shipment:?}"
        );
        assert_eq!(shipment?, 1);
        assert!(project_order(&initial, &view, id).await.is_err());
        assert_eq!(project_order(&chosen, &view, id).await?, 1);
        assert_eq!(
            get(&db, id, 1).await?,
            QueryResult::Ready {
                revision: 1,
                value: Summary { shipped: true },
            }
        );
    }
    let mut conn = redis::Client::open(redis["REDIS_URL"].as_str())?
        .get_multiplexed_async_connection()
        .await?;
    redis::cmd("DEL")
        .arg(format!(
            "chrono:events:v1:{}:{}",
            db.name(),
            order_stream("one")
        ))
        .query_async::<()>(&mut conn)
        .await?;
    db.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI and TEST_REDIS_URL"]
async fn cqrs_old_notice_and_recovery_cannot_reverse_a_live_projection() -> StoreResult<()> {
    let client = Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
    let db = client.database(&format!("test_projection_race_{}", ObjectId::new()));
    let url = std::env::var("TEST_REDIS_URL")?;
    let notices = notices(&db, &url).await?;
    let view = order_projection(&db).await?;
    let id = "race";
    let journal = commit_without_notice(&db, id).await?;
    assert_eq!(project_order(&journal, &view, id).await?, 1);
    notices
        .publish(&Notice {
            id: id.into(),
            revision: 1,
        })
        .await?;
    // Seed compacted history and a new tail directly, outside shipment handling.
    let (mut order, _) = journal.restore::<Order>().await?;
    assert!(journal.commit(&mut order, Event::Shipped).await?);
    journal.checkpoint::<Order>(true).await?;
    assert!(journal.0.events.read(0, 1).await?.is_empty());
    assert!(journal.commit(&mut order, Event::Shipped).await?);
    assert_eq!(get(&db, id, 3).await?, QueryResult::Behind { revision: 1 });

    let settings = || Ok(HashMap::new());
    let (old, live, recovery) = tokio::join!(
        project_next(&db, &notices, &view, IDLE),
        journal.project_at_least::<Order>(&view, id, 3, summary),
        recover_on_start(&db, &view, &settings, NonZeroU32::MIN, |_| {}),
    );
    assert_eq!(old?, Some(3));
    assert_eq!(live?, 3);
    assert_eq!(recovery?, 1);
    // A delayed writer already holding a stale snapshot must also be harmless.
    view.put(id, 1, json!({"shipped":false})).await?;
    assert_eq!(
        get(&db, id, 3).await?,
        QueryResult::Ready {
            revision: 3,
            value: Summary { shipped: true }
        }
    );
    assert_eq!(
        recover_on_start(&db, &view, &settings, NonZeroU32::MIN, |batch| {
            assert_eq!(batch.counts.current, 1);
            assert_eq!(batch.counts.repaired, 0);
        })
        .await?,
        1
    );
    assert_eq!(journal.0.events.head().await?, 3);
    cleanup(&db, &url).await
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI"]
async fn cqrs_bounded_recovery_continues_after_read_and_write_failures() -> StoreResult<()> {
    let client = Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
    let db = client.database(&format!("test_batches_{}", ObjectId::new()));
    let view = order_projection(&db).await?;
    let settings = || Ok(HashMap::new());
    let limit = NonZeroU32::new(2).unwrap();
    let empty = Journal::mongo(&db, "order/a")?;
    assert_eq!(empty.restore::<Order>().await?.0.revision, 0);
    for id in ["b", "c", "d", "e"] {
        commit_without_notice(&db, id).await?;
    }
    // A corrupt projection must fail decoding even when another order is writable.
    view.0
        .insert_one(doc! {"_id":"b", "revision":1_i64, "shipped":"corrupt"})
        .await?;
    db.run_command(doc! {"collMod":"orderSummary","validator":{"_id":{"$ne":"c"}}})
        .await?;
    let first = reconcile_batch(&db, &view, &settings, None, limit).await?;
    assert_eq!(first.last_stream.as_deref(), Some("order/b"));
    assert_eq!(
        first.counts,
        BatchCounts {
            scanned: 2,
            repaired: 0,
            failed: 1,
            current: 0
        }
    );
    assert!(first.first_failure.as_deref().unwrap().contains("order/b"));
    assert_eq!(get(&db, "a", 0).await?, QueryResult::Missing);
    assert_eq!(get(&db, "d", 0).await?, QueryResult::Missing);
    // This binding has already passed the scan position. No notice or second command follows.
    let late = commit_without_notice(&db, "a").await?;
    let second =
        reconcile_batch(&db, &view, &settings, first.last_stream.as_deref(), limit).await?;
    assert_eq!(second.last_stream.as_deref(), Some("order/d"));
    assert_eq!(
        second.counts,
        BatchCounts {
            scanned: 2,
            repaired: 1,
            failed: 1,
            current: 0
        }
    );
    assert!(second.first_failure.as_deref().unwrap().contains("order/c"));
    assert_eq!(get(&db, "e", 0).await?, QueryResult::Missing);
    let third =
        reconcile_batch(&db, &view, &settings, second.last_stream.as_deref(), limit).await?;
    assert_eq!(third.last_stream.as_deref(), Some("order/e"));
    assert_eq!(
        third.counts,
        BatchCounts {
            scanned: 1,
            repaired: 1,
            failed: 0,
            current: 0
        }
    );
    assert_eq!(get(&db, "c", 0).await?, QueryResult::Missing);
    assert_eq!(get(&db, "a", 0).await?, QueryResult::Missing);

    let mut failures = 0;
    let mut last = None;
    let error = recover_on_start(&db, &view, &settings, limit, |batch| {
        failures += batch.counts.failed;
        last.clone_from(&batch.last_stream);
    })
    .await
    .unwrap_err();
    assert!(error.to_string().contains("order/b"));
    assert_eq!(failures, 2);
    assert_eq!(last.as_deref(), Some("order/e"));
    assert_eq!(
        get(&db, "a", 1).await?,
        QueryResult::Ready {
            revision: 1,
            value: Summary { shipped: true }
        }
    );

    db.run_command(doc! {"collMod":"orderSummary","validator":{}})
        .await?;
    view.0.delete_one(doc! {"_id":"b"}).await?;
    let mut batches = Vec::new();
    assert_eq!(
        recover_on_start(&db, &view, &settings, limit, |b| batches.push(b.counts)).await?,
        5
    );
    assert_eq!(batches.len(), 3);
    assert_eq!(batches.iter().map(|b| b.repaired).sum::<usize>(), 2);
    assert_eq!(batches.iter().map(|b| b.current).sum::<usize>(), 3);
    assert_eq!(
        view.0
            .count_documents(doc! {"revision":1_i64,"shipped":true})
            .await?,
        5
    );
    assert_eq!(late.0.events.head().await?, 1);
    db.drop().await?;
    Ok(())
}

// Inject a lost reply only after the real journal has made the event durable.
struct LostReply(Arc<dyn EventStore>);

#[async_trait::async_trait]
impl EventStore for LostReply {
    async fn head(&self) -> StoreResult<i64> {
        self.0.head().await
    }

    async fn append(&self, expected: i64, payload: &str) -> StoreResult<bool> {
        assert!(self.0.append(expected, payload).await?);
        Err("lost append reply".into())
    }

    async fn read(&self, after: i64, through: i64) -> StoreResult<Vec<Record>> {
        self.0.read(after, through).await
    }

    async fn prune(&self, through: i64) -> StoreResult<bool> {
        self.0.prune(through).await
    }
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI and TEST_REDIS_URL"]
async fn cqrs_recovers_unknown_commit_flush_and_notification() -> StoreResult<()> {
    let client = Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
    let db = client.database(&format!("test_receipts_{}", ObjectId::new()));
    let url = std::env::var("TEST_REDIS_URL")?;
    let notices = notices(&db, &url).await?;
    let view = order_projection(&db).await?;

    for id in ["append", "flush"] {
        let mut journal = Journal::mongo(&db, &order_stream(id))?;
        journal.0.events = Arc::new(LostReply(journal.0.events));
        let entity = if id == "flush" {
            Entity::write_behind(journal.clone(), NonZeroUsize::MIN, false).await?
        } else {
            Entity::open(journal.clone(), false)
        };
        let failure = submit_entity(&journal, entity, &notices, id)
            .await
            .unwrap_err();
        let SubmitError::CommitUnknown { id: original, .. } = failure else {
            panic!("expected unknown commit, got {failure:?}");
        };
        assert_eq!(original, id);
        assert_eq!(journal.0.events.head().await?, 1);
        assert_eq!(project_next(&db, &notices, &view, IDLE).await?, None);
        assert_eq!(get(&db, id, 0).await?, QueryResult::Missing);
        let receipt = submit(&db, &notices, &original).await?;
        assert_eq!(
            receipt,
            Notice {
                id: original,
                revision: 1
            }
        );
        assert_eq!(project_next(&db, &notices, &view, IDLE).await?, Some(1));
        assert_eq!(journal.0.events.head().await?, 1);
    }

    // XADD fails on a non-stream key. The command must remain reclaimable.
    let commands = commands(&db, &url).await?;
    let id = "publish";
    let queued = enqueue(&commands, id).await?;
    let mut conn = redis::Client::open(url.as_str())?
        .get_multiplexed_async_connection()
        .await?;
    let blocked_key = key(&db, "blocked");
    let blocked = RedisStream::connect(&url, &blocked_key).await?;
    redis::cmd("SET")
        .arg(&blocked_key)
        .arg("unavailable")
        .query_async::<()>(&mut conn)
        .await?;
    let failure = consume(&db, &commands, &blocked, IDLE).await.unwrap_err();
    let SubmitError::NotificationUnknown { committed, .. } = failure else {
        panic!("expected unconfirmed publication, got {failure:?}");
    };
    assert_eq!(
        committed,
        Notice {
            id: queued.id,
            revision: 1
        }
    );
    assert_eq!(
        get(&db, &committed.id, committed.revision).await?,
        QueryResult::Missing
    );
    assert_eq!(
        consume(&db, &commands, &notices, Duration::ZERO).await?,
        Some(committed)
    );
    assert_eq!(project_next(&db, &notices, &view, IDLE).await?, Some(1));
    assert_eq!(
        Journal::mongo(&db, &order_stream(id))?
            .0
            .events
            .head()
            .await?,
        1
    );
    redis::cmd("DEL")
        .arg(blocked_key)
        .query_async::<()>(&mut conn)
        .await?;
    cleanup(&db, &url).await
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI and TEST_REDIS_URL"]
async fn cqrs_concurrent_submit_ships_once_and_replays_both_notices() -> StoreResult<()> {
    let client = Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
    let db = client.database(&format!("test_race_{}", ObjectId::new()));
    let url = std::env::var("TEST_REDIS_URL")?;
    let notices = notices(&db, &url).await?;
    let view = order_projection(&db).await?;
    let id = "same/order";
    let journal = Journal::mongo(&db, &order_stream(id))?;
    let (first, second) = tokio::join!(submit(&db, &notices, id), submit(&db, &notices, id));
    for receipt in [first?, second?] {
        assert_eq!(
            receipt,
            Notice {
                id: id.into(),
                revision: 1
            }
        );
        assert_eq!(project_next(&db, &notices, &view, IDLE).await?, Some(1));
    }
    assert_eq!(project_next(&db, &notices, &view, IDLE).await?, None);
    assert!(matches!(
        ship_and_flush(Entity::open(journal.clone(), false)).await,
        Err(CommandError::Rejected("already shipped"))
    ));
    assert_eq!(journal.0.events.head().await?, 1);
    assert_eq!(
        get(&db, id, 1).await?,
        QueryResult::Ready {
            revision: 1,
            value: Summary { shipped: true }
        }
    );
    cleanup(&db, &url).await
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI and TEST_REDIS_URL"]
async fn cqrs_replays_abandoned_commands_and_failed_projections() -> StoreResult<()> {
    let client = Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
    let db = client.database(&format!("test_cqrs_{}", ObjectId::new()));
    let url = std::env::var("TEST_REDIS_URL")?;
    let commands = commands(&db, &url).await?;
    let notices = notices(&db, &url).await?;
    let view = order_projection(&db).await?;
    let id = "retry";
    let journal = Journal::mongo(&db, "order/retry")?;
    let queued = enqueue(&commands, id).await?;
    assert_eq!(queued.id, id);
    assert!(!queued.message_id.is_empty());
    assert_eq!(journal.0.events.head().await?, 0);
    let abandoned = commands.receive("shipping", "first", IDLE).await?.unwrap();
    ship_order(Entity::open(journal.clone(), false)).await?;
    drop(abandoned);
    assert_eq!(view.get::<Summary>(id, 1).await?, QueryResult::Missing);
    assert_eq!(
        consume(&db, &commands, &notices, Duration::ZERO).await?,
        Some(Notice {
            id: id.into(),
            revision: 1,
        })
    );
    assert_eq!(journal.0.events.head().await?, 1);
    assert_eq!(
        consume(&db, &commands, &notices, Duration::ZERO).await?,
        None
    );

    db.run_command(doc! {"collMod":"orderSummary","validator":{"shipped":false}})
        .await?;
    assert!(project_next(&db, &notices, &view, IDLE).await.is_err());
    db.run_command(doc! {"collMod":"orderSummary","validator":{}})
        .await?;
    assert_eq!(
        project_next(&db, &notices, &view, Duration::ZERO).await?,
        Some(1)
    );
    assert_eq!(
        view.get::<Summary>(id, 2).await?,
        QueryResult::Behind { revision: 1 }
    );
    assert!(view.get::<Summary>(id, -1).await.is_err());

    // A notification ahead of the journal must stay pending, even for a nonempty stream.
    notices
        .publish(&Notice {
            id: id.into(),
            revision: 2,
        })
        .await?;
    assert!(project_next(&db, &notices, &view, IDLE).await.is_err());
    let (mut current, _) = journal.restore::<Order>().await?;
    assert!(journal.commit(&mut current, Event::Shipped).await?);
    assert_eq!(
        project_next(&db, &notices, &view, Duration::ZERO).await?,
        Some(2)
    );
    notices
        .publish(&Notice {
            id: id.into(),
            revision: 1,
        })
        .await?;
    assert_eq!(project_next(&db, &notices, &view, IDLE).await?, Some(2));
    assert_eq!(
        project_next(&db, &notices, &view, Duration::ZERO).await?,
        None
    );
    assert_eq!(
        view.get::<Summary>(id, 1).await?,
        QueryResult::Ready {
            revision: 2,
            value: Summary { shipped: true }
        }
    );
    cleanup(&db, &url).await
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI and TEST_REDIS_URL"]
async fn cqrs_measures_commits_projections_and_queries() -> StoreResult<()> {
    use super::super::acceptance::batch;
    let client = Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
    let db = client.database(&format!("test_cqrs_{}", ObjectId::new()));
    let url = std::env::var("TEST_REDIS_URL")?;
    let notices = notices(&db, &url).await?;
    let view = order_projection(&db).await?;
    batch("cqrs/submit", async |i| {
        let id = i.to_string();
        let receipt = submit(&db, &notices, &id).await?;
        assert_eq!(receipt, Notice { id, revision: 1 });
        Ok(())
    })
    .await?;
    batch("cqrs/project", async |_| {
        assert_eq!(project_next(&db, &notices, &view, IDLE).await?, Some(1));
        Ok(())
    })
    .await?;
    batch("cqrs/get", async |i| {
        assert_eq!(
            get(&db, &i.to_string(), 1).await?,
            QueryResult::Ready {
                revision: 1,
                value: Summary { shipped: true }
            }
        );
        Ok(())
    })
    .await?;
    cleanup(&db, &url).await
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI"]
async fn cqrs_measures_bounded_catchup_and_current_round() -> StoreResult<()> {
    use mongodb::{
        event::{command::CommandEvent, EventHandler},
        options::ClientOptions,
    };
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    let mut options = ClientOptions::parse(std::env::var("TEST_MONGODB_URI")?).await?;
    let counts = Arc::new([const { AtomicUsize::new(0) }; 3]);
    let counters = counts.clone();
    options.command_event_handler = Some(EventHandler::callback(move |event| {
        if let CommandEvent::Started(event) = event {
            let index = match event.command_name.as_str() {
                "find" | "getMore" | "aggregate" | "count" => 0,
                "findAndModify" => 1,
                "update" => 2,
                _ => return,
            };
            counters[index].fetch_add(1, Relaxed);
        }
    }));
    let client = Client::with_options(options)?;
    let db = client.database(&format!("test_round_{}", ObjectId::new()));
    let view = order_projection(&db).await?;
    let settings = || Ok(HashMap::new());
    let limit = NonZeroU32::new(8).unwrap();
    for index in 0..32 {
        let id = format!("o{index:02}");
        let journal = commit_without_notice(&db, &id).await?;
        if index % 2 == 0 {
            project_order(&journal, &view, &id).await?;
        }
    }
    assert_eq!(view.0.count_documents(doc! {}).await?, 16);
    for missing in [16, 0] {
        for counter in counts.iter() {
            counter.store(0, Relaxed);
        }
        let mut repaired = 0;
        let mut batches = 0;
        let start = Instant::now();
        let total = recover_on_start(&db, &view, &settings, limit, |batch| {
            assert_eq!(batch.counts.scanned, 8);
            assert_eq!(batch.counts.failed, 0);
            repaired += batch.counts.repaired;
            batches += 1;
        })
        .await?;
        let elapsed = start.elapsed();
        let [reads, bindings, writes] = counts.each_ref().map(|counter| counter.load(Relaxed));
        assert_eq!(bindings, 0, "projection must not claim the journal");
        assert_eq!(
            (total, batches, repaired, writes),
            (32, 4, missing, missing)
        );
        assert_eq!(
            view.0
                .count_documents(doc! {"shipped":true, "revision":1_i64})
                .await?,
            32
        );
        println!(
            "{}",
            json!({
                "phase":"cqrs/recover", "orders":total, "missing":missing, "batches":batches,
                "read_commands":reads, "binding_find_and_modify":bindings, "summary_updates":writes,
                "max_binding_rows":limit.get(), "max_orders_in_replay":1,
                "max_events_per_page":chrono_kameo_es::PAGE, "wall_us":elapsed.as_micros()
            })
        );
    }
    db.drop().await?;
    Ok(())
}

async fn cleanup(db: &Database, url: &str) -> StoreResult<()> {
    let mut conn = redis::Client::open(url)?
        .get_multiplexed_async_connection()
        .await?;
    redis::cmd("DEL")
        .arg(key(db, "ship"))
        .arg(key(db, "project"))
        .query_async::<()>(&mut conn)
        .await?;
    db.drop().await?;
    Ok(())
}
