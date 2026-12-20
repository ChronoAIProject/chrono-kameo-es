use super::*;

#[test]
fn utc_dates_and_receipts() {
    assert!(daily::midnight("2025-02-29").is_err());
    assert_eq!(
        daily::midnight("2024-03-01").unwrap() - daily::midnight("2024-02-29").unwrap(),
        86_400_000
    );
    assert_eq!(policy::record(None, 10, 5), Some((15, true)));
    assert_eq!(policy::record(Some(5), 10, 5), Some((10, false)));
    assert_eq!(policy::record(Some(4), 10, 5), None);
    assert_eq!(policy::record(None, i64::MAX as u64, 1), None);
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI"]
async fn recover_daily() -> StoreResult<()> {
    let db = Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?)
        .await?
        .database(&format!("daily_{}", ObjectId::new()));
    let first = "2024-02-28";
    let last = "2024-03-01";
    let writer = daily::Ledger::new(&db);
    // Stop after committing a new day but before publishing it.
    assert_eq!(writer.commit(first, 1, 45).await?, (1, true));
    drop(writer);
    let restarted = daily::Ledger::new(&db);
    assert!(restarted.range(first, last).await.is_err());
    assert_eq!(restarted.record(first, 1, 45).await?, (1, false));
    assert!(restarted.record(first, 1, 46).await.is_err());
    assert_eq!(restarted.commit(first, 2, 5).await?, (2, true));
    assert!(restarted.range(first, first).await.is_err());
    assert_eq!(restarted.record(last, 1, 7).await?, (1, true));
    assert_eq!(restarted.rebuild().await?, 2);
    let expected = BTreeMap::from([
        (first.to_owned(), 50),
        ("2024-02-29".into(), 0),
        (last.to_owned(), 7),
    ]);
    assert_eq!(restarted.range(first, last).await?, expected);
    assert!(restarted.range(last, first).await.is_err());
    let public = db.collection::<mongodb::bson::Document>("daily_totals");
    let raw = public
        .find_one(mongodb::bson::doc! {"_id":first})
        .await?
        .unwrap();
    assert_eq!(raw.get_document("state")?.get_i64("data")?, 50);
    public.drop().await?;
    assert_eq!(restarted.rebuild().await?, 2);
    assert_eq!(restarted.range(first, last).await?, expected);
    db.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI"]
async fn measure_daily_scope() -> StoreResult<()> {
    use mongodb::{
        bson::{doc, Document},
        event::{command::CommandEvent, EventHandler},
        options::ClientOptions,
    };
    use std::{
        sync::{Arc, Mutex},
        time::Instant,
    };
    let calls = Arc::new(Mutex::new(Vec::new()));
    let trace = calls.clone();
    let mut options = ClientOptions::parse(std::env::var("TEST_MONGODB_URI")?).await?;
    options.command_event_handler = Some(EventHandler::callback(move |event| {
        if let CommandEvent::Started(event) = event {
            trace
                .lock()
                .unwrap()
                .push((event.command_name, event.command));
        }
    }));
    let client = Client::with_options(options)?;
    for history in [1, 100] {
        let db = client.database(&format!("daily_{}", ObjectId::new()));
        let ledger = daily::Ledger::new(&db);
        for year in 1900..1900 + history {
            ledger.record(&format!("{year}-01-01"), 1, 1).await?;
        }
        let today = "2026-01-01";
        for receipt in 1..=2 {
            calls.lock().unwrap().clear();
            let start = Instant::now();
            let result = ledger.record(today, receipt, 25).await?;
            let elapsed = start.elapsed();
            let commands = std::mem::take(&mut *calls.lock().unwrap());
            assert_eq!(result, (i64::from(receipt), true));
            assert_eq!(commands.len(), 4, "{commands:?}");
            for ((name, command), (op, collection)) in commands.iter().zip([
                ("find", "daily_receipts"),
                ("update", "daily_receipts"),
                ("find", "daily_receipts"),
                ("update", "daily_totals"),
            ]) {
                assert_eq!(name, op);
                assert_eq!(command.get_str(op)?, collection);
                let filter = if op == "find" {
                    command.get_document("filter")?
                } else {
                    let updates = command.get_array("updates")?;
                    assert_eq!(updates.len(), 1);
                    updates[0].as_document().unwrap().get_document("q")?
                };
                assert_eq!(filter.get_str("_id")?, today);
            }
            println!(
                "history={history} receipt={receipt} commands={} elapsed_us={}",
                commands.len(),
                elapsed.as_micros()
            );
        }
        assert_eq!(ledger.range(today, today).await?[today], 50);
        for name in ["daily_receipts", "daily_totals"] {
            assert_eq!(
                db.collection::<Document>(name)
                    .count_documents(doc! {})
                    .await?,
                history as u64 + 1
            );
        }
        assert_eq!(ledger.rebuild().await?, history as u64 + 1);
        db.drop().await?;
    }
    Ok(())
}

#[test]
fn activity_counts_one_merchant_per_window() {
    for (day, sales, refunds, expected) in [
        (0, 100, 0, [true, false]),
        (1, 0, 1, [true, true]),
        (6, 1, 0, [true, true]),
        (7, 0, 1, [false, true]),
        (3, 0, 0, [false, false]),
    ] {
        assert_eq!(policy::activity([false; 2], day, sales, refunds), expected);
    }
    assert_eq!(policy::activity([true, false], 7, 1, 0), [true, true]);
}

#[test]
fn cents_never_wrap() {
    assert_eq!(policy::add(u64::MAX, 1), None);
    assert_eq!(policy::add(u64::MAX - 1, 1), Some(u64::MAX));
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI"]
async fn recover_complete_report() -> StoreResult<()> {
    let db = Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?)
        .await?
        .database(&format!("stats_{}", ObjectId::new()));
    let result = exercise(&db).await;
    db.drop().await?;
    let report = result?;
    assert_eq!(report.sales_cents, [12600, 0, 0, 0, 0, 0, 0, 800]);
    assert_eq!(report.refunds_cents, [0, 0, 4000, 0, 0, 0, 0, 0]);
    assert_eq!(report.active_merchants, [3, 2]);
    assert_eq!(
        report.regions,
        BTreeMap::from([("east".to_owned(), 1), ("west".to_owned(), 3)])
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI"]
async fn publication_gaps_and_retired_cards() -> StoreResult<()> {
    use chrono_kameo_es::projection::ProjectionStore;
    use mongodb::bson::doc;

    let db = Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?)
        .await?
        .database(&format!("stats_{}", ObjectId::new()));
    let source = MongoCrud::new(db.collection("source"));
    let view = MongoProjection(db.collection("public"));
    let select = |p: &Profile| p.public.clone();
    let mut card = Card {
        region: "east".into(),
        sales_cents: [100; 8],
        refunds_cents: [0; 8],
    };
    let id = "shop";
    let v1 = save(&source, id, 0, card.clone()).await?;
    let mut roster = Roster::from([(id.to_owned(), v1)]);
    assert_eq!(
        report(&view, &roster).await.unwrap_err().to_string(),
        "shop missing"
    );
    source.project(&view, id, v1, &select).await?;
    let old = serde_json::to_value(Published {
        state: State::Live(card.clone()),
    })?;
    assert_eq!(report(&view, &roster).await?.regions["east"], 1);
    card.region = "west".into();
    card.refunds_cents[2] = 50;
    let v2 = save(&source, id, v1, card).await?;
    roster.insert(id.into(), v2);
    assert_eq!(
        report(&view, &roster).await.unwrap_err().to_string(),
        "shop behind"
    );
    let expected = Report {
        sales_cents: [100; 8],
        refunds_cents: [0, 0, 50, 0, 0, 0, 0, 0],
        active_merchants: [1, 1],
        regions: BTreeMap::from([("west".to_owned(), 1)]),
    };
    for _ in 0..2 {
        assert_eq!(source.rebuild(&view, &select).await?, 1);
        view.put(id, v1, old.clone()).await?;
        assert_eq!(report(&view, &roster).await?, expected);
    }
    let raw = view.0.find_one(doc! {}).await?.unwrap();
    let public = raw.get_document("state")?.get_document("data")?;
    assert!(!public.contains_key("private_note"));
    assert_eq!(public.get_array("sales_cents")?.len(), 8);
    // The reader must reject a truncated series rather than pad it with zeros.
    view.0
        .update_one(doc! {}, doc! {"$set":{"state.data.sales_cents":[1]}})
        .await?;
    assert!(report(&view, &roster).await.is_err());
    assert_eq!(
        source.write(id, v2, State::Deleted).await?,
        WriteResult::Committed(3)
    );
    source.rebuild(&view, &select).await?;
    assert_eq!(
        report(&view, &roster).await.unwrap_err().to_string(),
        "shop deleted"
    );
    db.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI"]
async fn measure_reports() -> StoreResult<()> {
    use std::time::Instant;
    let db = Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?)
        .await?
        .database(&format!("stats_{}", ObjectId::new()));
    let source = MongoCrud::new(db.collection("source"));
    let view = MongoProjection(db.collection("public"));
    let mut roster = Roster::new();
    for i in 0..64 {
        let id = format!("shop-{i}");
        let card = Card {
            region: "east".into(),
            sales_cents: [100; 8],
            refunds_cents: [0; 8],
        };
        let v = save(&source, &id, 0, card).await?;
        roster.insert(id, v);
    }
    let start = Instant::now();
    let count = source
        .rebuild(&view, &|p: &Profile| p.public.clone())
        .await?;
    let rebuild = start.elapsed();
    assert_eq!(count, 64);
    for name in ["source", "public"] {
        assert_eq!(
            db.collection::<mongodb::bson::Document>(name)
                .count_documents(mongodb::bson::doc! {})
                .await?,
            64
        );
    }
    let expected = Report {
        sales_cents: [6400; 8],
        refunds_cents: [0; 8],
        active_merchants: [64, 64],
        regions: BTreeMap::from([("east".to_owned(), 64)]),
    };
    assert_eq!(report(&view, &roster).await?, expected);
    let mut samples = Vec::new();
    for _ in 0..20 {
        let start = Instant::now();
        let actual = report(&view, &roster).await?;
        samples.push(start.elapsed());
        assert_eq!(actual, expected);
    }
    samples.sort_unstable();
    println!(
        "merchants=64 reports=20 p50_us={} p95_us={} rebuild_us={}",
        samples[9].as_micros(),
        samples[18].as_micros(),
        rebuild.as_micros()
    );
    db.drop().await?;
    Ok(())
}
