use super::*;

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
