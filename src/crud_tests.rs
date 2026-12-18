use crate::{
    crud::{
        MongoCrud, Published,
        State::{self, Deleted, Live},
        WriteResult::{Committed, Conflict},
    },
    projection::{
        MongoProjection, ProjectionStore,
        QueryResult::{self, Behind, Missing, Ready},
    },
    StoreResult,
};
use mongodb::{
    bson::{doc, oid::ObjectId, Document},
    Client, Database,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Instant;

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Profile {
    name: String,
    secret: String,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Public {
    name: String,
}

fn profile(name: &str) -> State<Profile> {
    Live(Profile {
        name: name.into(),
        secret: "private".into(),
    })
}

fn select(profile: &Profile) -> Public {
    Public {
        name: profile.name.clone(),
    }
}

fn visible(revision: i64, name: &str) -> QueryResult<Published<Public>> {
    Ready {
        revision,
        value: Published {
            state: Live(Public { name: name.into() }),
        },
    }
}

async fn fixture() -> StoreResult<(Database, MongoCrud<Profile>, MongoProjection)> {
    let client = Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
    let db = client.database(&format!("test_crud_{}", ObjectId::new()));
    let source = MongoCrud::new(db.collection("profiles"));
    let view = MongoProjection(db.collection("public"));
    Ok((db, source, view))
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI"]
async fn crud_one_writer_per_revision_and_only_selected_fields_become_visible() -> StoreResult<()> {
    let (db, source, view) = fixture().await?;
    let id = "person";
    assert_eq!(source.get(id, 0).await?, Missing);
    assert!(source.project(&view, id, 0, &select).await.is_err());
    assert_eq!(source.write(id, 1, profile("absent")).await?, Conflict);

    for (expected, a, b) in [(0, "left", "right"), (1, "left2", "right2")] {
        let (left, right) = tokio::join!(
            source.write(id, expected, profile(a)),
            source.write(id, expected, profile(b))
        );
        let revision = expected + 1;
        let name = match (left?, right?) {
            (Committed(r), Conflict) if r == revision => a,
            (Conflict, Committed(r)) if r == revision => b,
            other => panic!("expected one commit at {revision}, got {other:?}"),
        };
        assert_eq!(source.write(id, expected, profile("late")).await?, Conflict);
        assert_eq!(
            source.get(id, revision).await?,
            Ready {
                revision,
                value: profile(name)
            }
        );
        assert_eq!(source.get(id, revision + 1).await?, Behind { revision });
        assert!(source
            .project(&view, id, revision + 1, &select)
            .await
            .is_err());
        let before = if expected == 0 {
            Missing
        } else {
            Behind { revision: expected }
        };
        assert_eq!(view.get::<Published<Public>>(id, revision).await?, before);
        assert_eq!(
            source.project(&view, id, expected, &select).await?,
            revision
        );
        assert_eq!(view.get(id, revision).await?, visible(revision, name));
        assert_eq!(
            view.0.find_one(doc! {"_id": id}).await?,
            Some(doc! {
                "_id": id, "revision": revision, "state": {"kind":"Live","data": {"name": name}}
            })
        );
    }
    db.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI"]
async fn crud_invalid_writes_and_revision_exhaustion_leave_source_intact() -> StoreResult<()> {
    let (db, source, view) = fixture().await?;
    let rows = db.collection::<Document>("profiles");
    assert!(source.write("", 0, profile("empty")).await.is_err());
    assert!(source.write("p", 0, Deleted).await.is_err());
    assert_eq!(rows.count_documents(doc! {}).await?, 0);
    rows.insert_one(doc! {
        "_id": "p", "revision": i64::MAX - 1,
        "state": {"kind":"Live","data": {"name": "old", "secret": "private"}}
    })
    .await?;
    assert_eq!(
        source.write("p", i64::MAX - 1, profile("last")).await?,
        Committed(i64::MAX)
    );
    for expected in [-1, i64::MIN, i64::MAX] {
        assert!(source.write("p", expected, Deleted).await.is_err());
    }
    assert!(source.get("p", -1).await.is_err());
    assert!(view.get::<Published<Public>>("p", -1).await.is_err());
    assert!(source.project(&view, "p", -1, &select).await.is_err());
    assert_eq!(
        source.get("p", i64::MAX).await?,
        Ready {
            revision: i64::MAX,
            value: profile("last")
        }
    );
    db.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI"]
async fn crud_rebuild_recovers_failed_publication_and_missed_changes() -> StoreResult<()> {
    let (db, source, view) = fixture().await?;
    db.create_collection("public")
        .validator(doc! {"state": {"$exists": false}})
        .await?;
    assert_eq!(source.write("a", 0, profile("first")).await?, Committed(1));
    assert!(source.project(&view, "a", 1, &select).await.is_err());
    assert!(source.rebuild(&view, &select).await.is_err());
    assert_eq!(
        source.get("a", 1).await?,
        Ready {
            revision: 1,
            value: profile("first")
        }
    );
    assert_eq!(view.get::<Published<Public>>("a", 1).await?, Missing);
    view.0.drop().await?;

    let restarted = MongoCrud::<Profile>::new(db.collection("profiles"));
    assert_eq!(restarted.rebuild(&view, &select).await?, 1);
    assert_eq!(view.get("a", 1).await?, visible(1, "first"));
    assert_eq!(source.write("b", 0, profile("remove")).await?, Committed(1));
    assert_eq!(source.project(&view, "b", 1, &select).await?, 1);
    assert_eq!(
        source.write("a", 1, profile("updated")).await?,
        Committed(2)
    );
    assert_eq!(source.write("b", 1, Deleted).await?, Committed(2));
    for id in ["a", "b"] {
        assert_eq!(
            view.get::<Published<Public>>(id, 2).await?,
            Behind { revision: 1 }
        );
    }
    assert_eq!(restarted.rebuild(&view, &select).await?, 2);
    assert_eq!(view.get("a", 2).await?, visible(2, "updated"));
    assert_eq!(
        view.get::<Published<Public>>("b", 2).await?,
        Ready {
            revision: 2,
            value: Published { state: Deleted }
        }
    );
    assert_eq!(source.project(&view, "b", 1, &select).await?, 2);
    for revision in [1, 2] {
        view.put(
            "b",
            revision,
            json!({"state":{"kind":"Live","data":{"name":"late"}}}),
        )
        .await?;
    }
    for rows in [db.collection::<Document>("profiles"), view.0.clone()] {
        assert_eq!(
            rows.find_one(doc! {"_id":"b"}).await?,
            Some(doc! {"_id":"b", "revision":2_i64, "state":{"kind":"Deleted"}})
        );
    }
    for expected in [0, 1] {
        assert_eq!(
            source.write("b", expected, profile("stale")).await?,
            Conflict
        );
    }
    assert_eq!(
        source.get("b", 0).await?,
        Ready {
            revision: 2,
            value: Deleted
        }
    );
    assert_eq!(source.write("b", 2, profile("back")).await?, Committed(3));
    assert_eq!(restarted.rebuild(&view, &select).await?, 2);
    assert_eq!(view.get("b", 0).await?, visible(3, "back"));
    db.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI"]
async fn crud_damaged_target_revision_cannot_silently_suppress_deletion() -> StoreResult<()> {
    let (db, source, view) = fixture().await?;
    assert_eq!(source.write("b", 0, profile("old")).await?, Committed(1));
    source.project(&view, "b", 1, &select).await?;
    assert_eq!(source.write("b", 1, Deleted).await?, Committed(2));
    view.0
        .update_one(doc! {"_id":"b"}, doc! {"$set":{"revision":"1"}})
        .await?;
    assert!(source.rebuild(&view, &select).await.is_err());
    view.0
        .update_one(doc! {"_id":"b"}, doc! {"$set":{"revision":1_i64}})
        .await?;
    assert_eq!(source.rebuild(&view, &select).await?, 1);
    assert_eq!(
        view.get::<Published<Public>>("b", 2).await?,
        Ready {
            revision: 2,
            value: Published { state: Deleted }
        }
    );
    db.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI"]
async fn crud_corruption_precedes_lag_and_repair_allows_a_full_rescan() -> StoreResult<()> {
    let (db, source, view) = fixture().await?;
    let rows = db.collection::<Document>("profiles");
    for row in [
        doc! {"_id":"b", "revision":0_i64, "state":{"kind":"Deleted"}},
        doc! {"_id":"b", "revision":"1", "state":{"kind":"Deleted"}},
        doc! {"_id":"b", "revision":1_i64, "state":{"kind":"Live","data":{"name":false}}},
        doc! {"_id":"b", "revision":1_i64, "state":{"Deleted":{"name":"still here"}}},
        doc! {"_id":"b", "revision":1_i64, "state":{"kind":"Deleted","data":{"name":"still here"}}},
    ] {
        for collection in [&rows, &view.0] {
            collection
                .replace_one(doc! {"_id":"b"}, &row)
                .upsert(true)
                .await?;
        }
        assert!(source.get("b", 2).await.is_err());
        assert!(view.get::<Published<Public>>("b", 2).await.is_err());
        assert!(source.project(&view, "b", 0, &select).await.is_err());
        assert!(source.rebuild(&view, &select).await.is_err());
    }
    view.0.drop().await?;
    for id in ["a", "c"] {
        assert_eq!(source.write(id, 0, profile(id)).await?, Committed(1));
    }
    assert!(source.rebuild(&view, &select).await.is_err());
    assert_eq!(view.get("a", 1).await?, visible(1, "a"));
    assert_eq!(view.get::<Published<Public>>("c", 1).await?, Missing);
    rows.update_one(doc! {"_id":"b"}, doc! {"$set":{"state":{"kind":"Deleted"}}})
        .await?;
    assert_eq!(source.rebuild(&view, &select).await?, 3);
    assert_eq!(
        view.get::<Published<Public>>("b", 1).await?,
        Ready {
            revision: 1,
            value: Published { state: Deleted }
        }
    );
    assert_eq!(view.get("c", 1).await?, visible(1, "c"));
    db.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI"]
async fn crud_newer_publication_wins_between_scan_and_put() -> StoreResult<()> {
    struct Interleave<'a>(&'a MongoCrud<Profile>, &'a MongoProjection);

    #[async_trait::async_trait]
    impl ProjectionStore for Interleave<'_> {
        async fn put(&self, id: &str, revision: i64, fields: Value) -> StoreResult<()> {
            // Commit and publish v2 while the scanner still holds v1.
            assert_eq!(revision, 1);
            assert_eq!(self.0.write(id, 1, profile("new")).await?, Committed(2));
            assert_eq!(self.0.project(self.1, id, 2, &select).await?, 2);
            self.1.put(id, revision, fields).await
        }
    }

    let (db, source, view) = fixture().await?;
    assert_eq!(source.write("p", 0, profile("old")).await?, Committed(1));
    assert_eq!(
        source.rebuild(&Interleave(&source, &view), &select).await?,
        1
    );
    assert_eq!(view.get("p", 2).await?, visible(2, "new"));
    db.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI"]
async fn crud_200_serial_write_publish_read_and_rebuild() -> StoreResult<()> {
    const N: usize = 200;
    let (db, source, view) = fixture().await?;
    let inputs: Vec<_> = (0..N)
        .map(|i| (format!("p{i:03}"), format!("name{i:03}")))
        .collect();
    let mut total = Vec::with_capacity(N);
    let mut visibility = Vec::with_capacity(N);
    let start = Instant::now();
    for (id, name) in &inputs {
        let write = Instant::now();
        assert_eq!(source.write(id, 0, profile(name)).await?, Committed(1));
        let commit = Instant::now();
        assert_eq!(source.project(&view, id, 1, &select).await?, 1);
        let result = view.get(id, 1).await?;
        let read = Instant::now();
        assert_eq!(result, visible(1, name));
        total.push((read - write).as_micros());
        visibility.push((read - commit).as_micros());
    }
    let elapsed = start.elapsed();
    assert_eq!(view.0.count_documents(doc! {}).await?, N as u64);
    view.0.drop().await?;
    assert_eq!(view.0.count_documents(doc! {}).await?, 0);
    let start = Instant::now();
    let scanned = source.rebuild(&view, &select).await?;
    let rebuild = start.elapsed();
    assert_eq!(scanned, N as u64);
    assert_eq!(view.0.count_documents(doc! {}).await?, N as u64);
    for (id, name) in &inputs {
        let (id, name) = (id.as_str(), name.as_str());
        assert_eq!(
            view.0.find_one(doc! {"_id": id}).await?,
            Some(doc! {
                "_id": id, "revision": 1_i64, "state": {"kind":"Live","data": {"name": name}}
            })
        );
    }
    total.sort_unstable();
    visibility.sort_unstable();
    // Nearest ranks for exactly 200 samples, including the first write.
    println!(
        "crud_serial documents={N} write_to_read_p50_us={} write_to_read_p95_us={} \
         commit_to_read_p50_us={} commit_to_read_p95_us={} docs_per_s={:.2} rebuild_us={}",
        total[99],
        total[189],
        visibility[99],
        visibility[189],
        N as f64 / elapsed.as_secs_f64(),
        rebuild.as_micros()
    );
    db.drop().await?;
    Ok(())
}
