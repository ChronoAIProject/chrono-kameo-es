use super::*;
use mongodb::bson::{doc, oid::ObjectId};

#[derive(Serialize, Deserialize, Default)]
struct Counter(i64);
impl Aggregate for Counter {
    type Event = i64;
    fn apply(&mut self, increment: i64) -> StoreResult<()> {
        self.0 += increment;
        Ok(())
    }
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
        assert!(!journal
            .0
            .events
            .read(0, watermark)
            .await
            .unwrap()
            .is_empty());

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
    let env = std::collections::HashMap::from([
        ("EVENT_STORE_PROVIDER".into(), "redis".into()),
        ("REDIS_URL".into(), redis_url),
        ("REDIS_AOF_REPLICAS".into(), "1".into()),
    ]);
    let journal = Journal(providers(&db, "ack", &env).unwrap());
    let (mut current, _) = journal.restore::<Counter>().await.unwrap();
    assert!(journal.commit(&mut current, 1).await.is_err());
    assert_eq!((current.state.0, current.revision), (0, 0));
    db.drop().await.unwrap();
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
