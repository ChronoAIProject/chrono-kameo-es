//! Exercise the single-order actor under bounded concurrent demand and inspect retained Mongo data.
use super::*;
use futures::{stream, StreamExt, TryStreamExt};
use kameo::error::SendError;
use mongodb::bson::{oid::ObjectId, Document};
use std::time::Instant;

const ORDERS: usize = 64;
const CLIENTS: usize = 8;

#[derive(Debug, PartialEq, serde::Serialize)]
struct Size {
    documents: i64,
    bson_bytes: i64,
}

async fn size(db: &Database, collection: &str) -> StoreResult<Size> {
    let row = db
        .collection::<Document>(collection)
        .aggregate([doc! {"$group": {
            "_id": null,
            "documents": {"$sum": 1_i64},
            "bytes": {"$sum": {"$toLong": {"$bsonSize": "$$ROOT"}}}
        }}])
        .await?
        .try_next()
        .await?;
    match row {
        Some(row) => Ok(Size {
            documents: row.get_i64("documents")?,
            bson_bytes: row.get_i64("bytes")?,
        }),
        None => Ok(Size {
            documents: 0,
            bson_bytes: 0,
        }),
    }
}

async fn footprint(db: &Database) -> StoreResult<[Size; 3]> {
    Ok([
        size(db, "eventStreams").await?,
        size(db, "stateSnapshots").await?,
        size(db, "orderSummary").await?,
    ])
}

// Ship, flush, and retire the complete actor even when a business rejection is expected.
async fn send_order(entity: Entity<Order>, expect_duplicate: bool) -> StoreResult<()> {
    let actor = OrderActor::spawn(OrderActor(entity));
    let response = actor.ask(Ship).await;
    // In one actor lifetime every retry observes the shipment, including memory-only orders.
    let retry = actor.ask(Ship).await;
    let flushed = actor.ask(Flush).await;
    actor.stop_gracefully().await?;
    actor.wait_for_shutdown_result().await?;
    match (expect_duplicate, response) {
        (false, Ok(1)) => {}
        (true, Err(SendError::HandlerError(CommandError::Rejected("already shipped")))) => {}
        (_, reply) => return Err(format!("unexpected Ship response {reply:?}").into()),
    }
    match retry {
        Err(SendError::HandlerError(CommandError::Rejected("already shipped"))) => {}
        reply => return Err(format!("unexpected repeated Ship response {reply:?}").into()),
    }
    flushed.map_err(|e| e.to_string())?;
    Ok(())
}

pub(super) async fn batch(
    name: &str,
    operation: impl AsyncFn(usize) -> StoreResult<()>,
) -> StoreResult<()> {
    let started = Instant::now();
    let samples: Vec<StoreResult<_>> = stream::iter(0..ORDERS)
        .map(|index| {
            let operation = &operation;
            async move {
                let start = Instant::now();
                operation(index).await?;
                Ok(start.elapsed().as_micros())
            }
        })
        .buffer_unordered(CLIENTS)
        .collect()
        .await;
    let elapsed = started.elapsed();
    let mut samples = samples.into_iter().collect::<StoreResult<Vec<_>>>()?;
    samples.sort_unstable();
    println!(
        "{}",
        json!({"phase":name, "samples":samples.len(), "clients":CLIENTS,
               "wall_us":elapsed.as_micros(), "operations_per_second":ORDERS as f64 / elapsed.as_secs_f64(),
               "p95_us":samples[(ORDERS * 95).div_ceil(100)-1]})
    );
    Ok(())
}

async fn persistent_batch(db: &Database, mode: &str, duplicate: bool) -> StoreResult<()> {
    let settings = HashMap::new();
    let phase = if duplicate { "reopen" } else { "first" };
    batch(&format!("{mode}/{phase}"), async |i| {
        let id = format!("o{i:04}");
        let entity = match mode {
            "durable" => Entity::open(order_journal(db, &id, &settings)?, false),
            "write_behind" => write_behind_order(db, &id, &settings).await?,
            _ => unreachable!(),
        };
        send_order(entity, duplicate).await
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires TEST_MONGODB_URI"]
async fn order_load_growth_and_restart() -> StoreResult<()> {
    let mongo = Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
    // A fresh volatile actor can accept the same command after its predecessor exits.
    for phase in ["memory/first", "memory/reopen"] {
        batch(phase, async |_| send_order(Entity::memory(), false).await).await?;
    }
    for mode in ["durable", "write_behind"] {
        let db = mongo.database(&format!("test_orders_{}", ObjectId::new()));
        let result = check_persistent(&db, mode).await;
        if result.is_err() {
            eprintln!("failed order workload retained in {}", db.name());
        }
        result?;
        db.drop().await?;
    }
    Ok(())
}

async fn check_persistent(db: &Database, mode: &str) -> StoreResult<()> {
    let settings = HashMap::new();
    persistent_batch(db, mode, false).await?;
    let first = footprint(db).await?;
    assert_eq!(
        first.each_ref().map(|s| s.documents),
        [ORDERS as i64, ORDERS as i64, 0]
    );
    persistent_batch(db, mode, true).await?;
    assert_eq!(footprint(db).await?, first);
    let target = order_projection(db).await?;
    batch(&format!("{mode}/project"), async |i| {
        let id = format!("o{i:04}");
        let journal = order_journal(db, &id, &settings)?;
        let revision = require_projected_revision(project_order(&journal, &target, &id).await?)?;
        assert_eq!(revision, 1);
        Ok(())
    })
    .await?;
    let projected = footprint(db).await?;
    assert_eq!(
        projected.each_ref().map(|s| s.documents),
        [ORDERS as i64; 3]
    );
    // Simulate lost query data. Rebuild twice, checking both document contents and logical size.
    assert_eq!(
        target.0.delete_many(doc! {}).await?.deleted_count,
        ORDERS as u64
    );
    for _ in 0..2 {
        let started = Instant::now();
        assert_eq!(
            reconcile(db, &|| panic!("Mongo-only recovery read Redis settings")).await?,
            ORDERS
        );
        println!(
            "reconcile mode={mode} orders={ORDERS} wall_us={}",
            started.elapsed().as_micros()
        );
        assert_eq!(
            target
                .0
                .count_documents(doc! {"shipped":true,"revision":1})
                .await?,
            ORDERS as u64
        );
        assert_eq!(footprint(db).await?, projected);
    }
    println!(
        "{}",
        json!({"mode":mode, "after_ship":first, "after_reconcile":projected})
    );
    Ok(())
}
