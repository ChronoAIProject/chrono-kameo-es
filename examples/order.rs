//! Three local order processes. Persistent commands use MONGODB_URI.
use chrono_kameo_es::{
    projection::MongoProjection, providers, queue, CommandError, Entity, Journal, StoreResult,
};
use kameo::{
    actor::{ActorRef, Spawn},
    message::{Context, Message},
    Actor,
};
use mongodb::{
    bson::doc,
    options::{
        Acknowledgment, Collation, CollectionOptions, ReadConcern, ReadPreference,
        SelectionCriteria, WriteConcern,
    },
    Client, Database, IndexModel,
};
use serde::Deserialize;
use serde_json::json;
use std::{collections::HashMap, num::NonZeroUsize, ops::Range, time::Duration};

// In simple (binary) collation, this range contains exactly the order namespace.
const ORDER_STREAMS: Range<&str> = "order/".."order0";

#[cfg(test)]
#[path = "order/acceptance.rs"]
mod acceptance;
#[path = "support/business_policy.rs"]
mod business_policy;
use business_policy::{require_projected_revision, write_mode, Request, WriteMode};
#[path = "order/instances.rs"]
mod instances;
#[path = "support/order.rs"]
mod model;
#[cfg(test)]
use model::Event;
use model::Order;

#[derive(Actor)]
struct OrderActor(Entity<Order>);
struct Ship;
impl Message<Ship> for OrderActor {
    type Reply = Result<i64, String>;
    // verus-boundary 4b4601852b11a3843e144af7c6a117af85b82711b6f2ddda63a0b7457a896cfb Kameo mailbox awaits Entity::execute with the verified Order::ship decision.
    async fn handle(&mut self, _: Ship, _: &mut Context<Self, Self::Reply>) -> Self::Reply {
        self.0.execute(Order::ship).await.map_err(|e| match e {
            CommandError::Rejected(reason) => reason.to_owned(),
            CommandError::Unavailable(err) => err.to_string(),
        })
    }
}

struct Flush;
impl Message<Flush> for OrderActor {
    type Reply = Result<(), String>;
    // verus-boundary 240abffc7f37203059882ca26beea7743029d2eba090e30fe6b2164cf28a6705 Kameo flush reply forwards the asynchronous entity acknowledgement.
    async fn handle(&mut self, _: Flush, _: &mut Context<Self, Self::Reply>) -> Self::Reply {
        self.0.flush().await.map_err(|e| e.to_string())
    }
}

// verus-boundary f9ae739206ce8003d5070c5ce728c8968de84bea1ea2830f101853abc7a9d0cc Read MONGODB_URI and open the driver's default database.
async fn database() -> StoreResult<Database> {
    let uri = std::env::var("MONGODB_URI").map_err(|error| format!("MONGODB_URI: {error}"))?;
    let client = Client::with_uri_str(uri).await?;
    Ok(client
        .default_database()
        .ok_or("include a database in MONGODB_URI")?)
}

// verus-boundary 32af3e7e8c8dd07d72dff999333992233c4a90d6fcdda0699cd1eb4fec887c41 Resolve provider settings against the MongoDB order stream.
fn order_journal(
    db: &Database,
    id: &str,
    settings: &HashMap<String, String>,
) -> StoreResult<Journal> {
    let stream = format!("{}{id}", ORDER_STREAMS.start);
    Ok(Journal(providers(db, &stream, settings)?))
}

// verus-boundary f9b65aab8ac8202e650b544986d451cd7326af50f7d521053d92be61b54ae5e1 Open the entity selected by write_mode using the configured storage and queue clients.
async fn ship(id: &str, settings: &HashMap<String, String>) -> StoreResult<()> {
    let entity = match write_mode(settings.get("ORDER_WRITE_MODE").map(String::as_str))? {
        WriteMode::Memory => Entity::memory(),
        WriteMode::WriteBehind => write_behind_order(&database().await?, id, settings).await?,
        WriteMode::Durable => Entity::open(order_journal(&database().await?, id, settings)?, false),
    };
    ship_order(entity).await
}

// verus-boundary a72a0640f1cf272f98430a1c30385d893a9abe426d36a4f65f013abeb4479355 Construct the asynchronous provider queue and attach it to the journal.
async fn write_behind_order(
    db: &Database,
    id: &str,
    settings: &HashMap<String, String>,
) -> StoreResult<Entity<Order>> {
    let journal = order_journal(db, id, settings)?;
    let capacity = NonZeroUsize::new(128).unwrap();
    let stream = format!("{}/{}{id}", db.name(), ORDER_STREAMS.start);
    let queue = queue::provider(&stream, capacity, settings).await?;
    Entity::write_behind_with_queue(journal, capacity, false, queue).await
}

// verus-boundary 94a30332ccc67263ad71014d853d5cde0483946108076a150c35201b5e58778d Drive Kameo Ship and Flush requests before printing the acknowledged revision.
async fn ship_order(entity: Entity<Order>) -> StoreResult<()> {
    let actor: ActorRef<OrderActor> = OrderActor::spawn(OrderActor(entity));
    let revision = actor.ask(Ship).await.map_err(|e| e.to_string())?;
    actor.ask(Flush).await.map_err(|e| e.to_string())?;
    println!("Accepted revision {revision}");
    Ok(())
}

// verus-boundary b4ac87cf45bcf395f48c93facb82f238d42a4bf44e619521e55b7fb2f4221183 Configure MongoDB write concern and create the summary index.
async fn order_projection(db: &Database) -> StoreResult<MongoProjection> {
    let options = CollectionOptions::builder()
        .write_concern(
            WriteConcern::builder()
                .w(Acknowledgment::Majority)
                .journal(true)
                .w_timeout(Duration::from_secs(4))
                .build(),
        )
        .build();
    let target = MongoProjection(db.collection_with_options("orderSummary", options));
    target
        .0
        .create_index(
            IndexModel::builder()
                .keys(doc! {"shipped":1,"_id":1})
                .build(),
        )
        .await?;
    Ok(target)
}

// verus-boundary cbbe714a149845aacf76e274a214a390bcdf7a572c8d32fda214258d3ddf3bae Serialize the order state to JSON and await the projection write.
async fn project_order(journal: &Journal, target: &MongoProjection, id: &str) -> StoreResult<i64> {
    journal
        .project::<Order>(target, id, |order| json!({"shipped":order.shipped}))
        .await
}

// verus-boundary d82a988732fbcd27be5a6b57b5ae0a008ffe4c13050d46d63137928beca85cd7 Stream MongoDB bindings and replay each provider, counting via count_projection.
async fn reconcile(db: &Database, settings: &HashMap<String, String>) -> StoreResult<usize> {
    #[derive(Deserialize)]
    struct Binding {
        #[serde(rename = "_id")]
        stream: String,
        #[serde(rename = "eventStore")]
        event_store: String,
    }

    let target = order_projection(db).await?;
    let options = CollectionOptions::builder()
        .read_concern(ReadConcern::majority())
        .selection_criteria(SelectionCriteria::ReadPreference(ReadPreference::Primary))
        .build();
    let bindings = db.collection_with_options::<Binding>("stateSnapshots", options);
    let mut cursor = bindings
        .find(doc! {"_id":{"$gte":ORDER_STREAMS.start,"$lt":ORDER_STREAMS.end}})
        .collation(Collation::builder().locale("simple").build())
        .projection(doc! {"_id":1,"eventStore":1})
        .sort(doc! {"_id":1})
        .await?;

    let mut settings = settings.clone();
    let mut count = 0;
    while cursor.advance().await? {
        let binding = cursor.deserialize_current()?;
        let id = binding
            .stream
            .strip_prefix(ORDER_STREAMS.start)
            .ok_or("invalid order stream binding")?;
        settings.insert("EVENT_STORE_PROVIDER".into(), binding.event_store);
        let journal = Journal(providers(db, &binding.stream, &settings)?);
        let revision = project_order(&journal, &target, id)
            .await
            .map_err(|error| format!("reconciling order {id:?}: {error}"))?;
        count = business_policy::count_projection(count, revision)
            .ok_or("reconciled order count exhausted")?;
    }
    Ok(count)
}

impl Request {
    // verus-boundary 477a75c533ed7110086b8b29f794a6724c4ea6add2c19c959f73134ea5a67311 Dispatch a parsed request to the actor or projection clients and print the reply.
    async fn execute(self) -> StoreResult<()> {
        match self {
            Self::MemoryDemo => ship_order(Entity::memory()).await?,
            Self::Ship(id) => ship(&id, &std::env::vars().collect()).await?,
            Self::Project(id) => {
                let db = database().await?;
                let journal = order_journal(&db, &id, &std::env::vars().collect())?;
                let target = order_projection(&db).await?;
                let revision =
                    require_projected_revision(project_order(&journal, &target, &id).await?)?;
                println!("Projected revision {revision}");
            }
            Self::Reconcile => {
                let count = reconcile(&database().await?, &std::env::vars().collect()).await?;
                println!("Reconciled {count} orders");
            }
        }
        Ok(())
    }
}

// verus-boundary ff9d90ddc29d29e8788a4c32aac3d922e4e237eebc05b0b687acac9831f217f6 Dispatch OS arguments to the worker pipe or the verified request parser.
fn main() -> StoreResult<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args == ["--instance"] {
        instances::serve()
    } else {
        instances::run(business_policy::parse_request(&args)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono_kameo_es::{projection::ProjectionStore, Record};
    use mongodb::bson::oid::ObjectId;

    #[test]
    fn empty_order_projection_is_reported_as_missing() {
        assert!(require_projected_revision(0).is_err());
        assert_eq!(require_projected_revision(3).unwrap(), 3);
    }

    #[tokio::test]
    #[ignore = "requires TEST_MONGODB_URI and TEST_REDIS_URL"]
    async fn reconcile_restarts_and_rebuilds_committed_orders() -> StoreResult<()> {
        let mongo = Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
        let db = mongo.database(&format!("test_order_{}", ObjectId::new()));
        let redis_url = std::env::var("TEST_REDIS_URL")?;
        let mongo_settings = HashMap::from([("REDIS_URL".into(), redis_url.clone())]);
        let redis_settings = HashMap::from([
            ("EVENT_STORE_PROVIDER".into(), "redis".into()),
            ("REDIS_URL".into(), redis_url),
        ]);
        let result = check_reconciliation(&db, &mongo_settings, &redis_settings).await;
        let cleanup = db.drop().await;
        result?;
        cleanup?;
        Ok(())
    }

    async fn check_reconciliation(
        db: &Database,
        mongo_settings: &HashMap<String, String>,
        redis_settings: &HashMap<String, String>,
    ) -> StoreResult<()> {
        let redis_id = "redis/$.*[2]";
        let shipped = serde_json::to_string(&Event::Shipped)?;
        for (id, settings) in [("first", mongo_settings), (redis_id, redis_settings)] {
            let journal = order_journal(db, id, settings)?;
            let (mut order, _) = journal.restore::<Order>().await?;
            // Seed history for compaction directly. Ship commands reject a second shipment.
            assert!(journal.commit(&mut order, Event::Shipped).await?);
            assert!(journal.commit(&mut order, Event::Shipped).await?);
            assert!(!journal.checkpoint::<Order>(true).await?);
            assert!(journal.0.events.read(0, 1).await?.is_empty());
            assert_eq!(
                journal.0.events.read(0, 2).await?,
                [Record {
                    revision: 2,
                    payload: shipped.clone(),
                }]
            );

            assert!(journal.commit(&mut order, Event::Shipped).await?);
            assert_eq!(
                journal.0.events.read(2, 3).await?,
                [Record {
                    revision: 3,
                    payload: shipped.clone(),
                }]
            );
            let (restored, snapshot) = journal.restore::<Order>().await?;
            assert_eq!(
                (snapshot, restored.revision, restored.state.shipped),
                (2, 3, true)
            );
        }

        let empty = order_journal(db, "empty", mongo_settings)?;
        assert_eq!(empty.restore::<Order>().await?.0.revision, 0);
        let outside = Journal::mongo(db, "orders/outside")?;
        let (mut order, _) = outside.restore::<Order>().await?;
        assert!(outside.commit(&mut order, Event::Shipped).await?);

        let view = order_projection(db).await?;
        assert_eq!(view.0.count_documents(doc! {}).await?, 0);
        db.run_command(doc! {"collMod":"orderSummary", "validator":{"_id":"first"}})
            .await?;
        let failure = reconcile(db, mongo_settings).await.unwrap_err();
        assert!(failure.to_string().contains(redis_id));
        let expected = doc! {"_id":"first", "revision":3_i64, "shipped":true};
        assert_eq!(view.0.find_one(doc! {}).await?, Some(expected.clone()));
        assert_eq!(view.0.count_documents(doc! {}).await?, 1);

        db.run_command(doc! {"collMod":"orderSummary", "validator":{}})
            .await?;
        assert_eq!(reconcile(db, mongo_settings).await?, 2);
        // Simulate a delayed worker publishing a revision it recovered earlier.
        view.put("first", 2, json!({"shipped": false})).await?;
        assert_eq!(view.0.find_one(doc! {"_id":"first"}).await?, Some(expected));
        assert_eq!(reconcile(db, redis_settings).await?, 2);
        assert_eq!(
            view.0.find_one(doc! {"_id":redis_id}).await?,
            Some(doc! {"_id":redis_id, "revision":3_i64, "shipped":true})
        );
        assert_eq!(view.0.count_documents(doc! {}).await?, 2);
        Ok(())
    }
}
