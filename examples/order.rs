//! Three local order processes. Persistent commands use MONGODB_URI.
use chrono_kameo_es::{
    projection::{MongoProjection, QueryResult},
    providers, queue, CommandError, Entity, Journal, StoreResult, WriteMode,
};
use kameo::{
    actor::{ActorRef, Spawn},
    error::SendError,
    message::{Context, Message},
    Actor,
};
use mongodb::{
    bson::{doc, Document},
    options::{
        Acknowledgment, Collation, CollectionOptions, ReadConcern, ReadPreference,
        SelectionCriteria, WriteConcern,
    },
    Client, Database, IndexModel,
};
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::HashMap,
    num::{NonZeroU32, NonZeroUsize},
    ops::Range,
    time::Duration,
};

// In simple (binary) collation, this range contains exactly the order namespace.
const ORDER_STREAMS: Range<&str> = "order/".."order0";

#[cfg(test)]
#[path = "order/acceptance.rs"]
mod acceptance;
#[path = "support/business_policy.rs"]
mod business_policy;
#[path = "order/cqrs.rs"]
mod cqrs;
use business_policy::{
    count_projection, reconciled_orders, recovery_limit, require_projected_revision,
    storage_scenario, BatchCounts, ProjectionOutcome, Request,
};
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
    type Reply = Result<i64, CommandError<&'static str>>;
    // verus-boundary 1666f85cbef428465a5569f620db1df00a636c34f02af704b6a95956edd3ccc1 Forward the typed Kameo command result so retries can distinguish rejection from transport failure.
    async fn handle(&mut self, _: Ship, _: &mut Context<Self, Self::Reply>) -> Self::Reply {
        self.0.execute(Order::ship).await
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

// verus-boundary c683c6bd69c97ec3ee4b0b56017ace863cc23eaf8d40c7ff342e29193e321fca Resolve provider settings against the MongoDB order stream.
fn order_journal(
    db: &Database,
    id: &str,
    settings: &HashMap<String, String>,
) -> StoreResult<Journal> {
    let stream = business_policy::order_stream(id);
    Ok(Journal(providers(db, &stream, settings)?))
}

// verus-boundary 80b3d718b81ea1ae840dfb86474a41053523fefc7911d1fa3e4b868a0292cebf Open the selected entity using the validated settings.
async fn ship(id: &str, mode: WriteMode, settings: &HashMap<String, String>) -> StoreResult<()> {
    let entity = match mode {
        WriteMode::Memory => Entity::memory(),
        WriteMode::WriteBehind => write_behind_order(&database().await?, id, settings).await?,
        WriteMode::Durable => Entity::open(order_journal(&database().await?, id, settings)?, false),
    };
    ship_order(entity).await
}

// verus-boundary 3475e71a5be8c22de3dd8f37e00856ca0e3e0c97c3e0b85f32f509b250a36147 Construct the asynchronous provider queue and attach it to the journal.
async fn write_behind_order(
    db: &Database,
    id: &str,
    settings: &HashMap<String, String>,
) -> StoreResult<Entity<Order>> {
    let journal = order_journal(db, id, settings)?;
    let capacity = NonZeroUsize::new(128).unwrap();
    let stream = format!("{}/{}", db.name(), business_policy::order_stream(id));
    let queue = queue::provider(&stream, capacity, settings).await?;
    Entity::write_behind_with_queue(journal, capacity, false, queue).await
}

// verus-boundary c55877aa0db8e7b6b7c697d00c75352ad0e9515150b988ca9d90d8edcb9d5b22 Print the CLI acceptance only after the actor has flushed the selected write mode.
async fn ship_order(entity: Entity<Order>) -> StoreResult<()> {
    let revision = ship_and_flush(entity).await?;
    println!("Accepted revision {revision}");
    Ok(())
}

// verus-boundary 96fa5abe065df32a546435d463529ba216bf81bc3912c70000f1b56f385b129f Await Kameo replies and shutdown, preserving handler errors and awaiting write-behind durability.
async fn ship_and_flush(entity: Entity<Order>) -> Result<i64, CommandError<&'static str>> {
    let actor: ActorRef<OrderActor> = OrderActor::spawn(OrderActor(entity));
    let result = match actor.ask(Ship).await {
        Ok(revision) => actor
            .ask(Flush)
            .await
            .map(|()| revision)
            .map_err(|e| CommandError::Unavailable(e.to_string().into())),
        Err(SendError::HandlerError(error)) => Err(error),
        Err(error) => Err(CommandError::Unavailable(error.to_string().into())),
    };
    // A shutdown error cannot revoke an already confirmed command.
    if let Err(error) = actor.stop_gracefully().await {
        eprintln!("stopping shipment actor: {error}");
    }
    if let Err(error) = actor.wait_for_shutdown_result().await {
        eprintln!("shipment actor shutdown: {error}");
    }
    result
}

// verus-boundary c77995c3d06a51ef25a03e5d5b5f9fc1625d9c59a7a4fb8a8fb4c9b1b8d545d8 Configure MongoDB write concern and create the summary index.
async fn order_projection(db: &Database) -> StoreResult<MongoProjection> {
    let options = CollectionOptions::builder()
        .read_concern(ReadConcern::majority())
        .selection_criteria(SelectionCriteria::ReadPreference(ReadPreference::Primary))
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

// verus-boundary bb07bac630d82839ac19ae510e80e7fcffe79ac09df5f231ad5764ecb2f70527 Serialize the order state to JSON and await the projection write.
async fn project_order(journal: &Journal, target: &MongoProjection, id: &str) -> StoreResult<i64> {
    journal.project::<Order>(target, id, summary).await
}

// verus-boundary 3d3623141bd48ef362e89b9709fcc826c6d819751f09973e0d020d0142225e3f Encode the shipped field as the order summary JSON document.
fn summary(order: &Order) -> serde_json::Value {
    json!({"shipped":order.shipped})
}

#[derive(Debug, Default)]
struct ReconcileBatch {
    counts: BatchCounts,
    last_stream: Option<String>,
    first_failure: Option<String>,
}

// verus-boundary b86464b048fca689c82654fb025b8c0811e663fdc270595238016926d85600bd Read the stream bindings from the MongoDB primary with majority read concern.
fn order_bindings(db: &Database) -> mongodb::Collection<Document> {
    let options = CollectionOptions::builder()
        .read_concern(ReadConcern::majority())
        .selection_criteria(SelectionCriteria::ReadPreference(ReadPreference::Primary))
        .build();
    db.collection_with_options("stateSnapshots", options)
}

// verus-boundary e29c33114ccdaf8823bcaca4c58f83c60b77a29941b290f815285d5451d19506 Read the bound provider's head and the matching summary before replaying a missing or behind order.
async fn reconcile_order(
    db: &Database,
    view: &MongoProjection,
    redis_settings: &impl Fn() -> StoreResult<HashMap<String, String>>,
    stream: &str,
    binding: &Document,
) -> StoreResult<ProjectionOutcome> {
    let id = stream
        .strip_prefix(ORDER_STREAMS.start)
        .ok_or("invalid order stream binding")?;
    let provider = binding.get_str("eventStore")?;
    let mut settings = if provider == "redis" {
        redis_settings()?
    } else {
        HashMap::new()
    };
    settings.insert("EVENT_STORE_PROVIDER".into(), provider.into());
    let journal = Journal(providers(db, stream, &settings)?);
    let head = journal.0.events.head().await?;
    if !business_policy::check_order_head(head)? {
        return Ok(ProjectionOutcome::Empty);
    }
    match view.get::<cqrs::Summary>(id, head).await? {
        QueryResult::Ready { .. } => Ok(ProjectionOutcome::Current),
        QueryResult::Missing | QueryResult::Behind { .. } => {
            journal
                .project_at_least::<Order>(view, id, head, summary)
                .await?;
            Ok(ProjectionOutcome::Repaired)
        }
    }
}

/// The position is the full binding key, including a failed order. Restart a new round from None.
// verus-boundary af950ac862468b841db871bf79eda9f70c9c32153abdce52254547ec1b276a3d Limit the MongoDB range scan and account for each attempted order using count_projection.
async fn reconcile_batch(
    db: &Database,
    view: &MongoProjection,
    settings: &impl Fn() -> StoreResult<HashMap<String, String>>,
    after: Option<&str>,
    limit: NonZeroU32,
) -> StoreResult<ReconcileBatch> {
    let mut range = doc! {"$gte":ORDER_STREAMS.start, "$lt":ORDER_STREAMS.end};
    if let Some(last) = after {
        range.insert("$gt", last);
    }
    let mut cursor = order_bindings(db)
        .find(doc! {"_id": range})
        .collation(Collation::builder().locale("simple").build())
        .projection(doc! {"_id":1,"eventStore":1})
        .sort(doc! {"_id":1})
        .limit(i64::from(limit.get()))
        .batch_size(limit.get())
        .await?;
    let mut batch = ReconcileBatch::default();
    while cursor.advance().await? {
        let binding = cursor.deserialize_current()?;
        let stream = binding.get_str("_id")?;
        let outcome = match reconcile_order(db, view, settings, stream, &binding).await {
            Ok(outcome) => outcome,
            Err(error) => {
                batch
                    .first_failure
                    .get_or_insert_with(|| format!("reconciling {stream:?}: {error}"));
                ProjectionOutcome::Failed
            }
        };
        batch.counts = count_projection(batch.counts, outcome).ok_or("batch count exhausted")?;
        batch.last_stream = Some(stream.into());
    }
    Ok(batch)
}

/// Run once at host startup or explicit recovery, independent of Redis deliveries.
/// New or changed orders behind the scan position are covered by the next round.
// verus-boundary a19268d96dd812e3ebc0b188ec0a4d143ecd96f09be1b67a5118a51c5623deac Fix the round budget from MongoDB and hand off each bounded report before continuing.
async fn recover_on_start(
    db: &Database,
    view: &MongoProjection,
    settings: &impl Fn() -> StoreResult<HashMap<String, String>>,
    limit: NonZeroU32,
    mut report: impl FnMut(&ReconcileBatch),
) -> StoreResult<usize> {
    let mut remaining = order_bindings(db)
        .count_documents(doc! {"_id":{"$gte":ORDER_STREAMS.start,"$lt":ORDER_STREAMS.end}})
        .collation(Collation::builder().locale("simple").build())
        .await?;
    let mut after = None;
    let mut total = 0;
    let mut failure = None;
    while let Some(size) = NonZeroU32::new(recovery_limit(remaining, limit.get())) {
        let batch = reconcile_batch(db, view, settings, after.as_deref(), size).await?;
        report(&batch);
        total =
            reconciled_orders(total, &batch.counts).ok_or("reconciled order count exhausted")?;
        failure = failure.or(batch.first_failure);
        after = batch.last_stream;
        if after.is_none() {
            break;
        }
        remaining -= u64::from(size.get());
    }
    match failure {
        Some(error) => Err(error.into()),
        None => Ok(total),
    }
}

// verus-boundary 947095a35d6f256f2eb698f5b2937143ab5591b7339ecbd405bacfc78fe27692 Open the summary index once and report recovery batches on stderr while preserving CLI totals.
async fn reconcile(
    db: &Database,
    settings: &impl Fn() -> StoreResult<HashMap<String, String>>,
) -> StoreResult<usize> {
    let view = order_projection(db).await?;
    recover_on_start(db, &view, settings, NonZeroU32::new(64).unwrap(), |batch| {
        eprintln!("reconcile {:?} last={:?}", batch.counts, batch.last_stream);
    })
    .await
}

impl Request {
    // verus-boundary 7b2632495cd2e45cc5ac0077c713e5cfebe05056fe4216eaead24472827dbbca Read order settings from the worker environment.
    async fn execute(self) -> StoreResult<()> {
        self.execute_from(|key| std::env::var_os(key)).await
    }

    // verus-boundary 664ac03c3d100a620f3e5597afc3245c8c193e1251b2811f72d02aba1631ea2d Decode selected order settings and dispatch after resolving the request.
    async fn execute_from(
        self,
        read: impl Fn(&str) -> Option<std::ffi::OsString>,
    ) -> StoreResult<()> {
        let mut settings = HashMap::new();
        let load = |settings: &mut HashMap<String, String>, keys: &[&str]| -> StoreResult<()> {
            for &key in keys {
                if let Some(value) = read(key) {
                    let value = value
                        .into_string()
                        .map_err(|_| format!("{key} must be UTF-8"))?;
                    settings.insert(key.into(), value);
                }
            }
            Ok(())
        };
        load(
            &mut settings,
            &[
                "ORDER_WRITE_MODE",
                "EVENT_STORE_PROVIDER",
                "STATE_STORE_PROVIDER",
                "WRITE_QUEUE_PROVIDER",
            ],
        )?;
        let selected = settings.remove("ORDER_WRITE_MODE");
        let mode = storage_scenario(&self)
            .resolve(selected.as_deref(), &settings)
            .map_err(|error| {
                format!("order storage (write mode from ORDER_WRITE_MODE): {error}")
            })?;
        let redis_settings = || {
            let mut redis = HashMap::new();
            load(
                &mut redis,
                &["REDIS_URL", "REDIS_AOF_REPLICAS", "REDIS_EVENT_MAX_ENTRIES"],
            )?;
            Ok(redis)
        };
        if settings
            .get("EVENT_STORE_PROVIDER")
            .is_some_and(|s| s == "redis")
        {
            settings.extend(redis_settings()?);
        } else if matches!(
            self,
            Self::Submit(_) | Self::Enqueue(_) | Self::Consume | Self::ProjectNext
        ) {
            load(&mut settings, &["REDIS_URL"])?;
        }
        match settings.get("WRITE_QUEUE_PROVIDER").map(String::as_str) {
            Some("redis") => load(
                &mut settings,
                &["WRITE_QUEUE_REDIS_URL", "WRITE_QUEUE_REDIS_AOF_REPLICAS"],
            )?,
            Some("kafka") => load(
                &mut settings,
                &[
                    "WRITE_QUEUE_KAFKA_BROKERS",
                    "WRITE_QUEUE_KAFKA_TOPIC",
                    "WRITE_QUEUE_KAFKA_PARTITION",
                    "WRITE_QUEUE_KAFKA_GROUP",
                ],
            )?,
            _ => {}
        }
        let settings = &settings;
        let redis_url = || {
            settings
                .get("REDIS_URL")
                .map(String::as_str)
                .ok_or("missing REDIS_URL")
        };
        match self {
            Self::MemoryDemo => ship_order(Entity::memory()).await?,
            Self::Ship(id) => ship(&id, mode.ok_or("missing ship mode")?, settings).await?,
            Self::Project(id) => {
                let db = database().await?;
                let journal = order_journal(&db, &id, settings)?;
                let target = order_projection(&db).await?;
                let revision =
                    require_projected_revision(project_order(&journal, &target, &id).await?)?;
                println!("Projected revision {revision}");
            }
            Self::Reconcile => {
                let count = reconcile(&database().await?, &redis_settings).await?;
                println!("Reconciled {count} orders");
            }
            Self::Get(id, min) => match cqrs::get(&database().await?, &id, min).await? {
                QueryResult::Missing => println!("Missing"),
                QueryResult::Behind { revision } => println!("Behind revision {revision}"),
                QueryResult::Ready { revision, value } => {
                    println!("Ready revision {revision} shipped={}", value.shipped)
                }
            },
            Self::Enqueue(id) => {
                let commands = cqrs::commands(&database().await?, redis_url()?).await?;
                let queued = cqrs::enqueue(&commands, &id).await?;
                println!("Queued {}", queued.message_id);
            }
            Self::Submit(id) => {
                let db = database().await?;
                let notices = cqrs::notices(&db, redis_url()?).await?;
                let receipt = cqrs::submit(&db, &notices, &id).await?;
                println!("Committed revision {}", receipt.revision);
            }
            Self::Consume => {
                let db = database().await?;
                let url = redis_url()?;
                let commands = cqrs::commands(&db, url).await?;
                let notices = cqrs::notices(&db, url).await?;
                match cqrs::consume(&db, &commands, &notices, cqrs::IDLE).await? {
                    Some(receipt) => println!("Committed revision {}", receipt.revision),
                    None => println!("No command received"),
                }
            }
            Self::ProjectNext => {
                let db = database().await?;
                let notices = cqrs::notices(&db, redis_url()?).await?;
                let view = order_projection(&db).await?;
                match cqrs::project_next(&db, &notices, &view, cqrs::IDLE).await? {
                    Some(revision) => println!("Projected revision {revision}"),
                    None => println!("No notice received"),
                }
            }
        }
        Ok(())
    }
}

// verus-boundary 680d6cd34880c6f641a6f3a6944cdaeb781e9474681d54bd3f84cbc67390c4c7 Dispatch OS arguments to the worker pipe or the verified request parser.
fn main() -> StoreResult<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args == ["--instance"] {
        instances::serve()
    } else {
        let minimum = business_policy::minimum_argument(&args)
            .map(str::parse::<i64>)
            .transpose()?;
        instances::run(business_policy::parse_request(&args, minimum)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono_kameo_es::{projection::ProjectionStore, Record};
    use mongodb::bson::oid::ObjectId;

    #[tokio::test]
    async fn reads_only_selected_storage_options() {
        for queue in [None, Some("redis")] {
            let result = Request::Ship("scratch".into())
                .execute_from(|key| match key {
                    "ORDER_WRITE_MODE" => Some("memory".into()),
                    "EVENT_STORE_PROVIDER" | "STATE_STORE_PROVIDER" => None,
                    "WRITE_QUEUE_PROVIDER" => queue.map(Into::into),
                    _ => panic!("unexpected backend setting {key}"),
                })
                .await;
            assert_eq!(result.is_ok(), queue.is_none());
        }
    }

    #[tokio::test]
    async fn explicit_order_mode_is_not_ignored_on_read_or_fixed_paths() {
        for request in [Request::Project("one".into()), Request::Consume] {
            let err = request
                .execute_from(|key| match key {
                    "ORDER_WRITE_MODE" => Some("memory".into()),
                    "EVENT_STORE_PROVIDER" | "STATE_STORE_PROVIDER" | "WRITE_QUEUE_PROVIDER" => {
                        None
                    }
                    _ => panic!("read connection setting {key} before validation"),
                })
                .await
                .unwrap_err();
            assert!(err.to_string().contains("ORDER_WRITE_MODE"));
        }
    }

    #[tokio::test]
    async fn memory_ship_rejects_a_queue_before_accepting_the_order() {
        let settings: HashMap<String, String> = HashMap::from([
            ("ORDER_WRITE_MODE".into(), "memory".into()),
            ("WRITE_QUEUE_PROVIDER".into(), "redis".into()),
        ]);
        let err = Request::Ship("scratch".into())
            .execute_from(|key| settings.get(key).map(std::ffi::OsString::from))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("WRITE_QUEUE_PROVIDER"));
    }

    #[test]
    fn order_storage_allowlist() {
        use chrono_kameo_es::WriteMode::{Durable, Memory, WriteBehind};
        let ship = Request::Ship("42".into());
        let project = Request::Project("42".into());
        let mut samples = Vec::new();
        let mut accepted = 0;
        let fixed = [
            Request::MemoryDemo,
            Request::Reconcile,
            Request::Submit("42".into()),
            Request::Enqueue("42".into()),
            Request::Consume,
            Request::ProjectNext,
            Request::Get("42".into(), 1),
        ];
        for mode in [
            None,
            Some("memory"),
            Some("durable"),
            Some("write_behind"),
            Some(""),
            Some("other"),
        ] {
            for event in [None, Some("mongo"), Some("redis"), Some(""), Some("other")] {
                for state in [None, Some("mongo"), Some("redis"), Some("")] {
                    for queue in [
                        None,
                        Some("memory"),
                        Some("redis"),
                        Some("kafka"),
                        Some(""),
                        Some("other"),
                    ] {
                        let settings: HashMap<String, String> = [
                            ("EVENT_STORE_PROVIDER", event),
                            ("STATE_STORE_PROVIDER", state),
                            ("WRITE_QUEUE_PROVIDER", queue),
                            ("MONGODB_URI", Some("shared")),
                            ("REDIS_URL", Some("shared")),
                        ]
                        .into_iter()
                        .filter_map(|(key, value)| Some((key.into(), value?.into())))
                        .collect();
                        let journal = matches!(event, None | Some("mongo" | "redis"))
                            && matches!(state, None | Some("mongo"));
                        let expected = match (mode, queue) {
                            (Some("memory"), None) if event.is_none() && state.is_none() => {
                                Some(Memory)
                            }
                            (None | Some("durable"), None) if journal => Some(Durable),
                            (Some("write_behind"), None | Some("memory" | "redis")) if journal => {
                                Some(WriteBehind)
                            }
                            (Some("write_behind"), Some("kafka"))
                                if journal && cfg!(feature = "kafka") =>
                            {
                                Some(WriteBehind)
                            }
                            _ => None,
                        };
                        let mut resolve = |request| {
                            let start = std::time::Instant::now();
                            let result = storage_scenario(request).resolve(mode, &settings);
                            samples.push(start.elapsed().as_nanos());
                            accepted += usize::from(result.is_ok());
                            result
                        };
                        assert_eq!(resolve(&ship).ok(), expected.map(Some), "{settings:?}");
                        let valid = mode.is_none() && journal && queue.is_none();
                        assert_eq!(
                            resolve(&project).ok(),
                            valid.then_some(None),
                            "{mode:?} {settings:?}"
                        );
                        for request in &fixed {
                            assert_eq!(
                                resolve(request).ok(),
                                [mode, event, state, queue]
                                    .iter()
                                    .all(Option::is_none)
                                    .then_some(None),
                                "{request:?} {settings:?}"
                            );
                        }
                    }
                }
            }
        }
        assert_eq!(accepted, if cfg!(feature = "kafka") { 50 } else { 44 });
        samples.sort_unstable();
        println!(
            "selectors={} accepted={accepted} p95_ns={}",
            samples.len(),
            samples[(samples.len() * 95).div_ceil(100) - 1]
        );
    }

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
        let failure = reconcile(db, &|| Ok(mongo_settings.clone()))
            .await
            .unwrap_err();
        assert!(failure.to_string().contains(redis_id));
        let expected = doc! {"_id":"first", "revision":3_i64, "shipped":true};
        assert_eq!(view.0.find_one(doc! {}).await?, Some(expected.clone()));
        assert_eq!(view.0.count_documents(doc! {}).await?, 1);

        db.run_command(doc! {"collMod":"orderSummary", "validator":{}})
            .await?;
        assert_eq!(reconcile(db, &|| Ok(mongo_settings.clone())).await?, 2);
        // Simulate a delayed worker publishing a revision it recovered earlier.
        view.put("first", 2, json!({"shipped": false})).await?;
        assert_eq!(view.0.find_one(doc! {"_id":"first"}).await?, Some(expected));
        assert_eq!(reconcile(db, &|| Ok(redis_settings.clone())).await?, 2);
        assert_eq!(
            view.0.find_one(doc! {"_id":redis_id}).await?,
            Some(doc! {"_id":redis_id, "revision":3_i64, "shipped":true})
        );
        assert_eq!(view.0.count_documents(doc! {}).await?, 2);
        Ok(())
    }
}
