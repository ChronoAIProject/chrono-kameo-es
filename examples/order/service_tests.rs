//! Correlate actual command receipt and first successful read on one monotonic clock.
use super::*;
use chrono_kameo_es::messaging::Consumer;
use futures::{stream, TryStreamExt};
use mongodb::bson::oid::ObjectId;
use std::{
    sync::{Arc, Mutex},
    time::Instant,
};
use tokio::sync::{mpsc, watch};

const N: usize = 64;
const WIDTH: usize = 8;

fn worker(group: &str) -> Consumer<'_> {
    Consumer {
        group,
        consumer: "order-service",
        min_idle: IDLE,
        max_in_flight: NonZeroUsize::new(WIDTH).unwrap(),
    }
}

type Times = Arc<Mutex<HashMap<String, Instant>>>;

async fn ship_timed(
    db: Database,
    notices: Arc<RedisStream<Notice>>,
    id: String,
    committed: Times,
) -> StoreResult<()> {
    let journal = Journal::mongo(&db, &order_stream(&id))?;
    let revision = ship_and_flush(Entity::open(journal, false)).await?;
    committed.lock().unwrap().insert(id.clone(), Instant::now());
    notices
        .publish(&shipment_notice(&id, Shipment::Committed(revision))?)
        .await?;
    Ok(())
}

fn distribution(mut us: Vec<u128>) -> serde_json::Value {
    assert_eq!(us.len(), N);
    us.sort_unstable();
    json!({"p50_us":us[N/2-1],"p95_us":us[(N*95).div_ceil(100)-1]})
}

#[tokio::test]
#[ignore = "requires TEST_MONGODB_URI and TEST_REDIS_URL"]
async fn order_service_visibility() -> StoreResult<()> {
    let mongo = Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
    let url = std::env::var("TEST_REDIS_URL")?;
    for queued in [false, true] {
        let db = mongo.database(&format!("service_{}", ObjectId::new()));
        tokio::time::timeout(Duration::from_secs(60), measure(&db, &url, queued)).await??;
        let mut redis = redis::Client::open(url.as_str())?
            .get_multiplexed_async_connection()
            .await?;
        redis::cmd("DEL")
            .arg(key(&db, "ship"))
            .arg(key(&db, "project"))
            .query_async::<()>(&mut redis)
            .await?;
        db.drop().await?;
    }
    Ok(())
}

async fn measure(db: &Database, url: &str, queued: bool) -> StoreResult<()> {
    let commands = commands(db, url).await?;
    let notices = Arc::new(notices(db, url).await?);
    let view = Arc::new(order_projection(db).await?);
    // Start with one durable order whose notification never reached Redis.
    let initial = Journal::mongo(db, &order_stream("missed"))?;
    ship_and_flush(Entity::open(initial, false)).await?;
    assert_eq!(
        recover_on_start(
            db,
            &view,
            &|| panic!("Mongo-only recovery read Redis settings"),
            NonZeroU32::MIN,
            |_| {}
        )
        .await?,
        1
    );
    assert!(matches!(
        get(db, "missed", 1).await?,
        QueryResult::Ready {
            revision: 1,
            value: Summary { shipped: true }
        }
    ));
    let started = Times::default();
    let committed = Times::default();
    let (tx, mut results) = mpsc::channel(N);
    let (stop, done) = watch::channel(false);
    let mut done2 = done.clone();
    let mut done = done;
    let project = notices.consume(
        worker("summary"),
        async { done.changed().await.unwrap() },
        |notice| {
            let (db, view, tx) = (db.clone(), view.clone(), tx.clone());
            async move {
                let id = notice.id;
                let revision = Journal::mongo(&db, &order_stream(&id))?
                    .project_at_least::<Order>(
                        view.as_ref(),
                        &id,
                        require_projected_revision(notice.revision)?,
                        summary,
                    )
                    .await?;
                assert_eq!(revision, 1);
                assert_eq!(
                    get(&db, &id, revision).await?,
                    QueryResult::Ready {
                        revision,
                        value: Summary { shipped: true }
                    }
                );
                tx.send((id, Instant::now())).await?;
                Ok(())
            }
        },
        |failure| panic!("{failure:?}"),
    );
    let wall = Instant::now();
    let drive = async {
        let inputs =
            stream::iter((0..N).map(|i| Ok::<_, Box<dyn Error + Send + Sync>>(i.to_string())));
        inputs
            .try_for_each_concurrent(WIDTH, |id| async {
                started.lock().unwrap().insert(id.clone(), Instant::now());
                if queued {
                    let receipt = enqueue(&commands, &id).await?;
                    assert_eq!(receipt.id, id);
                } else {
                    ship_timed(db.clone(), notices.clone(), id, committed.clone()).await?;
                }
                Ok(())
            })
            .await?;
        // Intentionally admit the entire asynchronous burst before starting its worker.
        let drain = Instant::now();
        let shipping = async {
            if queued {
                commands
                    .consume(
                        worker("shipping"),
                        async { done2.changed().await.unwrap() },
                        |id| ship_timed(db.clone(), notices.clone(), id, committed.clone()),
                        |failure| panic!("{failure:?}"),
                    )
                    .await?;
            }
            Ok::<_, Box<dyn Error + Send + Sync>>(())
        };
        let observe = async {
            let mut reads = HashMap::new();
            for _ in 0..N {
                let (id, time) = results.recv().await.ok_or("reader closed")?;
                assert!(reads.insert(id, time).is_none());
            }
            stop.send_replace(true);
            Ok::<_, Box<dyn Error + Send + Sync>>(reads)
        };
        let ((), reads) = tokio::try_join!(shipping, observe)?;
        Ok((reads, drain))
    };
    let ((), (reads, drain)) = tokio::try_join!(project, drive)?;
    let elapsed = wall.elapsed();
    let drained = drain.elapsed();
    for id in reads.keys() {
        assert_eq!(
            Journal::mongo(db, &order_stream(id))?
                .0
                .events
                .head()
                .await?,
            1
        );
    }
    let starts = started.lock().unwrap();
    let commits = committed.lock().unwrap();
    let latencies = |from: &HashMap<String, Instant>| {
        distribution(
            reads
                .iter()
                .map(|(id, t)| (*t - from[id]).as_micros())
                .collect(),
        )
    };
    println!(
        "{}",
        json!({"queued":queued,"requests":starts.len(),"committed":commits.len(),"visible":reads.len(),"in_flight_limit":WIDTH,
        "admitted_before_worker":if queued{N}else{0},"drain_us":queued.then_some(drained.as_micros()),
        "oldest_request_at_start_us":queued.then(||(drain-*starts.values().min().unwrap()).as_micros()),
        "wall_us":elapsed.as_micros(),"per_sec":N as f64/elapsed.as_secs_f64(),
        "request_to_read":latencies(&starts),"committed_to_read":latencies(&commits)})
    );
    Ok(())
}
