//! One delivery per invocation. A service can reuse the streams and database handles.
use super::*;
use business_policy::{order_stream, shipment_notice, stream_key, Notice, Shipment};
use chrono_kameo_es::{messaging::RedisStream, projection::QueryResult};
use kameo::error::SendError;

#[cfg(test)]
#[path = "cqrs_tests.rs"]
mod tests;

pub(super) const IDLE: Duration = Duration::from_secs(60);

#[derive(Debug, Deserialize, PartialEq)]
struct Summary {
    shipped: bool,
}

// verus-boundary e93d8fd52460d892a98d465a5b6313798efb4b7a045de7b6b8a3c475fe0d555b Obtain the MongoDB database name for the verified Redis stream_key.
fn key(db: &Database, kind: &str) -> String {
    stream_key(db.name(), kind)
}

// verus-boundary c06e32daa9ef92ea1918c0443851bc71453fcc3129e35834f77d9bf61a79b7e5 Connect the Redis Streams client for shipment commands.
pub(super) async fn commands(db: &Database, url: &str) -> StoreResult<RedisStream<String>> {
    RedisStream::connect(url, &key(db, "ship")).await
}

// verus-boundary 14b4814c488bc92a283f88893a09cefed00cd49758758081aa0ebe2d1cf366b2 Connect the Redis Streams client for typed projection notices.
pub(super) async fn notices(db: &Database, url: &str) -> StoreResult<RedisStream<Notice>> {
    RedisStream::connect(url, &key(db, "project")).await
}

// verus-boundary 00289553e2ed08d9990741d4d9208efdec81a93df22fba54e12043fb94a2b30c Await Kameo shipment or journal restoration and publish the verified shipment_notice to Redis.
pub(super) async fn submit(
    db: &Database,
    notices: &RedisStream<Notice>,
    id: &str,
) -> StoreResult<i64> {
    let journal = Journal::mongo(db, &order_stream(id))?;
    let actor = OrderActor::spawn(OrderActor(Entity::open(journal.clone(), false)));
    let response = actor.ask(Ship).await;
    actor.stop_gracefully().await?;
    actor.wait_for_shutdown_result().await?;
    let shipment = match response {
        Ok(revision) => Shipment::Committed(revision),
        // Order::ship has exactly one rejection. Confirm the existing shipment
        // before reissuing a notice after a crash between commit and XACK.
        Err(SendError::HandlerError(CommandError::Rejected(_))) => {
            let (current, _) = journal.restore::<Order>().await?;
            Shipment::Restored {
                shipped: current.state.shipped,
                revision: current.revision,
            }
        }
        Err(err) => return Err(err.to_string().into()),
    };
    let notice = shipment_notice(id, shipment)?;
    let revision = notice.revision;
    notices
        .publish(&notice)
        .await
        .map_err(|e| format!("committed revision {revision}, notification unconfirmed: {e}"))?;
    Ok(revision)
}

// verus-boundary 87af6f9e0a2c084c80386968110029871dd4267563ef4ee0316c2ce730d38f55 Receive a Redis command and acknowledge it only after submit confirms notice publication.
pub(super) async fn consume(
    db: &Database,
    commands: &RedisStream<String>,
    notices: &RedisStream<Notice>,
    idle: Duration,
) -> StoreResult<Option<i64>> {
    let Some(job) = commands.receive("shipping", "worker", idle).await? else {
        return Ok(None);
    };
    let revision = submit(db, notices, &job.message).await?;
    job.acknowledge().await?;
    Ok(Some(revision))
}

// verus-boundary b956adcf112e5410e629b44c4a912468b2466f19b52156ca7eb0f9a66624b091 Await a versioned MongoDB projection before acknowledging the Redis notice.
pub(super) async fn project_next(
    db: &Database,
    notices: &RedisStream<Notice>,
    view: &MongoProjection,
    idle: Duration,
) -> StoreResult<Option<i64>> {
    let Some(job) = notices.receive("summary", "worker", idle).await? else {
        return Ok(None);
    };
    let Notice { id, revision } = &job.message;
    let minimum = require_projected_revision(*revision)?;
    let actual = Journal::mongo(db, &order_stream(id))?
        .project_at_least::<Order>(view, id, minimum, summary)
        .await?;
    job.acknowledge().await?;
    Ok(Some(actual))
}

// verus-boundary 7b050825efbbfcecac2ba49c412700312e95f4a060b30d5a346560e1dd8a7243 Perform a single typed MongoDB lookup and print its missing, behind or ready response.
pub(super) async fn get(db: &Database, id: &str, minimum: i64) -> StoreResult<()> {
    let view = MongoProjection(db.collection("orderSummary"));
    match view.get::<Summary>(id, minimum).await? {
        QueryResult::Missing => println!("Missing"),
        QueryResult::Behind { revision } => println!("Behind revision {revision}"),
        QueryResult::Ready { revision, value } => {
            println!("Ready revision {revision} shipped={}", value.shipped)
        }
    }
    Ok(())
}
