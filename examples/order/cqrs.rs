//! One delivery per invocation. A service can reuse the streams and database handles.
use super::*;
use chrono_kameo_es::{messaging::RedisStream, projection::QueryResult};
use kameo::error::SendError;

#[cfg(test)]
#[path = "cqrs_tests.rs"]
mod tests;

pub(super) const IDLE: Duration = Duration::from_secs(60);

#[derive(Serialize, Deserialize)]
pub(super) struct Notice {
    id: String,
    revision: i64,
}

#[derive(Debug, Deserialize, PartialEq)]
struct Summary {
    shipped: bool,
}

fn key(db: &Database, kind: &str) -> String {
    format!("chrono:orders:v1:{}:{kind}", db.name())
}

pub(super) async fn commands(db: &Database, url: &str) -> StoreResult<RedisStream<String>> {
    RedisStream::connect(url, &key(db, "ship")).await
}

pub(super) async fn notices(db: &Database, url: &str) -> StoreResult<RedisStream<Notice>> {
    RedisStream::connect(url, &key(db, "project")).await
}

pub(super) async fn submit(
    db: &Database,
    notices: &RedisStream<Notice>,
    id: &str,
) -> StoreResult<i64> {
    let journal = Journal::mongo(db, &format!("order/{id}"))?;
    let actor = OrderActor::spawn(OrderActor(Entity::open(journal.clone(), false)));
    let response = actor.ask(Ship).await;
    actor.stop_gracefully().await?;
    actor.wait_for_shutdown_result().await?;
    let revision = match response {
        Ok(revision) => revision,
        // Order::ship has exactly one rejection. Confirm the existing shipment
        // before reissuing a notice after a crash between commit and XACK.
        Err(SendError::HandlerError(CommandError::Rejected(_))) => {
            let (current, _) = journal.restore::<Order>().await?;
            if !current.state.shipped {
                return Err("shipment not confirmed".into());
            }
            current.revision
        }
        Err(err) => return Err(err.to_string().into()),
    };
    notices
        .publish(&Notice {
            id: id.into(),
            revision,
        })
        .await
        .map_err(|e| format!("committed revision {revision}, notification unconfirmed: {e}"))?;
    Ok(revision)
}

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
    let actual = Journal::mongo(db, &format!("order/{id}"))?
        .project_at_least::<Order>(view, id, minimum, summary)
        .await?;
    job.acknowledge().await?;
    Ok(Some(actual))
}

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
