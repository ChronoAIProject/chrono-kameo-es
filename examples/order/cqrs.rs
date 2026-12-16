//! One delivery per invocation. A service can reuse the streams and database handles.
use super::*;
use business_policy::{order_stream, shipment_notice, stream_key, Notice, Shipment};
use chrono_kameo_es::{messaging::RedisStream, projection::QueryResult};
use std::{error::Error, fmt};

#[cfg(test)]
#[path = "service_tests.rs"]
mod service_tests;
#[cfg(test)]
#[path = "cqrs_tests.rs"]
mod tests;

pub(super) const IDLE: Duration = Duration::from_secs(60);

#[derive(Debug, Deserialize, PartialEq)]
pub(super) struct Summary {
    pub(super) shipped: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Queued {
    pub(super) id: String,
    pub(super) message_id: String,
}

type Cause = Box<dyn Error + Send + Sync>;

/// Only a confirmed commit carries a version usable for a read of the same ID.
#[derive(Debug)]
pub(super) enum SubmitError {
    EnqueueUnknown { id: String, source: Cause },
    Receive(Cause),
    Rejected { id: String, reason: &'static str },
    CommitUnknown { id: String, source: Cause },
    NotificationUnknown { committed: Notice, source: Cause },
    AckUnknown { notified: Notice, source: Cause },
}

impl fmt::Display for SubmitError {
    // verus-boundary 049b2a8afdcc46300b9247be15156f87f151d1dcd614fd6db1b259cccd8ef6ac Format the structured delivery stage and underlying error at the CLI boundary.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EnqueueUnknown { id, source } => {
                write!(f, "order {id:?} enqueue unconfirmed: {source}")
            }
            Self::Receive(source) => write!(f, "receiving shipment command: {source}"),
            Self::Rejected { id, reason } => write!(f, "order {id:?} rejected: {reason}"),
            Self::CommitUnknown { id, source } => {
                write!(f, "order {id:?} commit unconfirmed: {source}")
            }
            Self::NotificationUnknown { committed, source } => write!(
                f,
                "order {:?} committed revision {}, notification unconfirmed: {source}",
                committed.id, committed.revision
            ),
            Self::AckUnknown { notified, source } => write!(
                f,
                "order {:?} notified revision {}, command ACK unconfirmed: {source}",
                notified.id, notified.revision
            ),
        }
    }
}

impl Error for SubmitError {
    // verus-boundary fba3fd8fa8c6b501a9d44a127c90ddf941f4789eadce29173db9b28d517857ae Expose the original storage or transport failure through the standard error interface.
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Rejected { .. } => None,
            Self::Receive(source)
            | Self::EnqueueUnknown { source, .. }
            | Self::CommitUnknown { source, .. }
            | Self::NotificationUnknown { source, .. }
            | Self::AckUnknown { source, .. } => Some(source.as_ref()),
        }
    }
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

// verus-boundary 0876580dee6fb2273d0c7f405f908ff86af751b4ca6ded3016a17f02ab9f92e9 Return the Redis publish receipt and the original business key together.
pub(super) async fn enqueue(
    commands: &RedisStream<String>,
    id: &str,
) -> Result<Queued, SubmitError> {
    let id = id.to_owned();
    match commands.publish(&id).await {
        Ok(message_id) => Ok(Queued { id, message_id }),
        Err(source) => Err(SubmitError::EnqueueUnknown { id, source }),
    }
}

// verus-boundary 0ad2e3b084ed98ad0000e81b1333ea8fb0504ca3772b3d3abab8fe54846f2920 Open the MongoDB journal for this order and start a durable Kameo shipment.
pub(super) async fn submit(
    db: &Database,
    notices: &RedisStream<Notice>,
    id: &str,
) -> Result<Notice, SubmitError> {
    let journal =
        Journal::mongo(db, &order_stream(id)).map_err(|source| SubmitError::CommitUnknown {
            id: id.into(),
            source,
        })?;
    let entity = Entity::open(journal.clone(), false);
    submit_entity(&journal, entity, notices, id).await
}

// verus-boundary a0c9be84e447a5eb5b1fd1abff91fad972ceb2fb9ab4563161945d594415048a Await the persistent entity and its journal, then publish only a verified shipment_notice.
async fn submit_entity(
    journal: &Journal,
    entity: Entity<Order>,
    notices: &RedisStream<Notice>,
    id: &str,
) -> Result<Notice, SubmitError> {
    let unknown = |source| SubmitError::CommitUnknown {
        id: id.into(),
        source,
    };
    let shipment = match ship_and_flush(entity).await {
        Ok(revision) => Shipment::Committed(revision),
        // Order::ship has exactly one rejection. Confirm the existing shipment
        // before reissuing a notice after a crash between commit and XACK.
        Err(CommandError::Rejected(_)) => {
            let (current, _) = journal.restore::<Order>().await.map_err(unknown)?;
            Shipment::Restored {
                shipped: current.state.shipped,
                revision: current.revision,
            }
        }
        Err(CommandError::Unavailable(source)) => return Err(unknown(source)),
    };
    let committed = shipment_notice(id, shipment).map_err(|reason| SubmitError::Rejected {
        id: id.into(),
        reason,
    })?;
    match notices.publish(&committed).await {
        Ok(_) => Ok(committed),
        Err(source) => Err(SubmitError::NotificationUnknown { committed, source }),
    }
}

// verus-boundary b09a8fab82954713947279ab58423cbf41899011cc4f586617f9609d42c79076 Acknowledge a delivered Redis command only after publication and preserve its receipt on ACK failure.
pub(super) async fn consume(
    db: &Database,
    commands: &RedisStream<String>,
    notices: &RedisStream<Notice>,
    idle: Duration,
) -> Result<Option<Notice>, SubmitError> {
    let Some(job) = commands
        .receive("shipping", "worker", idle)
        .await
        .map_err(SubmitError::Receive)?
    else {
        return Ok(None);
    };
    let notified = submit(db, notices, &job.message).await?;
    match job.acknowledge().await {
        Ok(()) => Ok(Some(notified)),
        Err(source) => Err(SubmitError::AckUnknown { notified, source }),
    }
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

// verus-boundary e07a886369c7c86eee58b23fe38b73878afb0b11e9b37fc460d458aff89a7c24 Return the single MongoDB lookup without opening a writer, an index or a Redis connection.
pub(super) async fn get(
    db: &Database,
    id: &str,
    minimum: i64,
) -> StoreResult<QueryResult<Summary>> {
    let view = MongoProjection(db.collection("orderSummary"));
    view.get(id, minimum).await
}
