use super::*;
use crate::recovery_policy::{command_policy::append_revision, storage_policy};
use ::redis::{
    aio::ConnectionManager,
    streams::{StreamId, StreamRangeReply},
    Client,
};
use std::{
    fmt,
    num::{NonZeroU32, NonZeroUsize},
    sync::LazyLock,
    time::Duration,
};
use tokio::sync::OnceCell;

// Redis retains last-generated-id after trimming the last retained event.
static HEAD: LazyLock<Vec<u8>> = LazyLock::new(|| storage_policy::redis_stream_script(false));
static APPEND: LazyLock<Vec<u8>> = LazyLock::new(|| storage_policy::redis_stream_script(true));

/// The expected revision matched, but this stream already holds its configured
/// maximum number of events. The append did not change the stream.
#[derive(Debug, PartialEq, Eq)]
pub struct RedisStreamFull {
    pub max_entries: u32,
}

impl fmt::Display for RedisStreamFull {
    // verus-boundary 607b4757fdefc0ef564b9a862f8236a8ea7ef4f94fe218e65890244b2dc99763 Renders the configured Redis limit through std::fmt.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Redis event stream reached its limit of {} entries",
            self.max_entries
        )
    }
}

impl Error for RedisStreamFull {}

pub(super) struct RedisEventStore {
    client: Client,
    conn: OnceCell<ConnectionManager>,
    key: String,
    replicas: u32,
    max_entries: Option<NonZeroU32>,
}

impl RedisEventStore {
    // verus-boundary 01b2aa8a7cd6bf4821183da06f59c2eec55f632c77c077883649a728fa5358bd Initializes Redis connection state and the namespaced stream key.
    pub fn new(
        namespace: &str,
        stream: &str,
        url: &str,
        replicas: u32,
        max_entries: Option<NonZeroU32>,
    ) -> StoreResult<Self> {
        Ok(Self {
            client: Client::open(url).map_err(|_| "invalid REDIS_URL")?,
            conn: OnceCell::new(),
            key: format!("chrono:events:v1:{namespace}:{stream}"),
            replicas,
            max_entries,
        })
    }
    // verus-boundary fca5c076a72fa3633eaaa70a8e6717c8d90e68ae9f80a247d557af9e970206a1 Caches the asynchronous Redis connection manager through Tokio OnceCell.
    async fn connection(&self) -> StoreResult<ConnectionManager> {
        let conn = self
            .conn
            .get_or_try_init(|| async {
                let config = ::redis::aio::ConnectionManagerConfig::new()
                    .set_number_of_retries(1)
                    .set_connection_timeout(Some(Duration::from_secs(2)))
                    .set_response_timeout(Some(Duration::from_secs(5)));
                self.client.get_connection_manager_with_config(config).await
            })
            .await?;
        Ok(conn.clone())
    }
}

// verus-boundary 58249a3c92b4fb626ed5197e14b856582b1b00033954c678c4054544ebf33e7e Decodes the Redis stream ID suffix and signed decimal revision.
fn revision(id: &str) -> StoreResult<i64> {
    Ok(id.strip_suffix("-0").ok_or("invalid event ID")?.parse()?)
}

// verus-boundary 88243187d34ed5da4ad5cadfeca0de5b6f13dcc316259d88c5270e2a350ca749 Converts a Redis StreamId and its payload field into a record.
fn stream_record(entry: &StreamId) -> StoreResult<Record> {
    Ok(Record {
        revision: revision(&entry.id)?,
        payload: entry.get("payload").ok_or("missing event payload")?,
    })
}

#[async_trait]
impl EventStore for RedisEventStore {
    // verus-boundary b54b4755eddba6b1292a57b8a11269c56c812c8234bb279fdc67760f08fbe3f2 Executes the verified stream-head EVAL script and decodes the ID.
    async fn head(&self) -> StoreResult<i64> {
        let id: String = ::redis::cmd("EVAL")
            .arg(HEAD.as_slice())
            .arg(1)
            .arg(&self.key)
            .query_async(&mut self.connection().await?)
            .await?;
        revision(&id)
    }
    // verus-boundary 69739c1acd1975bc755b29890d79393e1427d688a12ebf30d33fef893fa35fac Pipelines the append_revision result and verified append script with WAITAOF and translates append_reply.
    async fn append(&self, expected: i64, payload: &str) -> StoreResult<bool> {
        let Some(next) = append_revision(expected)? else {
            return Ok(false);
        };
        let max_entries = self.max_entries.map_or(0, NonZeroU32::get);
        // WAITAOF acknowledges writes on this pipeline's physical connection.
        let (status, (local, replicas)): (i64, (u32, u32)) = ::redis::pipe()
            .cmd("EVAL")
            .arg(APPEND.as_slice())
            .arg(1)
            .arg(&self.key)
            .arg(format!("{expected}-0"))
            .arg(format!("{next}-0"))
            .arg(payload)
            .arg(storage_policy::redis_last_admissible_len(max_entries).map_or(-1, i64::from))
            .cmd("WAITAOF")
            .arg(1)
            .arg(self.replicas)
            .arg(3000)
            .query_async(&mut self.connection().await?)
            .await?;
        use storage_policy::AppendReply;
        match storage_policy::append_reply(status, local, replicas, self.replicas) {
            AppendReply::AtCapacity => Err(RedisStreamFull { max_entries }.into()),
            AppendReply::Conflict => Ok(false),
            AppendReply::Durable => Ok(true),
            AppendReply::Unconfirmed => Err("Redis AOF acknowledgement unavailable".into()),
            AppendReply::Invalid => Err("invalid Redis event append response".into()),
        }
    }
    // verus-boundary ba100615cb7f66ddb4281e1dbe2ac138d6a2fe6b46c8ab019ca1c8108b1e8721 Encodes the Redis XRANGE interval and decodes the returned entries.
    async fn read(&self, after: i64, through: i64) -> StoreResult<Vec<Record>> {
        let page: StreamRangeReply = ::redis::cmd("XRANGE")
            .arg(&self.key)
            .arg(format!("({after}-0"))
            .arg(format!("{through}-0"))
            .arg("COUNT")
            .arg(PAGE)
            .query_async(&mut self.connection().await?)
            .await?;
        page.ids.iter().map(stream_record).collect()
    }
    // verus-boundary c9ea38d890538e940a6dc1d3fb12d82474add3f654921cd7e6322508057f9fff Executes confirm_script and supplies the WAITAOF response to confirmation_reply.
    async fn confirmed(&self, record: &Record) -> StoreResult<bool> {
        // A reader on a fresh connection cannot WAITAOF a previous connection's
        // write directly. Fence the exact observed value with a subsequent write.
        let (same, (local, replicas)): (bool, (u32, u32)) = ::redis::pipe()
            .cmd("EVAL")
            .arg(storage_policy::confirm_script())
            .arg(2)
            .arg(&self.key)
            .arg(format!("chrono:confirm:{}", self.key))
            .arg(format!("{}-0", record.revision))
            .arg(&record.payload)
            .cmd("WAITAOF")
            .arg(1)
            .arg(self.replicas)
            .arg(3000)
            .query_async(&mut self.connection().await?)
            .await?;
        storage_policy::confirmation_reply(same, local, replicas, self.replicas)
            .ok_or_else(|| "Redis event confirmation unavailable".into())
    }
    // verus-boundary b2abc6ad681d481a97f72bd0958acad9f8b21e45a9d815ac2f6f88fe55bd6f1f Invokes the Redis batch API with a nonzero page size.
    async fn prune(&self, through: i64) -> StoreResult<bool> {
        self.prune_batch(through, NonZeroUsize::new(PAGE).unwrap())
            .await
    }
    // verus-boundary a14de588b5a5c46004fbaa6bee6c18b42dfccb8c17cdcea94d13f994f659909c Reads trim_record's chosen boundary, fences it and issues XTRIM on the service.
    async fn prune_batch(&self, through: i64, limit: NonZeroUsize) -> StoreResult<bool> {
        if through <= 0 {
            return Ok(false);
        }
        let mut conn = self.connection().await?;
        let end = format!("{through}-0");
        // Each revision occupies one distinct ID. The first retained ID bounds
        // this batch without downloading all the event payloads in it.
        let (oldest, newest): (StreamRangeReply, StreamRangeReply) = ::redis::pipe()
            .cmd("XRANGE")
            .arg(&self.key)
            .arg("-")
            .arg(&end)
            .arg("COUNT")
            .arg(1)
            .cmd("XREVRANGE")
            .arg(&self.key)
            .arg(&end)
            .arg("-")
            .arg("COUNT")
            .arg(1)
            .query_async(&mut conn)
            .await?;
        let (Some(first), Some(last)) = (oldest.ids.first(), newest.ids.first()) else {
            return Ok(false);
        };
        use storage_policy::TrimRecord;
        let (more, record) = storage_policy::trim_record(
            revision(&first.id)?,
            revision(&last.id)?,
            through,
            limit.get(),
        )
        .ok_or("Redis returned an event outside the requested prune range")?;
        let last = match record {
            TrimRecord::Last => stream_record(last)?,
            TrimRecord::First => stream_record(first)?,
            TrimRecord::Lookup(boundary) => {
                let page: StreamRangeReply = ::redis::cmd("XREVRANGE")
                    .arg(&self.key)
                    .arg(format!("{boundary}-0"))
                    .arg("-")
                    .arg("COUNT")
                    .arg(1)
                    .query_async(&mut conn)
                    .await?;
                let Some(entry) = page.ids.first() else {
                    // A concurrent trim already reclaimed this batch.
                    return Ok(more);
                };
                stream_record(entry)?
            }
        };
        // A historical snapshot may cover writes that lacked replica confirmation.
        // Fence the exact trim boundary even when replay started at that snapshot.
        if !self.confirmed(&last).await? {
            let after = crate::recovery_policy::confirmation_start(last.revision)
                .ok_or("invalid Redis prune revision")?;
            if self.read(after, last.revision).await?.is_empty() {
                // Another checkpointer passed this boundary while we fenced it.
                return Ok(more);
            }
            return Err("Redis prune boundary changed before confirmation".into());
        }
        ::redis::cmd("XTRIM")
            .arg(&self.key)
            .arg("MINID")
            .arg("=")
            .arg(format!("{}-1", last.revision))
            .query_async::<u64>(&mut conn)
            .await?;
        Ok(more)
    }
}
