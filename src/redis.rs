use super::*;
use crate::recovery_policy::{command_policy::next_revision, storage_policy};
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

// Redis retains last-generated-id after XTRIM removes the last event.
const HEAD: &str = r#"
local last = '0-0'
if redis.call('EXISTS', KEYS[1]) == 1 then
    local info = redis.call('XINFO', 'STREAM', KEYS[1])
    for i = 1, #info, 2 do
        if info[i] == 'last-generated-id' then last = info[i+1]; break end
    end
end
"#;
static APPEND: LazyLock<String> = LazyLock::new(|| {
    use storage_policy::RedisAppend;
    let effect = |matches, full| match storage_policy::redis_append(matches, full) {
        RedisAppend::Conflict => "return 0",
        RedisAppend::Full => "return -1",
        RedisAppend::Insert => "redis.call('XADD', KEYS[1], ARGV[2], 'payload', ARGV[3]); return 1",
    };
    // The head comparison precedes XLEN, so a stale writer observes a conflict
    // even when the stream is full. Only the Insert leaf issues XADD.
    let conflict = effect(false, false);
    let full = effect(true, true);
    let available = effect(true, false);
    format!(
        "{HEAD}
if last ~= ARGV[1] then {conflict} end
local bound = tonumber(ARGV[4])
if bound >= 0 and redis.call('XLEN', KEYS[1]) > bound then {full} end
{available}"
    )
});

/// The expected revision matched, but this stream already holds its configured
/// maximum number of events. The append did not change the stream.
#[derive(Debug, PartialEq, Eq)]
pub struct RedisStreamFull {
    pub max_entries: u32,
}

impl fmt::Display for RedisStreamFull {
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

fn revision(id: &str) -> StoreResult<i64> {
    Ok(id.strip_suffix("-0").ok_or("invalid event ID")?.parse()?)
}

fn stream_record(entry: &StreamId) -> StoreResult<Record> {
    Ok(Record {
        revision: revision(&entry.id)?,
        payload: entry.get("payload").ok_or("missing event payload")?,
    })
}

#[async_trait]
impl EventStore for RedisEventStore {
    async fn head(&self) -> StoreResult<i64> {
        let id: String = ::redis::cmd("EVAL")
            .arg(format!("{HEAD}return last"))
            .arg(1)
            .arg(&self.key)
            .query_async(&mut self.connection().await?)
            .await?;
        revision(&id)
    }
    async fn append(&self, expected: i64, payload: &str) -> StoreResult<bool> {
        if expected < 0 {
            return Ok(false);
        }
        let next = next_revision(expected).ok_or("stream exhausted")?;
        let max_entries = self.max_entries.map_or(0, NonZeroU32::get);
        // WAITAOF acknowledges writes on this pipeline's physical connection.
        let (status, (local, replicas)): (i64, (u32, u32)) = ::redis::pipe()
            .cmd("EVAL")
            .arg(APPEND.as_str())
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
        match status {
            -1 => Err(RedisStreamFull { max_entries }.into()),
            0 => Ok(false),
            1 if storage_policy::aof_durable(local, replicas, self.replicas) => Ok(true),
            1 => Err("Redis AOF acknowledgement unavailable".into()),
            _ => Err("invalid Redis event append response".into()),
        }
    }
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
    async fn confirmed(&self, record: &Record) -> StoreResult<bool> {
        // A reader on a fresh connection cannot WAITAOF a previous connection's
        // write directly. Fence the exact observed value with a subsequent write.
        let script = r#"
local row = redis.call('XRANGE',KEYS[1],ARGV[1],ARGV[1])
if #row ~= 1 or row[1][2][1] ~= 'payload' or row[1][2][2] ~= ARGV[2] then return 0 end
redis.call('SET',KEYS[2],'1','PX',60000)
return 1"#;
        let (same, (local, replicas)): (bool, (u32, u32)) = ::redis::pipe()
            .cmd("EVAL")
            .arg(script)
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
        if same && !storage_policy::aof_durable(local, replicas, self.replicas) {
            return Err("Redis event confirmation unavailable".into());
        }
        Ok(same)
    }
    async fn prune(&self, through: i64) -> StoreResult<bool> {
        self.prune_batch(through, NonZeroUsize::new(PAGE).unwrap())
            .await
    }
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
        let first_revision = revision(&first.id)?;
        let boundary = storage_policy::batch_end(first_revision, through, limit.get())
            .ok_or("Redis returned an event outside the requested prune range")?;
        let more = revision(&last.id)? > boundary;
        let last = if !more {
            stream_record(last)?
        } else if boundary == first_revision {
            stream_record(first)?
        } else {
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
        };
        // A historical snapshot may cover writes that lacked replica confirmation.
        // Fence the exact trim boundary even when replay started at that snapshot.
        if !self.confirmed(&last).await? {
            if self
                .read(last.revision - 1, last.revision)
                .await?
                .is_empty()
            {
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
