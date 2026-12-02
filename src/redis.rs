use super::*;
use ::redis::{
    aio::ConnectionManager,
    streams::{StreamId, StreamRangeReply},
    Client,
};
use std::time::Duration;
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
const APPEND: &str = r#"
if last ~= ARGV[1] then return 0 end
redis.call('XADD', KEYS[1], ARGV[2], 'payload', ARGV[3])
return 1
"#;

pub(super) struct RedisEventStore {
    client: Client,
    conn: OnceCell<ConnectionManager>,
    key: String,
    replicas: u32,
}

impl RedisEventStore {
    pub fn new(namespace: &str, stream: &str, url: &str, replicas: u32) -> StoreResult<Self> {
        Ok(Self {
            client: Client::open(url).map_err(|_| "invalid REDIS_URL")?,
            conn: OnceCell::new(),
            key: format!("chrono:events:v1:{namespace}:{stream}"),
            replicas,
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
        let next = expected.checked_add(1).ok_or("stream exhausted")?;
        // WAITAOF acknowledges writes on this pipeline's physical connection.
        let (appended, (local, replicas)): (bool, (u32, u32)) = ::redis::pipe()
            .cmd("EVAL")
            .arg(format!("{HEAD}{APPEND}"))
            .arg(1)
            .arg(&self.key)
            .arg(format!("{expected}-0"))
            .arg(format!("{next}-0"))
            .arg(payload)
            .cmd("WAITAOF")
            .arg(1)
            .arg(self.replicas)
            .arg(3000)
            .query_async(&mut self.connection().await?)
            .await?;
        if appended && (local != 1 || replicas < self.replicas) {
            return Err("Redis AOF acknowledgement unavailable".into());
        }
        Ok(appended)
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
        if same && (local != 1 || replicas < self.replicas) {
            return Err("Redis event confirmation unavailable".into());
        }
        Ok(same)
    }
    async fn prune(&self, through: i64) -> StoreResult<bool> {
        let mut conn = self.connection().await?;
        let prefix: StreamRangeReply = ::redis::cmd("XRANGE")
            .arg(&self.key)
            .arg("-")
            .arg(format!("{through}-0"))
            .arg("COUNT")
            .arg(PAGE + 1)
            .query_async(&mut conn)
            .await?;
        let Some(last) = prefix.ids.iter().take(PAGE).next_back() else {
            return Ok(false);
        };
        // A historical snapshot may cover writes that lacked replica confirmation.
        // Fence the exact trim boundary even when replay started at that snapshot.
        let last = stream_record(last)?;
        if !self.confirmed(&last).await? {
            return Err("Redis prune boundary changed before confirmation".into());
        }
        ::redis::cmd("XTRIM")
            .arg(&self.key)
            .arg("MINID")
            .arg("=")
            .arg(format!("{}-1", last.revision))
            .query_async::<u64>(&mut conn)
            .await?;
        Ok(prefix.ids.len() > PAGE)
    }
}
