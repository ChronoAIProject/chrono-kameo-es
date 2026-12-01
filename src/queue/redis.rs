use super::*;
use ::redis::{aio::ConnectionManager, streams::StreamRangeReply};

pub struct RedisQueue {
    conn: ConnectionManager,
    key: String,
    replicas: u32,
}

impl RedisQueue {
    pub async fn connect(url: &str, name: &str, replicas: u32) -> StoreResult<Self> {
        let client = ::redis::Client::open(url).map_err(|_| "invalid Redis queue URL")?;
        let config = ::redis::aio::ConnectionManagerConfig::new()
            .set_connection_timeout(Some(std::time::Duration::from_secs(3)))
            .set_response_timeout(Some(std::time::Duration::from_secs(6)));
        Ok(Self {
            conn: client.get_connection_manager_with_config(config).await?,
            key: format!("chrono:write-queue:v1:{name}"),
            replicas,
        })
    }

    async fn persist<T: ::redis::FromRedisValue>(&self, command: ::redis::Cmd) -> StoreResult<T> {
        let (reply, (local, replicas)): (T, (u32, u32)) = ::redis::pipe()
            .add_command(command)
            .cmd("WAITAOF")
            .arg(1)
            .arg(self.replicas)
            .arg(3000)
            .query_async(&mut self.conn.clone())
            .await?;
        if local != 1 || replicas < self.replicas {
            return Err("Redis queue AOF acknowledgement unavailable".into());
        }
        Ok(reply)
    }
}
#[async_trait]
impl WriteQueue for RedisQueue {
    async fn enqueue(&self, record: Record) -> StoreResult<()> {
        let mut cmd = ::redis::cmd("XADD");
        cmd.arg(&self.key)
            .arg("*")
            .arg("record")
            .arg(serde_json::to_string(&record)?);
        self.persist::<String>(cmd).await?;
        Ok(())
    }
    async fn receive(&self) -> StoreResult<Option<Delivery>> {
        let page: StreamRangeReply = ::redis::cmd("XRANGE")
            .arg(&self.key)
            .arg("-")
            .arg("+")
            .arg("COUNT")
            .arg(1)
            .query_async(&mut self.conn.clone())
            .await?;
        page.ids
            .into_iter()
            .next()
            .map(|entry| {
                let body: String = entry.get("record").ok_or("missing Redis queue record")?;
                Ok(Delivery {
                    record: serde_json::from_str(&body)?,
                    receipt: entry.id,
                })
            })
            .transpose()
    }
    async fn acknowledge(&self, delivery: &Delivery) -> StoreResult<()> {
        let mut cmd = ::redis::cmd("XDEL");
        cmd.arg(&self.key).arg(&delivery.receipt);
        if self.persist::<u64>(cmd).await? != 1 {
            return Err("Redis queue receipt missing".into());
        }
        Ok(())
    }
}
