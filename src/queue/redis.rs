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

    async fn persist<T: ::redis::FromRedisValue>(
        &self,
        pipeline: &mut ::redis::Pipeline,
    ) -> StoreResult<T> {
        let (reply, (local, replicas)): (T, (u32, u32)) = pipeline
            .cmd("WAITAOF")
            .arg(1)
            .arg(self.replicas)
            .arg(3000)
            .query_async(&mut self.conn.clone())
            .await?;
        if !storage_policy::aof_durable(local, replicas, self.replicas) {
            return Err("Redis queue AOF acknowledgement unavailable".into());
        }
        Ok(reply)
    }

    fn oldest(&self) -> ::redis::Cmd {
        let mut cmd = ::redis::cmd("XRANGE");
        cmd.arg(&self.key).arg("-").arg("+").arg("COUNT").arg(1);
        cmd
    }
}

fn delivery(page: StreamRangeReply) -> StoreResult<Option<Delivery>> {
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

#[async_trait]
impl WriteQueue for RedisQueue {
    async fn enqueue(&self, record: Record) -> StoreResult<()> {
        self.persist::<String>(
            ::redis::pipe()
                .cmd("XADD")
                .arg(&self.key)
                .arg("*")
                .arg("record")
                .arg(serde_json::to_string(&record)?),
        )
        .await?;
        Ok(())
    }
    async fn receive(&self) -> StoreResult<Option<Delivery>> {
        delivery(self.oldest().query_async(&mut self.conn.clone()).await?)
    }
    async fn receive_for_recovery(&self) -> StoreResult<Option<Delivery>> {
        // WAITAOF covers writes on this connection. A write after XRANGE in
        // the same pipeline also covers any deletions reflected in that read.
        let page = self
            .persist(
                ::redis::pipe()
                    .add_command(self.oldest())
                    .cmd("SET")
                    .arg(format!("chrono:confirm:{}", self.key))
                    .arg("1")
                    .arg("PX")
                    .arg(60000)
                    .ignore(),
            )
            .await?;
        delivery(page)
    }
    async fn acknowledge(&self, delivery: &Delivery) -> StoreResult<()> {
        // Compare the decoded record so previously written JSON encodings are
        // treated the same as the producer's current encoding. A Redis stream
        // entry is immutable. Recheck the ID atomically before deleting it.
        let Some(front) = self.receive().await? else {
            return Err("Redis queue receipt missing".into());
        };
        if !storage_policy::receipt_matches_front(
            front.record == delivery.record,
            front.receipt == delivery.receipt,
        ) {
            return Err("Redis queue acknowledgement mismatch".into());
        }
        let delete_front = r#"
local front = redis.call('XRANGE',KEYS[1],'-','+','COUNT',1)
if #front == 0 or front[1][1] ~= ARGV[1] then return 0 end
return redis.call('XDEL',KEYS[1],ARGV[1])"#;
        if self
            .persist::<u64>(
                ::redis::pipe()
                    .cmd("EVAL")
                    .arg(delete_front)
                    .arg(1)
                    .arg(&self.key)
                    .arg(&front.receipt),
            )
            .await?
            != 1
        {
            return Err("Redis queue receipt missing".into());
        }
        Ok(())
    }
}
