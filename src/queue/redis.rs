use super::*;
use ::redis::{aio::ConnectionManager, streams::StreamRangeReply};

pub struct RedisQueue {
    conn: ConnectionManager,
    key: String,
    replicas: u32,
}

impl RedisQueue {
    // verus-boundary a59fa295616456e69d6544ec2bb40bbb49e144aff5978060ed98ff05573ca48b Creates the Redis client and connection manager with transport timeouts.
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

    // verus-boundary 9848a0511db8cb2907f255115f6fda602047181c4a9af7d8534d5f2fd3c06712 Pipelines WAITAOF and decodes the driver reply for aof_durable.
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

    // verus-boundary 0ed3e18d8298771ea783638e8cc58e2ada1e3b0666c497c9e6366c6c5b873425 Builds the single-entry XRANGE command for the queue key.
    fn oldest(&self) -> ::redis::Cmd {
        let mut cmd = ::redis::cmd("XRANGE");
        cmd.arg(&self.key).arg("-").arg("+").arg("COUNT").arg(1);
        cmd
    }
}

// verus-boundary 212c71b26586a11eba310a9134476d99d6296940381df5738b039219a4225748 Decodes the Redis stream ID and JSON delivery through Serde.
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
    // verus-boundary 5c0657930de64183e50ae5a403742dfabe56f9251aff3a47d6e3c10d37ac513b Serializes the record and executes a durable XADD pipeline.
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
    // verus-boundary d09781a46bb2d32e5db25d2b641ba388de6a6b948d7e09d7d23caf19b04caa9c Executes XRANGE and decodes its reply.
    async fn receive(&self) -> StoreResult<Option<Delivery>> {
        delivery(self.oldest().query_async(&mut self.conn.clone()).await?)
    }
    // verus-boundary b62e369823dfb5bd0b486a8897f9aca0e7e571f14bdba3991b4482abe0d13113 Fences observed consumption with SET and WAITAOF on one Redis connection.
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
    // verus-boundary a485a6ad75b1663f8163aea499112808cd480be5594fcf35b91bba796ca4aa80 Passes pending_matches to the atomic delete_front_script path and checks removed_one.
    async fn acknowledge(&self, delivery: &Delivery) -> StoreResult<()> {
        // Compare the decoded record so previously written JSON encodings are
        // treated the same as the producer's current encoding. A Redis stream
        // entry is immutable. Recheck the ID atomically before deleting it.
        let Some(front) = self.receive().await? else {
            return Err("Redis queue receipt missing".into());
        };
        if !storage_policy::pending_matches(Some(&front), delivery) {
            return Err("Redis queue acknowledgement mismatch".into());
        }
        let removed = self
            .persist::<u64>(
                ::redis::pipe()
                    .cmd("EVAL")
                    .arg(storage_policy::delete_front_script())
                    .arg(1)
                    .arg(&self.key)
                    .arg(&front.receipt),
            )
            .await?;
        if !storage_policy::removed_one(removed) {
            return Err("Redis queue receipt missing".into());
        }
        Ok(())
    }
}
