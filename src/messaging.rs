//! At-least-once delivery for commands and projection notifications. Give each
//! message type a separate stream key. Consumers must tolerate duplicates,
//! including a lost reply after Redis has already applied a write.
//!
//! Requires Redis 7.2+ with AOF enabled. Publishing and acknowledging wait for
//! local fsync only. Keep the stream and group state out of eviction and retain
//! entries until every required group has processed them. XACK does not trim.

use crate::{recovery_policy::storage_policy, StoreResult};
use ::redis::{
    aio::{ConnectionManager, ConnectionManagerConfig},
    streams::{StreamAutoClaimReply, StreamReadReply},
    FromRedisValue, Pipeline,
};
use serde::{de::DeserializeOwned, Serialize};
use std::{marker::PhantomData, time::Duration};

/// A typed JSON stream at the exact key supplied to [Self::connect].
pub struct RedisStream<T> {
    conn: ConnectionManager,
    key: String,
    message: PhantomData<fn() -> T>,
}

/// Dropping a delivery without acknowledging it leaves it pending for recovery.
pub struct Delivery<T> {
    pub message: T,
    conn: ConnectionManager,
    key: String,
    group: String,
    id: String,
}

async fn persist<R: FromRedisValue>(
    mut conn: ConnectionManager,
    pipeline: &mut Pipeline,
) -> StoreResult<R> {
    // WAITAOF covers this connection's writes. Send both commands together
    // so a reconnect cannot move the barrier to another physical connection.
    let (reply, (local, replicas)): (R, (u32, u32)) = pipeline
        .cmd("WAITAOF")
        .arg(1)
        .arg(0)
        .arg(3000)
        .query_async(&mut conn)
        .await?;
    if !storage_policy::aof_durable(local, replicas, 0) {
        return Err("Redis stream AOF acknowledgement unavailable".into());
    }
    Ok(reply)
}

impl<T> RedisStream<T> {
    pub async fn connect(url: &str, key: &str) -> StoreResult<Self> {
        let client = ::redis::Client::open(url).map_err(|_| "invalid Redis stream URL")?;
        let config = ConnectionManagerConfig::new()
            .set_connection_timeout(Some(Duration::from_secs(3)))
            .set_response_timeout(Some(Duration::from_secs(6)));
        Ok(Self {
            conn: client.get_connection_manager_with_config(config).await?,
            key: key.to_owned(),
            message: PhantomData,
        })
    }

    /// Append a JSON message and return its Redis stream ID.
    pub async fn publish(&self, message: &T) -> StoreResult<String>
    where
        T: Serialize,
    {
        persist(
            self.conn.clone(),
            ::redis::pipe()
                .cmd("XADD")
                .arg(&self.key)
                .arg("*")
                .arg("message")
                .arg(serde_json::to_vec(message)?),
        )
        .await
    }

    /// Claim one idle entry before reading new messages. New groups start at 0.
    /// Set `min_idle` above normal processing time to limit duplicate work.
    pub async fn receive(
        &self,
        group: &str,
        consumer: &str,
        min_idle: Duration,
    ) -> StoreResult<Option<Delivery<T>>>
    where
        T: DeserializeOwned,
    {
        let idle_ms = i64::try_from(min_idle.as_nanos().div_ceil(1_000_000))?;
        let mut conn = self.conn.clone();
        let claim = |cursor: &str| {
            let mut cmd = ::redis::cmd("XAUTOCLAIM");
            cmd.arg(&self.key)
                .arg(group)
                .arg(consumer)
                .arg(idle_ms)
                .arg(cursor)
                .arg("COUNT")
                .arg(1);
            cmd
        };
        let mut page: StreamAutoClaimReply = match claim("0-0").query_async(&mut conn).await {
            Err(err) if err.code() == Some("NOGROUP") => {
                let created = ::redis::cmd("XGROUP")
                    .arg("CREATE")
                    .arg(&self.key)
                    .arg(group)
                    .arg("0")
                    .arg("MKSTREAM")
                    .query_async::<()>(&mut conn)
                    .await;
                if let Err(err) = created {
                    if err.code() != Some("BUSYGROUP") {
                        return Err(err.into());
                    }
                }
                claim("0-0").query_async(&mut conn).await?
            }
            result => result?,
        };
        // COUNT 1 can scan ten active entries and return only a continuation.
        // A short-lived consumer must still be able to reach the next page.
        loop {
            if !page.deleted_ids.is_empty() || page.invalid_entries {
                return Err("Redis stream lost pending entries before acknowledgement".into());
            }
            if !page.claimed.is_empty() || page.next_stream_id == "0-0" {
                break;
            }
            page = claim(&page.next_stream_id).query_async(&mut conn).await?;
        }
        let entry = match page.claimed.pop() {
            Some(entry) => entry,
            None => {
                let reply: Option<StreamReadReply> = ::redis::cmd("XREADGROUP")
                    .arg("GROUP")
                    .arg(group)
                    .arg(consumer)
                    .arg("COUNT")
                    .arg(1)
                    .arg("STREAMS")
                    .arg(&self.key)
                    .arg(">")
                    .query_async(&mut conn)
                    .await?;
                let Some(entry) = reply.and_then(|r| r.keys.into_iter().flat_map(|k| k.ids).next())
                else {
                    return Ok(None);
                };
                entry
            }
        };
        let body: Vec<u8> = entry.get("message").ok_or("missing Redis stream message")?;
        Ok(Some(Delivery {
            message: serde_json::from_slice(&body)?,
            conn,
            key: self.key.clone(),
            group: group.to_owned(),
            id: entry.id,
        }))
    }
}

impl<T> Delivery<T> {
    /// Confirm this entry for its original group after processing succeeds.
    pub async fn acknowledge(self) -> StoreResult<()> {
        let removed = persist(
            self.conn,
            ::redis::pipe()
                .cmd("XACK")
                .arg(self.key)
                .arg(self.group)
                .arg(self.id),
        )
        .await?;
        if !storage_policy::removed_one(removed) {
            return Err("Redis stream delivery is no longer pending".into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mongodb::bson::oid::ObjectId;
    use serde::Deserialize;

    const ACTIVE: Duration = Duration::from_secs(3600);

    #[tokio::test]
    #[ignore = "requires TEST_REDIS_URL with Redis 7.2+ and AOF"]
    async fn redis_stream_recovers_commands_and_isolates_notification_groups() -> StoreResult<()> {
        #[derive(Debug, PartialEq, Serialize, Deserialize)]
        struct PlaceOrder(u64);
        #[derive(Debug, PartialEq, Serialize, Deserialize)]
        struct OrderChanged {
            revision: u64,
        }

        let url = std::env::var("TEST_REDIS_URL")?;
        let key = format!("test:commands:{}", ObjectId::new());
        let notices_key = format!("test:notifications:{}", ObjectId::new());
        let commands = RedisStream::connect(&url, &key).await?;
        let notices = RedisStream::connect(&url, &notices_key).await?;
        assert!(commands.receive("orders", "a", ACTIVE).await?.is_none());
        let id = commands.publish(&PlaceOrder(42)).await?;
        let failed = commands.receive("orders", "a", ACTIVE).await?.unwrap();
        assert_eq!(failed.id, id);
        assert_eq!(failed.message, PlaceOrder(42));
        drop(failed);
        drop(commands);

        let reopened = RedisStream::<PlaceOrder>::connect(&url, &key).await?;
        assert!(reopened.receive("orders", "b", ACTIVE).await?.is_none());
        reopened.publish(&PlaceOrder(43)).await?;
        let retry = reopened
            .receive("orders", "b", Duration::ZERO)
            .await?
            .unwrap();
        assert_eq!(retry.id, id);
        assert_eq!(retry.message, PlaceOrder(42));
        retry.acknowledge().await?;
        let next = reopened
            .receive("orders", "b", Duration::ZERO)
            .await?
            .unwrap();
        assert_eq!(next.message, PlaceOrder(43));
        next.acknowledge().await?;
        assert!(reopened
            .receive("orders", "b", Duration::ZERO)
            .await?
            .is_none());

        let notice = OrderChanged { revision: 7 };
        let id = notices.publish(&notice).await?;
        for group in ["search", "billing"] {
            let delivery = notices.receive(group, "a", ACTIVE).await?.unwrap();
            assert_eq!(delivery.id, id);
            assert_eq!(delivery.message, notice);
            delivery.acknowledge().await?;
            assert!(notices.receive(group, "a", Duration::ZERO).await?.is_none());
        }
        ::redis::cmd("DEL")
            .arg(key)
            .arg(notices_key)
            .query_async::<()>(&mut reopened.conn.clone())
            .await?;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires TEST_REDIS_URL with Redis 7.2+ and AOF"]
    async fn redis_stream_advances_past_a_full_page_of_active_deliveries() -> StoreResult<()> {
        let url = std::env::var("TEST_REDIS_URL")?;
        let key = format!("test:pending:{}", ObjectId::new());
        let stream = RedisStream::<u32>::connect(&url, &key).await?;
        for n in 1..=11 {
            let id = stream.publish(&n).await?;
            let delivery = stream.receive("workers", "a", ACTIVE).await?.unwrap();
            assert_eq!(delivery.message, n);
            if n == 11 {
                // Age only the last pending entry, without waiting for a clock tick.
                let ids: Vec<String> = ::redis::cmd("XCLAIM")
                    .arg(&key)
                    .arg("workers")
                    .arg("a")
                    .arg(0)
                    .arg(&id)
                    .arg("IDLE")
                    .arg(7_200_000)
                    .arg("JUSTID")
                    .query_async(&mut stream.conn.clone())
                    .await?;
                assert_eq!(ids, [id]);
            }
        }
        drop(stream);
        let reader = RedisStream::<u32>::connect(&url, &key).await?;
        let recovered = reader.receive("workers", "b", ACTIVE).await?.unwrap();
        assert_eq!(recovered.message, 11);
        recovered.acknowledge().await?;
        ::redis::cmd("DEL")
            .arg(key)
            .query_async::<()>(&mut reader.conn.clone())
            .await?;
        Ok(())
    }
}
