//! At-least-once delivery for commands and projection notifications. Give each
//! message type a separate stream key. Consumers must tolerate duplicates,
//! including a lost reply after Redis has already applied a write.
//!
//! Requires Redis 7.2+ with AOF enabled. Publishing and acknowledging wait for
//! local fsync only. Keep the stream and group state out of eviction and retain
//! entries until every required group has processed them. XACK does not trim.
//!
//! [RedisStream::consume] leaves failures in the group's pending list. After
//! three deliveries (including interrupted attempts), automatic claims stop.
//! Operators can inspect XPENDING and XRANGE by [StreamFailure] coordinates.
//! Stop that group before manual recovery. For valid input, [RedisStream::receive]
//! can still claim it. For damaged input, keep the original, publish a corrected
//! message with the same business key, and record both IDs. Only XACK the
//! original after verifying the durable business result. The stream owner must
//! retain unresolved entries indefinitely and coordinate trimming across groups.

pub use crate::recovery_policy::storage_policy::FailureKind;
use crate::recovery_policy::storage_policy::{self, ClaimStep, GroupError};
use crate::StoreResult;
use ::redis::{
    aio::{ConnectionLike, ConnectionManager, ConnectionManagerConfig, MultiplexedConnection},
    streams::{
        StreamAutoClaimReply, StreamClaimReply, StreamId, StreamPendingCountReply, StreamReadReply,
    },
    FromRedisValue, Pipeline,
};
use serde::{de::DeserializeOwned, Serialize};
use std::{
    collections::HashSet, fmt, future::Future, marker::PhantomData, num::NonZeroUsize,
    time::Duration,
};
use tokio::{task::JoinSet, time::Instant};

/// One instance of a consumer group. Use distinct names for live instances.
#[derive(Clone, Copy)]
pub struct Consumer<'a> {
    pub group: &'a str,
    pub consumer: &'a str,
    /// Choose a lease longer than normal processing. Duplicates are still possible.
    pub min_idle: Duration,
    /// Per call, including acknowledgements still in progress.
    pub max_in_flight: NonZeroUsize,
}

/// Return this error when a required earlier version has not arrived yet.
#[derive(Debug)]
pub struct MissingPredecessor;

impl fmt::Display for MissingPredecessor {
    // verus-boundary f43ee7fedb55c1610238b4e9b01fbe912976f864da5cac855a091ec5e1c72f68 Format a fixed diagnostic without exposing the business key.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("missing predecessor")
    }
}

impl std::error::Error for MissingPredecessor {}

/// Safe coordinates for investigation. Neither JSON nor handler errors are logged.
#[derive(Debug)]
pub struct StreamFailure {
    pub stream: String,
    pub group: String,
    pub id: String,
    pub reason: FailureKind,
}

impl fmt::Display for StreamFailure {
    // verus-boundary 58bb7bd96ec7b923cf5e0e1111cadad147eb2957259f668836c2d665fba3695c Format the stream coordinates and failure stage without the message or underlying error.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

impl std::error::Error for StreamFailure {}

/// A typed JSON stream at the exact key supplied to [Self::connect].
pub struct RedisStream<T> {
    client: ::redis::Client,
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

// verus-boundary 5677104f33e572173673fe9d5d2178317e019266bfceaa2362dd43a5cf3f82e5 Sends the write and WAITAOF on one connection and passes their reply to aof_durable.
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
    // verus-boundary 8b5751423c885208c6152ae3e1cda616c5015b28394935cc319cf32301871a43 Creates the Redis connection manager and binds the caller's stream key.
    pub async fn connect(url: &str, key: &str) -> StoreResult<Self> {
        let client = ::redis::Client::open(url).map_err(|_| "invalid Redis stream URL")?;
        let config = ConnectionManagerConfig::new()
            .set_connection_timeout(Some(Duration::from_secs(3)))
            .set_response_timeout(Some(Duration::from_secs(6)));
        Ok(Self {
            conn: client.get_connection_manager_with_config(config).await?,
            client,
            key: key.to_owned(),
            message: PhantomData,
        })
    }

    /// Append a JSON message and return its Redis stream ID.
    // verus-boundary c063fbd477de6511390d011483343457762e91e0dd3b7163d800b5af0540ab88 Serializes the application message and returns the durable XADD reply.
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

    // verus-boundary 33c0e1fef0947731dff26d0a48b364af8be69205a3c242bb0f7ca8909cb6b700 Create the group if absent and handle concurrent creation via group_error.
    async fn create_group(&self, group: &str) -> StoreResult<()> {
        let created = ::redis::cmd("XGROUP")
            .arg("CREATE")
            .arg(&self.key)
            .arg(group)
            .arg("0")
            .arg("MKSTREAM")
            .query_async::<()>(&mut self.conn.clone())
            .await;
        if let Err(err) = created {
            if !matches!(
                storage_policy::group_error(err.code()),
                GroupError::AlreadyExists
            ) {
                return Err(err.into());
            }
        }
        Ok(())
    }

    // verus-boundary fa862c8de66de5f5c4e717f39c4f68d3e50b01a8cce744df9764e65b488c591f Read one Redis entry on the caller's connection, blocking only for a dedicated reader.
    async fn read_new(
        &self,
        conn: &mut impl ConnectionLike,
        group: &str,
        consumer: &str,
        block: bool,
    ) -> StoreResult<Option<StreamId>> {
        let mut cmd = ::redis::cmd("XREADGROUP");
        cmd.arg("GROUP")
            .arg(group)
            .arg(consumer)
            .arg("COUNT")
            .arg(1);
        if block {
            cmd.arg("BLOCK").arg(1000);
        }
        let reply: Option<StreamReadReply> = cmd
            .arg("STREAMS")
            .arg(&self.key)
            .arg(">")
            .query_async(conn)
            .await?;
        Ok(reply.and_then(|r| r.keys.into_iter().flat_map(|k| k.ids).next()))
    }

    // verus-boundary 7d34945c3b940c290506172025eadb0cb597da93b5463430299fa75ea67d84ba Decode the Redis message field and discard serde diagnostics that may include private input.
    fn decode(&self, group: &str, entry: StreamId) -> Result<Delivery<T>, StreamFailure>
    where
        T: DeserializeOwned,
    {
        let failure = |reason| StreamFailure {
            stream: self.key.clone(),
            group: group.to_owned(),
            id: entry.id.clone(),
            reason,
        };
        let body: Vec<u8> = entry
            .get("message")
            .ok_or_else(|| failure(FailureKind::MissingMessage))?;
        Ok(Delivery {
            message: serde_json::from_slice(&body)
                .map_err(|_| failure(FailureKind::InvalidMessage))?,
            conn: self.conn.clone(),
            key: self.key.clone(),
            group: group.to_owned(),
            id: entry.id,
        })
    }

    /// Claim one idle entry before reading new messages. New groups start at 0.
    /// Set `min_idle` above normal processing time to limit duplicate work.
    /// This explicit single attempt also permits recovery beyond the automatic
    /// retry limit. Decode errors downcast to [StreamFailure].
    // verus-boundary 54350b4fbb85c131839fbbafc1e92b053d2955361cca703d46f53aef2f4c0f84 Issues Redis group operations under claim_idle_ms, group_error and claim_step and decodes JSON.
    pub async fn receive(
        &self,
        group: &str,
        consumer: &str,
        min_idle: Duration,
    ) -> StoreResult<Option<Delivery<T>>>
    where
        T: DeserializeOwned,
    {
        let idle_ms = i64::try_from(storage_policy::claim_idle_ms(min_idle.as_nanos()))?;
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
            Err(err) if matches!(storage_policy::group_error(err.code()), GroupError::Missing) => {
                self.create_group(group).await?;
                claim("0-0").query_async(&mut conn).await?
            }
            result => result?,
        };
        // COUNT 1 can scan ten active entries and return only a continuation.
        // A short-lived consumer must still be able to reach the next page.
        let entry = loop {
            match storage_policy::claim_step(
                page.deleted_ids.len(),
                page.invalid_entries,
                page.claimed.pop(),
                &page.next_stream_id,
            ) {
                ClaimStep::Lost => {
                    return Err("Redis stream lost pending entries before acknowledgement".into());
                }
                ClaimStep::Deliver(entry) => break entry,
                ClaimStep::Continue(cursor) => page = claim(cursor).query_async(&mut conn).await?,
                ClaimStep::ReadNew => {
                    let Some(entry) = self.read_new(&mut conn, group, consumer, false).await?
                    else {
                        return Ok(None);
                    };
                    break entry;
                }
            }
        };
        Ok(Some(self.decode(group, entry)?))
    }

    // verus-boundary a31a423698cce36a7a1742b66e882f66bd64512e9a67ae57432b132f600e25c2 Page Redis pending metadata without redelivering exhausted entries, then have XCLAIM recheck the idle lease.
    async fn reclaim(
        &self,
        reader: &mut MultiplexedConnection,
        worker: Consumer<'_>,
        idle_ms: i64,
        cursor: &mut String,
        active: &HashSet<String>,
    ) -> StoreResult<Option<StreamId>> {
        const PAGE: usize = 32;
        loop {
            let page: StreamPendingCountReply = ::redis::cmd("XPENDING")
                .arg(&self.key)
                .arg(worker.group)
                .arg("IDLE")
                .arg(idle_ms)
                .arg(cursor.as_str())
                .arg("+")
                .arg(PAGE)
                .query_async(reader)
                .await?;
            let count = page.ids.len();
            for row in page.ids {
                *cursor = format!("({}", row.id);
                if !storage_policy::retry_pending(row.times_delivered, active.contains(&row.id)) {
                    continue;
                }
                let mut claimed: StreamClaimReply = ::redis::cmd("EVAL")
                    .arg(storage_policy::reclaim_script())
                    .arg(1)
                    .arg(&self.key)
                    .arg(worker.group)
                    .arg(worker.consumer)
                    .arg(idle_ms)
                    .arg(row.id)
                    .arg(row.times_delivered)
                    .query_async(reader)
                    .await?;
                if let Some(entry) = claimed.ids.pop() {
                    return Ok(Some(entry));
                }
            }
            if count < PAGE {
                *cursor = "-".to_owned();
                return Ok(None);
            }
        }
    }

    /// Process one group until the host signals stop. Each call opens one dedicated
    /// blocking connection. Stop drops that reader, then waits for admitted work.
    /// Aborting the whole future instead cancels the tasks and permits redelivery.
    ///
    /// Return Ok only for a durable success or recorded terminal rejection. An
    /// error leaves the original pending. Handlers enforce per-key prerequisites
    /// and idempotence, including when another instance takes over a slow task.
    /// The report callback gets no private handler diagnostics. Reader failures
    /// propagate after draining so the host can restart with the same group.
    // verus-boundary 05d1f66e1384a757fc3f3544a3f7b0f6c50f098e3cb2ad344b985bebc0e77122 Drive a dedicated Redis reader and Tokio tasks under can_receive, retry_pending and acknowledge_processed.
    pub async fn consume<F>(
        &self,
        worker: Consumer<'_>,
        stop: impl Future<Output = ()>,
        mut handle: impl FnMut(T) -> F,
        mut report: impl FnMut(StreamFailure),
    ) -> StoreResult<()>
    where
        T: DeserializeOwned,
        F: Future<Output = StoreResult<()>> + Send + 'static,
    {
        let idle_ms = i64::try_from(storage_policy::claim_idle_ms(worker.min_idle.as_nanos()))?;
        let mut tasks: JoinSet<(String, Option<FailureKind>)> = JoinSet::new();
        let mut active = HashSet::<String>::new();
        let mut finish = |(id, reason): (String, Option<FailureKind>)| {
            if let Some(reason) = reason {
                report(StreamFailure {
                    stream: self.key.clone(),
                    group: worker.group.to_owned(),
                    id: id.clone(),
                    reason,
                });
            }
            id
        };
        tokio::pin!(stop);
        let connect = async {
            let config = ::redis::AsyncConnectionConfig::new()
                .set_connection_timeout(Some(Duration::from_secs(3)))
                .set_response_timeout(Some(Duration::from_secs(6)));
            self.create_group(worker.group).await?;
            let reader = self
                .client
                .get_multiplexed_async_connection_with_config(&config)
                .await?;
            StoreResult::Ok(reader)
        };
        let mut reader = tokio::select! {
            biased;
            _ = &mut stop => return Ok(()),
            result = connect => result?,
        };
        let mut cursor = "-".to_owned();
        let mut scan_at = Instant::now();
        let mut result = loop {
            let next = async {
                while let Some(done) = tasks.try_join_next() {
                    active.remove(&finish(done?));
                }
                if !storage_policy::can_receive(tasks.len(), worker.max_in_flight.get()) {
                    if let Some(done) = tasks.join_next().await {
                        active.remove(&finish(done?));
                    }
                }
                if Instant::now() >= scan_at {
                    if let Some(entry) = self
                        .reclaim(&mut reader, worker, idle_ms, &mut cursor, &active)
                        .await?
                    {
                        return Ok(Some(entry));
                    }
                    scan_at = Instant::now() + Duration::from_secs(1);
                }
                self.read_new(&mut reader, worker.group, worker.consumer, true)
                    .await
            };
            let entry = tokio::select! {
                biased;
                _ = &mut stop => break Ok(()),
                result = next => match result {
                    Ok(Some(entry)) => entry,
                    Ok(None) => continue,
                    Err(err) => break Err(err),
                },
            };
            let job = match self.decode(worker.group, entry) {
                Ok(job) => job,
                Err(error) => {
                    finish((error.id, Some(error.reason)));
                    continue;
                }
            };
            active.insert(job.id.clone());
            let work = handle(job.message);
            tasks.spawn(async move {
                let receipt = Delivery {
                    message: (),
                    conn: job.conn,
                    key: job.key,
                    group: job.group,
                    id: job.id,
                };
                let id = receipt.id.clone();
                let result = work.await.map_err(|err| err.is::<MissingPredecessor>());
                let reason = match storage_policy::acknowledge_processed(result) {
                    Some(reason) => Some(reason),
                    None => receipt
                        .acknowledge()
                        .await
                        .err()
                        .map(|_| FailureKind::Acknowledge),
                };
                (id, reason)
            });
        };
        drop(reader);
        while let Some(done) = tasks.join_next().await {
            match done {
                Ok(outcome) => {
                    finish(outcome);
                }
                Err(err) if result.is_ok() => result = Err(err.into()),
                Err(_) => {}
            }
        }
        result
    }
}

impl<T> Delivery<T> {
    /// Confirm this entry for its original group after processing succeeds.
    // verus-boundary 6008cfaaec15c2c1c2be29734a163e2f2e5ada4f92646a40a7649eb11375de0d Sends XACK for this stream, group and ID and checks the durable reply with removed_one.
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
    use std::sync::Arc;
    use tokio::{
        sync::{mpsc, oneshot, Notify, Semaphore},
        time::timeout,
    };

    const ACTIVE: Duration = Duration::from_secs(3600);
    const DEADLINE: Duration = Duration::from_secs(20);

    fn worker(name: &str, limit: usize) -> Consumer<'_> {
        Consumer {
            group: "shipping",
            consumer: name,
            min_idle: Duration::ZERO,
            max_in_flight: NonZeroUsize::new(limit).unwrap(),
        }
    }

    async fn pending<T>(
        stream: &RedisStream<T>,
    ) -> StoreResult<Vec<::redis::streams::StreamPendingId>> {
        let page: StreamPendingCountReply = ::redis::cmd("XPENDING")
            .arg(&stream.key)
            .arg("shipping")
            .arg("-")
            .arg("+")
            .arg(100)
            .query_async(&mut stream.conn.clone())
            .await?;
        Ok(page.ids)
    }

    // SADD models a business result keyed by order. A replay must return zero.
    async fn ship(mut conn: ConnectionManager, key: String, order: u32) -> StoreResult<u32> {
        Ok(::redis::cmd("SADD")
            .arg(key)
            .arg(order)
            .query_async(&mut conn)
            .await?)
    }

    #[tokio::test]
    #[ignore = "requires TEST_REDIS_URL with Redis 7.2+ and AOF"]
    async fn redis_stream_retains_disconnected_work_and_its_successor() -> StoreResult<()> {
        let url = std::env::var("TEST_REDIS_URL")?;
        let key = format!("test:gap:{}", ObjectId::new());
        let stream = RedisStream::<(u32, u32)>::connect(&url, &key).await?;
        let state = format!("{key}:versions");
        let first = stream.publish(&(1, 1)).await?;
        let next = stream.publish(&(1, 2)).await?;
        stream.publish(&(2, 1)).await?;

        for offline in [true, false] {
            let mut storage = stream.client.get_multiplexed_async_connection().await?;
            if offline {
                // Close only this test's business connection. Redis group I/O stays live.
                ::redis::cmd("QUIT").query_async::<()>(&mut storage).await?;
            }
            let mut reports = Vec::new();
            let done = Arc::new(Notify::new());
            let run = stream.consume(
                worker(if offline { "before" } else { "after" }, 1),
                done.notified(),
                |(order, version)| {
                    let mut conn = stream.conn.clone();
                    let mut storage = storage.clone();
                    let state = state.clone();
                    let done = done.clone();
                    async move {
                        let previous: Option<u32> = ::redis::cmd("HGET")
                            .arg(&state)
                            .arg(order)
                            .query_async(&mut conn)
                            .await?;
                        if previous.unwrap_or(0) + 1 != version {
                            return Err(MissingPredecessor.into());
                        }
                        let mut write = ::redis::cmd("HSET");
                        write.arg(&state).arg(order).arg(version);
                        if order == 1 {
                            write.query_async::<()>(&mut storage).await?;
                        } else {
                            write.query_async::<()>(&mut conn).await?;
                        }
                        if (order, version) == if offline { (2, 1) } else { (1, 2) } {
                            done.notify_one();
                        }
                        Ok(())
                    }
                },
                |failure| reports.push(failure),
            );
            timeout(DEADLINE, run).await??;
            let versions: (Option<u32>, u32) = ::redis::cmd("HMGET")
                .arg(&state)
                .arg(1)
                .arg(2)
                .query_async(&mut stream.conn.clone())
                .await?;
            if offline {
                assert_eq!(versions, (None, 1));
                assert_eq!(reports.len(), 2);
                assert_eq!(reports[0].id, first);
                assert_eq!(reports[0].reason, FailureKind::Handler);
                assert_eq!(reports[1].id, next);
                assert_eq!(reports[1].reason, FailureKind::MissingPredecessor);
                let rows = pending(&stream).await?;
                assert_eq!(rows.len(), 2);
                assert_eq!(rows[0].id, first);
                assert_eq!(rows[1].id, next);
            } else {
                assert!(reports.is_empty());
                assert_eq!(versions, (Some(2), 1));
                assert!(pending(&stream).await?.is_empty());
            }
        }
        ::redis::cmd("DEL")
            .arg(key)
            .arg(state)
            .query_async::<()>(&mut stream.conn.clone())
            .await?;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires TEST_REDIS_URL with Redis 7.2+ and AOF"]
    async fn redis_stream_preserves_bad_inputs_and_replays_a_repair_once() -> StoreResult<()> {
        let url = std::env::var("TEST_REDIS_URL")?;
        let key = format!("test:repair:{}", ObjectId::new());
        let shipped = format!("{key}:shipped");
        let stream = RedisStream::<u32>::connect(&url, &key).await?;
        let mut conn = stream.conn.clone();
        let (bad, missing): (String, String) = ::redis::pipe()
            .cmd("XADD")
            .arg(&key)
            .arg("*")
            .arg("message")
            .arg("private-1{")
            .cmd("XADD")
            .arg(&key)
            .arg("*")
            .arg("other")
            .arg("private-2")
            .query_async(&mut conn)
            .await?;
        // Each restart must reach the next healthy order, including when both
        // damaged records have exhausted their automatic delivery budget.
        for order in 3..=6 {
            stream.publish(&order).await?;
            let mut reports = Vec::new();
            let done = Arc::new(Notify::new());
            let run = stream.consume(
                worker("online", 1),
                done.notified(),
                |value| {
                    let commit = ship(stream.conn.clone(), shipped.clone(), value);
                    let done = done.clone();
                    async move {
                        assert_eq!(value, order);
                        assert_eq!(commit.await?, 1);
                        done.notify_one();
                        Ok(())
                    }
                },
                |error| reports.push(error),
            );
            timeout(DEADLINE, run).await??;
            if order == 6 {
                assert!(reports.is_empty());
                break;
            }
            assert_eq!(reports.len(), 2);
            for error in &reports {
                assert_eq!(error.stream, key);
                assert_eq!(error.group, "shipping");
                assert!(!format!("{error:?} {error}").contains("private"));
            }
            assert_eq!(reports[0].id, bad);
            assert_eq!(reports[0].reason, FailureKind::InvalidMessage);
            assert_eq!(reports[1].id, missing);
            assert_eq!(reports[1].reason, FailureKind::MissingMessage);
        }
        let rows = pending(&stream).await?;
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|row| row.times_delivered == 3));
        drop(stream);
        let repair = RedisStream::<u32>::connect(&url, &key).await?;
        let corrected = repair.publish(&1).await?;
        drop(repair);
        // Recovery lost the publication reply. Repeat the same business key.
        let recovery = RedisStream::<u32>::connect(&url, &key).await?;
        let repeated = recovery.publish(&1).await?;
        for (id, inserted) in [(corrected, 1), (repeated, 0)] {
            let job = recovery
                .receive("shipping", "operator", ACTIVE)
                .await?
                .unwrap();
            assert_eq!(job.id, id);
            assert_eq!(
                ship(conn.clone(), shipped.clone(), job.message).await?,
                inserted
            );
            job.acknowledge().await?;
        }
        let originals: ::redis::streams::StreamRangeReply = ::redis::cmd("XRANGE")
            .arg(&key)
            .arg(&bad)
            .arg(&missing)
            .query_async(&mut conn)
            .await?;
        assert_eq!(
            originals.ids[0].get::<String>("message").unwrap(),
            "private-1{"
        );
        assert_eq!(
            originals.ids[1].get::<String>("other").unwrap(),
            "private-2"
        );
        let resolved: u64 = persist(
            conn.clone(),
            ::redis::pipe()
                .cmd("XACK")
                .arg(&key)
                .arg("shipping")
                .arg(&bad),
        )
        .await?;
        assert_eq!(resolved, 1);
        let remaining = pending(&recovery).await?;
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].id, missing);
        ::redis::cmd("DEL")
            .arg(key)
            .arg(shipped)
            .query_async::<()>(&mut conn)
            .await?;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires TEST_REDIS_URL with Redis 7.2+ and AOF"]
    async fn redis_stream_idle_instance_recovers_an_interrupted_commit() -> StoreResult<()> {
        let url = std::env::var("TEST_REDIS_URL")?;
        let key = format!("test:takeover:{}", ObjectId::new());
        let shipped = format!("{key}:shipped");
        let stream = RedisStream::<u32>::connect(&url, &key).await?;
        stream.publish(&1).await?;
        stream.publish(&2).await?;
        let committed = Arc::new(Notify::new());
        let first = stream.consume(
            worker("first", 1),
            std::future::pending(),
            |order| {
                let commit = ship(stream.conn.clone(), shipped.clone(), order);
                let committed = committed.clone();
                async move {
                    assert_eq!(order, 1);
                    assert_eq!(commit.await?, 1);
                    committed.notify_one();
                    std::future::pending().await
                }
            },
            |error| panic!("{error}"),
        );
        let mut first = Box::pin(first);
        let started = Instant::now();
        tokio::select! {
            result = &mut first => panic!("first consumer exited: {result:?}"),
            ready = timeout(DEADLINE, committed.notified()) => ready?,
        }
        let (sent, mut received) = mpsc::unbounded_channel();
        let (stop, stopping) = oneshot::channel();
        let lease = Duration::from_secs(2);
        let second = stream.consume(
            Consumer {
                min_idle: lease,
                ..worker("second", 2)
            },
            async { stopping.await.unwrap() },
            |order| {
                let commit = ship(stream.conn.clone(), shipped.clone(), order);
                let sent = sent.clone();
                async move {
                    sent.send((order, commit.await?)).unwrap();
                    Ok(())
                }
            },
            |error| panic!("{error}"),
        );
        let host = async {
            assert_eq!(received.recv().await, Some((2, 1)));
            drop(first);
            // The second worker has spare capacity to block on XREADGROUP.
            // Publish on the same stream handle, then leave the reader idle.
            let publish = Instant::now();
            stream.publish(&3).await?;
            eprintln!("publish during consumption={:?}", publish.elapsed());
            assert_eq!(received.recv().await, Some((3, 1)));
            // No further XADD wakes the reader. The lease must wake recovery.
            assert_eq!(received.recv().await, Some((1, 0)));
            assert!(started.elapsed() >= lease);
            stop.send(()).unwrap();
            StoreResult::Ok(Instant::now())
        };
        let ((), stop_at) = timeout(DEADLINE, async { tokio::try_join!(second, host) }).await??;
        eprintln!(
            "stream instances=2 readers=2 shared_writer=1 shutdown={:?}",
            stop_at.elapsed()
        );
        assert!(pending(&stream).await?.is_empty());
        ::redis::cmd("DEL")
            .arg(key)
            .arg(shipped)
            .query_async::<()>(&mut stream.conn.clone())
            .await?;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires TEST_REDIS_URL with Redis 7.2+ and AOF"]
    async fn redis_stream_stops_admission_and_drains_only_started_jobs() -> StoreResult<()> {
        let url = std::env::var("TEST_REDIS_URL")?;
        let key = format!("test:drain:{}", ObjectId::new());
        let stream = RedisStream::<u32>::connect(&url, &key).await?;
        let first = stream.publish(&1).await?;
        let second = stream.publish(&2).await?;
        stream.publish(&3).await?;
        let (entered, mut started) = mpsc::unbounded_channel();
        let (stop, stopping) = oneshot::channel();
        let (observed, stopped) = oneshot::channel();
        let gate = Arc::new(Semaphore::new(0));
        let mut reports = Vec::new();
        let consumer = stream.consume(
            worker("primary", 2),
            async {
                stopping.await.unwrap();
                observed.send(()).unwrap();
            },
            |order| {
                entered.send(order).unwrap();
                let gate = gate.clone();
                async move {
                    gate.acquire().await?.forget();
                    if order == 2 {
                        return Err("private order failed".into());
                    }
                    Ok(())
                }
            },
            |error| reports.push(error),
        );
        let host = async {
            assert_eq!(started.recv().await, Some(1));
            assert_eq!(started.recv().await, Some(2));
            let rows = pending(&stream).await?;
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0].id, first);
            assert_eq!(rows[1].id, second);
            stop.send(()).unwrap();
            stopped.await?;
            stream.publish(&4).await?;
            assert_eq!(pending(&stream).await?.len(), 2);
            let drain = Instant::now();
            gate.add_permits(2);
            StoreResult::Ok((drain, rows.len()))
        };
        let ((), (drain, in_flight)) =
            timeout(DEADLINE, async { tokio::try_join!(consumer, host) }).await??;
        eprintln!(
            "stream dedicated_reader=1 shared_writer=1 in_flight={in_flight} drain={:?}",
            drain.elapsed()
        );
        assert!(started.try_recv().is_err());
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].reason, FailureKind::Handler);
        assert_eq!(reports[0].id, second);
        assert!(!reports[0].to_string().contains("private"));
        let rows = pending(&stream).await?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, second);
        for order in [2, 3, 4] {
            let job = stream
                .receive("shipping", "fallback", Duration::ZERO)
                .await?
                .unwrap();
            assert_eq!(job.message, order);
            job.acknowledge().await?;
        }
        ::redis::cmd("DEL")
            .arg(key)
            .query_async::<()>(&mut stream.conn.clone())
            .await?;
        Ok(())
    }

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
