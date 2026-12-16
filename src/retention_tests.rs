//! Redis operations from docs/stream-retention.md, on unique test streams.
use crate::{messaging::RedisStream, StoreResult};
use ::redis::{
    aio::MultiplexedConnection,
    cmd, pipe,
    streams::{StreamInfoGroupsReply, StreamPendingReply, StreamRangeReply},
    Client, InfoDict,
};
use mongodb::bson::oid::ObjectId;
use std::{
    env,
    time::{Duration, Instant},
};

const ACTIVE: Duration = Duration::from_secs(3600);

// For this fixture only, the complete deployment inventory is fast + slow.
// The test owns group administration throughout the final check and trim.
async fn inspect(conn: &mut MultiplexedConnection, key: &str) -> StoreResult<Option<String>> {
    let reply: StreamInfoGroupsReply = cmd("XINFO")
        .arg("GROUPS")
        .arg(key)
        .query_async(conn)
        .await?;
    if reply.groups.len() != 2 {
        return Ok(None);
    }
    let mut limit = (u64::MAX, u64::MAX);
    for name in ["fast", "slow"] {
        let Some(group) = reply.groups.iter().find(|g| g.name == name) else {
            return Ok(None);
        };
        let pending: StreamPendingReply =
            cmd("XPENDING").arg(key).arg(name).query_async(conn).await?;
        if pending.count() != group.pending {
            return Ok(None);
        }
        let oldest = match &pending {
            StreamPendingReply::Empty => None,
            StreamPendingReply::Data(data) => Some(&data.start_id),
            _ => return Ok(None),
        };
        for id in std::iter::once(&group.last_delivered_id).chain(oldest) {
            let (ms, seq) = id.split_once('-').ok_or("invalid stream ID")?;
            limit = limit.min((ms.parse()?, seq.parse()?));
        }
    }
    Ok(match limit {
        (0, 0) => None,
        (ms, seq) => Some(format!("{ms}-{seq}")),
    })
}

#[tokio::test]
#[ignore = "requires TEST_REDIS_URL with Redis 7.2+ and AOF"]
async fn redis_stream_retains_pending_and_unread_across_claim() -> StoreResult<()> {
    let url = env::var("TEST_REDIS_URL")?;
    let key = format!("test:retention:{}", ObjectId::new());
    let mut admin = Client::open(url.as_str())?
        .get_multiplexed_async_connection()
        .await?;
    let stream = RedisStream::<u32>::connect(&url, &key).await?;
    let mut ids = Vec::new();
    for n in 1..=5 {
        ids.push(stream.publish(&n).await?);
        let job = stream.receive("fast", "worker", ACTIVE).await?.unwrap();
        assert_eq!(job.message, n);
        job.acknowledge().await?;
    }
    assert_eq!(inspect(&mut admin, &key).await?, None); // missing slow
    cmd("XGROUP")
        .arg("CREATE")
        .arg(&key)
        .arg("slow")
        .arg("0")
        .query_async::<()>(&mut admin)
        .await?;
    assert_eq!(inspect(&mut admin, &key).await?, None); // unread from 0-0
    for n in 1..=3 {
        let job = stream.receive("slow", "first", ACTIVE).await?.unwrap();
        assert_eq!(job.message, n);
        if n != 2 {
            job.acknowledge().await?;
        }
    }
    let limit = inspect(&mut admin, &key).await?.unwrap();
    assert_eq!(limit, ids[1]); // last-delivered-id alone would lose 2

    // A group created between preflight and maintenance invalidates the plan.
    let newcomer = stream.receive("new", "reader", ACTIVE).await?.unwrap();
    assert_eq!(newcomer.message, 1);
    drop(newcomer);
    assert_eq!(inspect(&mut admin, &key).await?, None);
    // On 8.2+, also challenge ACKED with the stale limit on this disposable
    // stream. The new group still needs 1. Keep using MINID alone on 7.2.
    let info: InfoDict = cmd("INFO").arg("server").query_async(&mut admin).await?;
    let version: String = info.get("redis_version").unwrap();
    let mut parts = version.split('.');
    let major: u32 = parts.next().unwrap().parse()?;
    let minor: u32 = parts.next().unwrap().parse()?;
    if (major, minor) >= (8, 2) {
        let removed: usize = cmd("XTRIM")
            .arg(&key)
            .arg("MINID")
            .arg("=")
            .arg(&limit)
            .arg("ACKED")
            .query_async(&mut admin)
            .await?;
        assert_eq!(removed, 0);
    }
    let len: usize = cmd("XLEN").arg(&key).query_async(&mut admin).await?;
    assert_eq!(len, 5);
    for n in 1..=5 {
        let job = stream
            .receive("new", "retry", Duration::ZERO)
            .await?
            .unwrap();
        assert_eq!(job.message, n);
        job.acknowledge().await?;
    }
    // Retire only this temporary group after it has drained.
    let removed: usize = cmd("XGROUP")
        .arg("DESTROY")
        .arg(&key)
        .arg("new")
        .query_async(&mut admin)
        .await?;
    assert_eq!(removed, 1);
    let limit = inspect(&mut admin, &key).await?.unwrap();
    assert_eq!(limit, ids[1]);

    // On a separate connection, reclaim 2 and read 4 after the final check.
    // Both deliveries are abandoned. Message 5 is still unread at trim time.
    for (n, idle) in [(2, Duration::ZERO), (4, ACTIVE)] {
        let job = stream.receive("slow", "second", idle).await?.unwrap();
        assert_eq!(job.message, n);
    }
    let (deleted, (local, _), kept): (usize, (u32, u32), StreamRangeReply) = pipe()
        .cmd("XTRIM")
        .arg(&key)
        .arg("MINID")
        .arg("=")
        .arg(&limit)
        .cmd("WAITAOF")
        .arg(1)
        .arg(0)
        .arg(3000)
        .cmd("XRANGE")
        .arg(&key)
        .arg("-")
        .arg("+")
        .query_async(&mut admin)
        .await?;
    assert_eq!((deleted, local), (1, 1));
    assert!(kept.ids.iter().map(|entry| &entry.id).eq(&ids[1..]));
    for n in [2, 4, 5] {
        let job = stream
            .receive("slow", "retry", Duration::ZERO)
            .await?
            .unwrap();
        assert_eq!(job.message, n);
        job.acknowledge().await?;
    }
    for group in ["slow", "fast"] {
        assert!(stream
            .receive(group, "retry", Duration::ZERO)
            .await?
            .is_none());
    }
    assert_eq!(inspect(&mut admin, &key).await?, Some(ids[4].clone()));
    cmd("DEL").arg(&key).query_async::<()>(&mut admin).await?;
    Ok(())
}

struct Sample {
    stream: i64,
    used: u64,
    aof: i64,
    rewrites: u64,
}

async fn sample(
    conn: &mut MultiplexedConnection,
    key: &str,
    stage: &str,
    expected: usize,
) -> StoreResult<Sample> {
    let ((local, _), stream, pending, info): ((u32, u32), i64, StreamPendingReply, InfoDict) =
        pipe()
            .cmd("WAITAOF")
            .arg(1)
            .arg(0)
            .arg(3000)
            .cmd("MEMORY")
            .arg("USAGE")
            .arg(key)
            .arg("SAMPLES")
            .arg(0)
            .cmd("XPENDING")
            .arg(key)
            .arg("workers")
            .cmd("INFO")
            .query_async(conn)
            .await?;
    assert_eq!(local, 1);
    assert_eq!(pending.count(), expected);
    assert_eq!(info.get::<u32>("aof_rewrite_in_progress"), Some(0));
    assert_eq!(
        info.get::<String>("aof_last_write_status").as_deref(),
        Some("ok")
    );
    let used = info.get("used_memory").ok_or("missing used_memory")?;
    let aof = info
        .get("aof_current_size")
        .ok_or("missing aof_current_size")?;
    let rewrites = info.get("aof_rewrites").ok_or("missing aof_rewrites")?;
    println!(
        "{stage} stream_B={stream} used_memory_B={used} aof_current_B={aof} pending={expected}"
    );
    Ok(Sample {
        stream,
        used,
        aof,
        rewrites,
    })
}

async fn measure(conn: &mut MultiplexedConnection, payload_bytes: usize) -> StoreResult<()> {
    const N: usize = 256;
    const BATCH: usize = 16;
    let key = format!("test:capacity:{}", ObjectId::new());
    let message = serde_json::to_vec(&"x".repeat(payload_bytes))?;
    println!(
        "n={N} batch={BATCH} payload_B={payload_bytes} json_B={} key_B={}",
        message.len(),
        key.len()
    );
    cmd("XGROUP")
        .arg("CREATE")
        .arg(&key)
        .arg("workers")
        .arg("0")
        .arg("MKSTREAM")
        .query_async::<()>(conn)
        .await?;
    let base = sample(conn, &key, "empty", 0).await?;
    let mut batch = pipe();
    for _ in 0..BATCH {
        batch
            .cmd("XADD")
            .arg(&key)
            .arg("*")
            .arg("message")
            .arg(&message);
    }
    let mut ids = Vec::with_capacity(N);
    let start = Instant::now();
    for _ in 0..N / BATCH {
        ids.extend(batch.query_async::<Vec<String>>(conn).await?);
    }
    let unread = sample(conn, &key, "unread", 0).await?;
    let elapsed = start.elapsed();
    assert_eq!(ids.len(), N);
    cmd("XREADGROUP")
        .arg("GROUP")
        .arg("workers")
        .arg("a")
        .arg("COUNT")
        .arg(N)
        .arg("STREAMS")
        .arg(&key)
        .arg(">")
        .query_async::<()>(conn)
        .await?;
    let pending = sample(conn, &key, "pending", N).await?;
    let count: usize = cmd("XACK")
        .arg(&key)
        .arg("workers")
        .arg(&ids)
        .query_async(conn)
        .await?;
    assert_eq!(count, N);
    let acked = sample(conn, &key, "acked", 0).await?;
    assert_eq!(
        base.rewrites, acked.rewrites,
        "AOF rewrite invalidated measurement"
    );
    assert!(unread.stream > base.stream && unread.aof > base.aof);
    assert!(pending.stream > unread.stream && acked.stream < pending.stream);
    let n = N as f64;
    let memory = (unread.stream - base.stream) as f64 / n;
    let pel = (pending.stream - unread.stream) as f64 / n;
    let disk = (unread.aof - base.aof) as f64 / n;
    let used_delta = i128::from(unread.used) - i128::from(base.used);
    println!(
        "elapsed_us={} batch_msg_s={:.1} stream_B_msg={memory:.2} pel_B_msg={pel:.2} aof_B_msg={disk:.2} used_memory_B_msg={:.2}",
        elapsed.as_micros(), n / elapsed.as_secs_f64(), used_delta as f64 / n
    );
    // Example outage budget: 100 unread messages/s, 64 MiB RAM and 256 MiB AOF headroom.
    println!(
        "at_100_msg_s memory_B_s={:.1} aof_B_s={:.1} unread_window_s={:.0}",
        memory * 100.0,
        disk * 100.0,
        ((64.0 * 1048576.0 / memory).min(256.0 * 1048576.0 / disk) / 100.0).floor()
    );
    cmd("DEL").arg(&key).query_async::<()>(conn).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires an explicitly selected disposable Redis instance, see docs/stream-retention.md"]
async fn redis_stream_capacity_and_oom_recovery() -> StoreResult<()> {
    let url = match env::var("TEST_CAPACITY_REDIS_URL") {
        Err(env::VarError::NotPresent) => {
            eprintln!("SKIP capacity and OOM: TEST_CAPACITY_REDIS_URL unset");
            return Ok(());
        }
        other => other?,
    };
    let expected = env::var("TEST_CAPACITY_REDIS_RUN_ID")?;
    let port = url
        .strip_prefix("redis://127.0.0.1:")
        .ok_or("expected disposable loopback Redis")?;
    let port = port
        .strip_suffix("/0")
        .or_else(|| port.strip_suffix('/'))
        .unwrap_or(port);
    assert_ne!(port.parse::<u16>()?, 0);
    assert!(env::var("TEST_REDIS_URL").as_deref() != Ok(url.as_str()));
    let mut admin = Client::open(url.as_str())?
        .get_multiplexed_async_connection()
        .await?;
    let info: InfoDict = cmd("INFO").query_async(&mut admin).await?;
    assert_eq!(info.get::<String>("run_id"), Some(expected));
    assert_eq!(
        info.get::<String>("redis_mode").as_deref(),
        Some("standalone")
    );
    assert_eq!(info.get::<String>("role").as_deref(), Some("master"));
    assert_eq!(info.get::<u32>("connected_slaves"), Some(0));
    assert_eq!(info.get::<u32>("connected_clients"), Some(1));
    assert_eq!(info.get::<u32>("aof_enabled"), Some(1));
    assert_eq!(
        info.get::<String>("maxmemory_policy").as_deref(),
        Some("noeviction")
    );
    let original: u64 = info.get("maxmemory").ok_or("missing maxmemory")?;
    let keyspace: InfoDict = cmd("INFO").arg("keyspace").query_async(&mut admin).await?;
    assert!(keyspace.is_empty(), "all Redis databases must be empty");
    println!(
        "redis={} original_maxmemory_B={original}",
        info.get::<String>("redis_version").unwrap()
    );
    for bytes in [64, 4096] {
        measure(&mut admin, bytes).await?;
    }

    let key = format!("test:oom:{}", ObjectId::new());
    let stream = RedisStream::<u32>::connect(&url, &key).await?;
    let first = stream.publish(&1).await?;
    let job = stream.receive("workers", "a", ACTIVE).await?.unwrap();
    assert_eq!(job.message, 1);
    drop(job);
    let second = stream.publish(&2).await?;
    let info: InfoDict = cmd("INFO").query_async(&mut admin).await?;
    assert_eq!(info.get::<u32>("connected_clients"), Some(2));
    assert_eq!(info.get::<u64>("maxmemory"), Some(original));
    assert_eq!(
        info.get::<String>("maxmemory_policy").as_deref(),
        Some("noeviction")
    );
    let db: InfoDict = cmd("INFO").arg("keyspace").query_async(&mut admin).await?;
    assert_eq!(db.len(), 1);
    assert!(db.get::<String>("db0").unwrap().starts_with("keys=1,"));

    // No assertions or early returns between lowering the limit and restoring it.
    // admin is a single connection and cannot reconnect to a different instance.
    cmd("CONFIG")
        .arg("SET")
        .arg("maxmemory")
        .arg(1)
        .query_async::<()>(&mut admin)
        .await?;
    let result = stream.publish(&3).await;
    cmd("CONFIG")
        .arg("SET")
        .arg("maxmemory")
        .arg(original)
        .query_async::<()>(&mut admin)
        .await?;
    let restored: InfoDict = cmd("INFO").arg("memory").query_async(&mut admin).await?;
    assert_eq!(restored.get::<u64>("maxmemory"), Some(original));
    let err = result.unwrap_err().downcast::<::redis::RedisError>()?;
    let errors = err.into_server_errors().ok_or("missing XADD error")?;
    assert_eq!((errors[0].0, errors[0].1.code()), (0, "OOM"));
    let entries: StreamRangeReply = cmd("XRANGE")
        .arg(&key)
        .arg("-")
        .arg("+")
        .query_async(&mut admin)
        .await?;
    assert!(entries
        .ids
        .iter()
        .map(|entry| &entry.id)
        .eq([&first, &second]));
    let pending: StreamPendingReply = cmd("XPENDING")
        .arg(&key)
        .arg("workers")
        .query_async(&mut admin)
        .await?;
    assert_eq!(pending.count(), 1);
    for n in [1, 2] {
        let job = stream
            .receive("workers", "recovered", Duration::ZERO)
            .await?
            .unwrap();
        assert_eq!(job.message, n);
        job.acknowledge().await?;
    }
    assert!(stream
        .receive("workers", "recovered", Duration::ZERO)
        .await?
        .is_none());
    stream.publish(&3).await?;
    let job = stream
        .receive("workers", "recovered", ACTIVE)
        .await?
        .unwrap();
    assert_eq!(job.message, 3);
    job.acknowledge().await?;
    cmd("DEL").arg(&key).query_async::<()>(&mut admin).await?;
    Ok(())
}
