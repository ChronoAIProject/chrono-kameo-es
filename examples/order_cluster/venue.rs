//! Latest short-lived staff update for one venue. Spectators can read it after reconnecting.
use super::{board_policy::audience_id, live_policy::phase_lease, realtime::CommandConnection};
use chrono_kameo_es::StoreResult;

fn key(database: &str, season: &str) -> StoreResult<String> {
    if !audience_id(season.as_bytes()) {
        return Err("invalid venue season (1..=128 identifier bytes)".into());
    }
    Ok(format!("chrono-kameo-es:venue:v1:{database}:{season}"))
}

pub(super) async fn publish(
    redis: &mut CommandConnection,
    database: &str,
    season: &str,
    phase: &str,
) -> StoreResult<()> {
    let seconds = phase_lease(phase).ok_or("use warmup, running or paused")?;
    redis
        .query(
            redis::cmd("SET")
                .arg(key(database, season)?)
                .arg(phase)
                .arg("EX")
                .arg(seconds),
        )
        .await
}

pub(super) async fn current(
    redis: &mut CommandConnection,
    database: &str,
    season: &str,
) -> StoreResult<String> {
    let phase: Option<String> = redis
        .query(redis::cmd("GET").arg(key(database, season)?))
        .await?;
    match phase {
        None => Ok("unknown".into()),
        Some(phase) if phase_lease(&phase).is_some() => Ok(phase),
        Some(_) => Err("invalid venue state in Redis".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mongodb::bson::oid::ObjectId;
    use std::time::Duration;

    #[tokio::test]
    #[ignore = "requires TEST_REDIS_URL"]
    async fn rejoining_reads_the_latest_phase_until_staff_updates_expire() -> StoreResult<()> {
        let client = redis::Client::open(std::env::var("TEST_REDIS_URL")?)?;
        let db = ObjectId::new().to_hex();
        let mut staff = CommandConnection::connect(&client).await?;
        let mut camera = CommandConnection::connect(&client).await?;
        let mut inspector = client.get_multiplexed_async_connection().await?;
        let venue = key(&db, "spring")?;
        assert_eq!(current(&mut camera, &db, "spring").await?, "unknown");
        publish(&mut staff, &db, "spring", "warmup").await?;
        let ttl: i64 = redis::cmd("PTTL")
            .arg(&venue)
            .query_async(&mut inspector)
            .await?;
        assert!((110_000..=120_000).contains(&ttl));
        assert_eq!(current(&mut camera, &db, "spring").await?, "warmup");
        drop(camera);

        publish(&mut staff, &db, "spring", "paused").await?;
        let mut returning = CommandConnection::connect(&client).await?;
        assert_eq!(current(&mut returning, &db, "spring").await?, "paused");
        assert_eq!(current(&mut returning, &db, "summer").await?, "unknown");
        assert_eq!(
            current(&mut returning, &format!("{db}2"), "spring").await?,
            "unknown"
        );

        // The deadline belongs to the staff write. Neither observing the phase
        // nor rejecting an invalid publication is allowed to move it.
        let deadline = || {
            let mut command = redis::cmd("PEXPIRETIME");
            command.arg(&venue);
            command
        };
        let prior: i64 = deadline().query_async(&mut inspector).await?;
        assert!(publish(&mut staff, &db, "spring", "unknown").await.is_err());
        assert_eq!(current(&mut returning, &db, "spring").await?, "paused");
        assert_eq!(deadline().query_async::<i64>(&mut inspector).await?, prior);

        // Reduce just this fixture's deadline and observe expiry through the
        // normal read path. A later publication re-establishes a full lease.
        assert!(
            redis::cmd("PEXPIRE")
                .arg(&venue)
                .arg(10)
                .query_async::<bool>(&mut inspector)
                .await?
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert_eq!(current(&mut returning, &db, "spring").await?, "unknown");
        publish(&mut staff, &db, "spring", "running").await?;
        assert_eq!(current(&mut returning, &db, "spring").await?, "running");
        let ttl: i64 = redis::cmd("PTTL")
            .arg(&venue)
            .query_async(&mut inspector)
            .await?;
        assert!((110_000..=120_000).contains(&ttl));
        redis::cmd("DEL")
            .arg(venue)
            .query_async::<()>(&mut inspector)
            .await?;
        Ok(())
    }
}
