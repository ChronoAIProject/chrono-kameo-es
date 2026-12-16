//! Per-season audience leases. Redis supplies the clock for every application node.
use super::{board_policy::presence_key as key, valid_name};
use chrono_kameo_es::StoreResult;
use redis::aio::MultiplexedConnection;

use super::lease_policy::PRESENCE_SCRIPT;

// verus-boundary 720cd7aef206907c9199d6e6fe58b6608103631496c474aa5127cd9918098cf8 Supply Redis EVAL with the season key, verified script steps and optional heartbeat.
pub(super) async fn execute(
    conn: &mut MultiplexedConnection,
    season: &str,
    heartbeat: Option<(&str, u64)>,
) -> StoreResult<u64> {
    if !valid_name(season) {
        return Err("invalid season".into());
    }
    let mut command = redis::cmd("EVAL");
    command.arg(PRESENCE_SCRIPT).arg(1).arg(key(season));
    if let Some((session, ttl_ms)) = heartbeat {
        if !valid_name(session) {
            return Err("invalid session".into());
        }
        if !super::live_policy::valid_lease(ttl_ms) {
            return Err("heartbeat TTL must be between 1 and 60000 milliseconds".into());
        }
        command.arg(session).arg(ttl_ms);
    }
    Ok(command.query_async(conn).await?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use mongodb::bson::oid::ObjectId;
    use std::time::Duration;

    #[tokio::test]
    #[ignore = "requires TEST_REDIS_URL"]
    async fn sessions_renew_across_connections_and_expire_independently() -> StoreResult<()> {
        let client = redis::Client::open(std::env::var("TEST_REDIS_URL")?)?;
        let mut east = client.get_multiplexed_async_connection().await?;
        let mut west = client.get_multiplexed_async_connection().await?;
        let mut north = client.get_multiplexed_async_connection().await?;
        let season = ObjectId::new().to_hex();
        let other = format!("{season}-other");
        assert_eq!(execute(&mut north, &season, None).await?, 0);
        assert_eq!(
            execute(&mut east, &season, Some(("viewer", 20_000))).await?,
            1
        );
        assert_eq!(
            execute(&mut west, &season, Some(("viewer", 60_000))).await?,
            1
        );
        assert_eq!(
            execute(&mut east, &other, Some(("viewer", 60_000))).await?,
            1
        );
        assert_eq!(
            execute(&mut east, &season, Some(("guest", 30_000))).await?,
            2
        );
        let season_key = key(&season);
        let expires_at = |key: &str| {
            let mut command = redis::cmd("PEXPIRETIME");
            command.arg(key);
            command
        };
        let viewer_until: u64 = redis::cmd("ZSCORE")
            .arg(&season_key)
            .arg("viewer")
            .query_async(&mut north)
            .await?;
        assert_eq!(
            expires_at(&season_key)
                .query_async::<u64>(&mut north)
                .await?,
            viewer_until
        );

        // The last remaining guest keeps the season alive after the longer
        // viewer lease is shortened, even when the viewer's node disconnects.
        assert_eq!(execute(&mut west, &season, Some(("viewer", 1))).await?, 2);
        drop(west);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(execute(&mut north, &season, None).await?, 1);
        assert_eq!(execute(&mut north, &other, None).await?, 1);
        let guest_until: u64 = redis::cmd("ZSCORE")
            .arg(&season_key)
            .arg("guest")
            .query_async(&mut north)
            .await?;
        assert_eq!(
            expires_at(&season_key)
                .query_async::<u64>(&mut north)
                .await?,
            guest_until
        );

        assert_eq!(execute(&mut east, &season, Some(("guest", 1))).await?, 1);
        drop(east);
        tokio::time::sleep(Duration::from_millis(10)).await;
        // No presence command prunes the key before this raw existence check.
        assert!(
            !redis::cmd("EXISTS")
                .arg(&season_key)
                .query_async::<bool>(&mut north)
                .await?
        );
        assert_eq!(execute(&mut north, &season, None).await?, 0);

        for heartbeat in [
            Some(("bad/name", 1)),
            Some(("viewer", 0)),
            Some(("viewer", 60_001)),
        ] {
            assert!(execute(&mut north, &season, heartbeat).await.is_err());
        }
        assert!(execute(&mut north, "bad/season", None).await.is_err());
        redis::cmd("DEL")
            .arg(key(&other))
            .query_async::<()>(&mut north)
            .await?;
        Ok(())
    }
}
