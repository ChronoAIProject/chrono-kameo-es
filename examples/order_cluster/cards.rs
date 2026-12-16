//! A saved season belongs to one account. An immutable result card is shared by its readers.
use super::{
    board_policy::{audience_id, audience_result, bookmark_key, card_key, Contribution},
    leaderboard,
    realtime::CommandConnection,
    valid_name,
};
use chrono_kameo_es::StoreResult;
use mongodb::Database;

const BOOKMARK_SECONDS: u32 = 86_400;
const CARD_IDLE_SECONDS: u32 = 60;
const MAX_CACHED_BYTES: usize = 4096;

// verus-boundary c79b9b416aa2e0c086a9eb9f92184479c1f5f72b7255e12f81276f5edd93fefa Send a Redis SET with the bounded account key and bookmark expiry.
pub(super) async fn save(
    redis: &mut CommandConnection,
    database: &str,
    user: &str,
    season: &str,
) -> StoreResult<()> {
    if !audience_id(season.as_bytes()) {
        return Err("bookmark season must fit in 128 identifier bytes".into());
    }
    redis
        .query(
            redis::cmd("SET")
                .arg(bookmark_key(database, user)?)
                .arg(season)
                .arg("EX")
                .arg(BOOKMARK_SECONDS),
        )
        .await
}

// verus-boundary ff2bbc98773e3e90535cd48be7aaba7e399e41754abd175e40897dcf78974cb0 Fetch the account bookmark without renewal and check the stored season via audience_id.
pub(super) async fn resume(
    redis: &mut CommandConnection,
    database: &str,
    user: &str,
) -> StoreResult<String> {
    let value: Option<String> = redis
        .query(redis::cmd("GET").arg(bookmark_key(database, user)?))
        .await?;
    let season = value.ok_or("bookmark missing")?;
    if !audience_id(season.as_bytes()) {
        return Err("invalid saved season".into());
    }
    Ok(season)
}

// verus-boundary f6381008639fe3692e953ac34c79e850a0771575cc67ec9ea66f4600175b204b Query Redis GETEX or MongoDB and serialize a bounded card for opportunistic cache fill.
pub(super) async fn read(
    redis: &mut CommandConnection,
    db: &Database,
    season: &str,
    result: &str,
) -> StoreResult<String> {
    if !valid_name(result) {
        return Err("invalid result".into());
    }
    // Longer public identifiers remain readable through the original projection.
    let mut cache_key =
        audience_result(season, result).then(|| card_key(db.name(), season, result));
    if let Some(key) = &cache_key {
        let cached = redis
            .query::<Option<String>>(
                redis::cmd("GETEX")
                    .arg(key)
                    .arg("EX")
                    .arg(CARD_IDLE_SECONDS),
            )
            .await;
        match cached {
            Ok(Some(body)) => {
                if let Ok(card) = serde_json::from_str::<Contribution>(&body) {
                    return Ok(format!(
                        "card={} source=redis",
                        serde_json::to_string(&card)?
                    ));
                }
            }
            Ok(None) => {}
            Err(error) => {
                eprintln!("card cache read unavailable: {error}");
                cache_key = None;
            }
        }
    }
    let Some(card) = leaderboard::card(db, season, result).await? else {
        return Ok("card=unpublished source=mongo".into());
    };
    let body = serde_json::to_string(&card)?;
    if let Some(key) = cache_key.filter(|_| body.len() <= MAX_CACHED_BYTES) {
        if let Err(error) = redis
            .query::<()>(
                redis::cmd("SET")
                    .arg(key)
                    .arg(&body)
                    .arg("EX")
                    .arg(CARD_IDLE_SECONDS),
            )
            .await
        {
            eprintln!("card cache fill unavailable: {error}");
        }
    }
    Ok(format!("card={body} source=mongo"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use mongodb::{bson::oid::ObjectId, Client};

    #[tokio::test]
    #[ignore = "requires TEST_REDIS_URL and TEST_MONGODB_URI"]
    async fn bookmark_and_card_expire_on_different_clocks() -> StoreResult<()> {
        let client = Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
        let db = client.database(&format!("test_cards_{}", ObjectId::new()));
        let redis = redis::Client::open(std::env::var("TEST_REDIS_URL")?)?;
        let mut conn = CommandConnection::connect(&redis).await?;
        let mut inspector = redis.get_multiplexed_async_connection().await?;
        save(&mut conn, db.name(), "sam", "spring").await?;
        let bookmark = bookmark_key(db.name(), "sam")?;
        let ttl = |key: &str| {
            let mut cmd = redis::cmd("PTTL");
            cmd.arg(key);
            cmd
        };
        let remaining: i64 = ttl(&bookmark).query_async(&mut inspector).await?;
        assert!((86_000_000..=86_400_000).contains(&remaining));
        redis::cmd("PEXPIRE")
            .arg(&bookmark)
            .arg(10_000)
            .query_async::<bool>(&mut inspector)
            .await?;
        assert_eq!(resume(&mut conn, db.name(), "sam").await?, "spring");
        let remaining: i64 = ttl(&bookmark).query_async(&mut inspector).await?;
        assert!((1..=10_000).contains(&remaining));

        leaderboard::score(&db, "spring", "final", "alice", 7).await?;
        let cold = r#"card={"player":"alice","points":7} source=mongo"#;
        let hot = r#"card={"player":"alice","points":7} source=redis"#;
        assert_eq!(read(&mut conn, &db, "spring", "final").await?, cold);
        let card = card_key(db.name(), "spring", "final");
        // Shorten just this key's remaining lease. A hit must restore the full window.
        assert!(
            redis::cmd("PEXPIRE")
                .arg(&card)
                .arg(10_000)
                .query_async::<bool>(&mut inspector)
                .await?
        );
        assert_eq!(read(&mut conn, &db, "spring", "final").await?, hot);
        let remaining: i64 = ttl(&card).query_async(&mut inspector).await?;
        assert!((50_000..=60_000).contains(&remaining));

        for key in [&card, &bookmark] {
            assert!(
                redis::cmd("PEXPIRE")
                    .arg(key)
                    .arg(10)
                    .query_async::<bool>(&mut inspector)
                    .await?
            );
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        assert_eq!(ttl(&card).query_async::<i64>(&mut inspector).await?, -2);
        assert_eq!(
            resume(&mut conn, db.name(), "sam")
                .await
                .unwrap_err()
                .to_string(),
            "bookmark missing"
        );
        assert_eq!(read(&mut conn, &db, "spring", "final").await?, cold);
        assert_eq!(
            read(&mut conn, &db, "autumn", "final").await?,
            "card=unpublished source=mongo"
        );
        db.drop().await?;
        Ok(())
    }
}
