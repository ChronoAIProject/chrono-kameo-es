//! Account-owned cross-season watchlists. Pending results can be pinned before publication.
use super::{
    board_policy::{audience_result, watchlist_key as key},
    realtime::CommandConnection,
    watchlist_policy,
};
use chrono_kameo_es::StoreResult;

// verus-boundary 69754f5b09cdf1c2c0418fa655d4a9ca482a8f32a72ca1ffc5cb015c71a89d75 Execute the atomic Redis list script for a bounded account and result identifier.
pub(super) async fn edit(
    conn: &mut CommandConnection,
    database: &str,
    account: &str,
    season: &str,
    result: &str,
    pin: bool,
) -> StoreResult<String> {
    if !audience_result(season, result) {
        return Err("invalid watchlist season or result (1..=128 identifier bytes each)".into());
    }
    let rows = conn
        .query(
            redis::cmd("EVAL")
                .arg(watchlist_policy::EDIT_SCRIPT)
                .arg(1)
                .arg(key(database, account)?)
                .arg(format!("{season}/{result}"))
                .arg(if pin { "pin" } else { "unpin" }),
        )
        .await?;
    format_pins(rows)
}

// verus-boundary 095af54f39956755340e88e690c2eb085f4466244ea2debd9d18c12f9e8fbce2 Fetch the account's ordered entries with Redis LRANGE.
pub(super) async fn list(
    conn: &mut CommandConnection,
    database: &str,
    account: &str,
) -> StoreResult<String> {
    let rows = conn
        .query(
            redis::cmd("LRANGE")
                .arg(key(database, account)?)
                .arg(0)
                .arg(-1),
        )
        .await?;
    format_pins(rows)
}

// verus-boundary 033056ffb8453da235a2e7bb531bc3a533165fc0133debffa49c95e1b42a775a Decode slash-delimited Redis list entries and serialize protocol JSON.
fn format_pins(rows: Vec<String>) -> StoreResult<String> {
    let pairs: Vec<_> = rows
        .iter()
        .map(|row| row.split_once('/').ok_or("invalid stored watchlist entry"))
        .collect::<Result<_, _>>()?;
    Ok(format!("pins={}", serde_json::to_string(&pairs)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use mongodb::bson::oid::ObjectId;
    use std::{collections::HashSet, time::Duration};

    #[tokio::test]
    #[ignore = "requires TEST_REDIS_URL"]
    async fn atomic_pins_are_bounded_ordered_and_expire() -> StoreResult<()> {
        let client = redis::Client::open(std::env::var("TEST_REDIS_URL")?)?;
        let mut conn = CommandConnection::connect(&client).await?;
        let database = format!("pins_{}", ObjectId::new());
        let account = "sam";
        for result in ["a", "b", "c", "d", "e", "f"] {
            edit(&mut conn, &database, account, "cup", result, true).await?;
        }
        assert_eq!(
            edit(&mut conn, &database, account, "cup", "c", true).await?,
            r#"pins=[["cup","c"],["cup","f"],["cup","e"],["cup","d"],["cup","b"]]"#
        );
        let expected = r#"pins=[["fall","c"],["cup","c"],["cup","f"],["cup","e"],["cup","d"]]"#;
        assert_eq!(
            edit(&mut conn, &database, account, "fall", "c", true).await?,
            expected
        );
        assert_eq!(list(&mut conn, &database, "other").await?, "pins=[]");
        assert_eq!(
            list(&mut conn, &format!("{database}_other"), account).await?,
            "pins=[]"
        );
        assert!(edit(&mut conn, &database, account, "cup", "x/y", true)
            .await
            .is_err());
        assert!(
            edit(&mut conn, &database, account, &"a".repeat(129), "f", true)
                .await
                .is_err()
        );

        let redis_key = key(&database, account)?;
        let mut inspect = client.get_multiplexed_async_connection().await?;
        let ttl: i64 = redis::cmd("PTTL")
            .arg(&redis_key)
            .query_async(&mut inspect)
            .await?;
        assert!((86_000_000..=86_400_000).contains(&ttl));
        redis::cmd("PEXPIRE")
            .arg(&redis_key)
            .arg(30_000)
            .query_async::<bool>(&mut inspect)
            .await?;
        let deadline: i64 = redis::cmd("PEXPIRETIME")
            .arg(&redis_key)
            .query_async(&mut inspect)
            .await?;
        assert_eq!(list(&mut conn, &database, account).await?, expected);
        assert_eq!(
            edit(&mut conn, &database, account, "cup", "f", false).await?,
            r#"pins=[["fall","c"],["cup","c"],["cup","e"],["cup","d"]]"#
        );
        let unchanged: i64 = redis::cmd("PEXPIRETIME")
            .arg(&redis_key)
            .query_async(&mut inspect)
            .await?;
        assert_eq!(deadline, unchanged);
        for (season, result) in [("fall", "c"), ("cup", "c"), ("cup", "d"), ("cup", "e")] {
            edit(&mut conn, &database, account, season, result, false).await?;
        }
        assert!(
            !redis::cmd("EXISTS")
                .arg(&redis_key)
                .query_async::<bool>(&mut inspect)
                .await?
        );

        // Independent connections contend for the same list, with repeated members.
        let mut tasks = tokio::task::JoinSet::new();
        for worker in 0..8 {
            let client = client.clone();
            let db = database.clone();
            tasks.spawn(async move {
                let mut conn = CommandConnection::connect(&client).await?;
                for index in 0..24 {
                    let result = format!("g{}", (worker + index) % 12);
                    let reply = edit(&mut conn, &db, account, "cup", &result, true).await?;
                    let rows: Vec<(String, String)> =
                        serde_json::from_str(reply.strip_prefix("pins=").unwrap())?;
                    assert_eq!(rows[0], ("cup".to_owned(), result));
                    assert!(rows.len() <= 5);
                    assert_eq!(rows.iter().collect::<HashSet<_>>().len(), rows.len());
                }
                Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
            });
        }
        let mut results = Vec::new();
        while let Some(result) = tasks.join_next().await {
            results.push(result);
        }
        for result in results {
            result??;
        }
        assert_eq!(
            redis::cmd("LLEN")
                .arg(&redis_key)
                .query_async::<usize>(&mut inspect)
                .await?,
            5
        );
        redis::cmd("PEXPIRE")
            .arg(&redis_key)
            .arg(10)
            .query_async::<bool>(&mut inspect)
            .await?;
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert_eq!(list(&mut conn, &database, account).await?, "pins=[]");
        Ok(())
    }
}
