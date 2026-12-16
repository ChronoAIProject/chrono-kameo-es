//! Immutable result streams and a rebuildable, one-document-per-result read model.
use super::{
    board_policy::{self, check_limit, Contribution, Submission},
    collection,
    ranking_policy::{self, Value},
    valid_name,
};
use chrono_kameo_es::{
    projection::{MongoProjection, ProjectionStore},
    Aggregate, CommandError, Entity, Journal, StoreResult,
};
use mongodb::{
    bson::{doc, Bson, Document},
    options::Collation,
    Database,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

const CONTRIBUTIONS: &str = "leaderboardContributions";

// verus-boundary 262794f451100702e6540aa724f4cd2c5dc2d6f21ef411fb1b50e83b2448858a Decode the verified byte-oriented leaderboard key with Rust UTF-8 validation.
fn key_string(bytes: Vec<u8>) -> String {
    // The verified builder concatenates UTF-8 inputs and ASCII separators.
    String::from_utf8(bytes).expect("leaderboard key is assembled from UTF-8 components")
}

// verus-boundary 4ee278ddff3f18e003039b01d678c1916a22ae7bade8504bbce194605ca723c9 Adapt string inputs to ranking_policy::stream_id and decode its UTF-8 wire key.
pub(super) fn stream_name(season: &str, result: &str) -> String {
    key_string(ranking_policy::stream_id(
        season.as_bytes(),
        result.as_bytes(),
    ))
}

impl From<Value> for Bson {
    // verus-boundary baf911b058a1dc99ceaba015be9f4ade35c9cb37cf442d737cc7f93719b97648 Convert the verified ordered Value tree into the MongoDB driver's BSON types.
    fn from(value: Value) -> Self {
        match value {
            Value::Text(text) => text.into(),
            Value::Key(bytes) => key_string(bytes).into(),
            Value::Int(n) => n.into(),
            Value::Long(n) => n.into(),
            Value::One(key, item) => {
                let mut doc = Document::new();
                doc.insert(key, Bson::from(*item));
                doc.into()
            }
            Value::Two(first_key, first, second_key, second) => {
                let mut doc = Document::new();
                doc.insert(first_key, Bson::from(*first));
                doc.insert(second_key, Bson::from(*second));
                doc.into()
            }
        }
    }
}

// verus-boundary 135ea449830d33615622726cfeffce9c0ecfd7c99f27391f588821a0f8a75fd8 Extract the driver document for a verified filter or aggregation stage.
fn document(value: Value) -> Document {
    match Bson::from(value) {
        Bson::Document(doc) => doc,
        _ => unreachable!("ranking stages and season filters are always documents"),
    }
}

impl Contribution {
    // verus-boundary ac0ba7efd17022d536b045f99e42b67d30ff21e6450e43e5254fb8bf9d78b61b Serialize the contribution and await the MongoDB projection receipt.
    async fn project(
        &self,
        target: &MongoProjection,
        stream: &str,
        revision: i64,
    ) -> StoreResult<()> {
        target.put(stream, revision, json!(self)).await
    }
}

#[derive(Default, Deserialize, Serialize)]
struct ScoredResult(Option<Contribution>);

impl Aggregate for ScoredResult {
    type Event = Contribution;

    // verus-boundary 1e6d225552f4fd6fd8474735b1622fd68bd0e6dba6306d243fcdc887b183628f Adapt the verified validate_score and record operations to Aggregate and StoreResult.
    fn apply(&mut self, value: Contribution) -> StoreResult<()> {
        board_policy::validate_score(value.player.as_bytes(), value.points)?;
        board_policy::record(&mut self.0, value)?;
        Ok(())
    }
}

// verus-boundary a5913187c8242a3d3e3e5ef0615cafeab359779a1a4ba4fae1ee529525ee6b8c Execute the immutable command and project the revision selected by score_projection.
pub(super) async fn score(
    db: &Database,
    season: &str,
    result: &str,
    player: &str,
    points: i32,
) -> StoreResult<&'static str> {
    if !valid_name(season) || !valid_name(result) {
        return Err("invalid season or result".into());
    }
    let submitted = Contribution {
        player: player.into(),
        points,
    };
    board_policy::validate_score(player.as_bytes(), points)?;
    let stream = stream_name(season, result);
    let journal = Journal::mongo(db, &stream)?;
    let mut entity = Entity::<ScoredResult>::open(journal, false);
    let decision = entity
        .execute(
            |state| match board_policy::submission(state.0.as_ref(), &submitted) {
                Submission::Record => Ok(submitted.clone()),
                Submission::Duplicate => Err("duplicate"),
                Submission::Conflict => Err("conflicting result"),
            },
        )
        .await;
    let (status, revision) = board_policy::score_projection(match decision {
        Ok(revision) => Ok(revision),
        Err(CommandError::Rejected(reason)) => Err(reason),
        Err(CommandError::Unavailable(error)) => return Err(error),
    })?;
    submitted
        .project(
            &MongoProjection(collection(db, CONTRIBUTIONS)),
            &stream,
            revision,
        )
        .await?;
    Ok(status)
}

/// The public card is the same immutable contribution used by the ranking.
// verus-boundary 258594eba99bc1f564503b78117d000f80c1925b2077afcbe7fdcd4b1f4dabf5 Fetch and deserialize a contribution from MongoDB by its verified key.
pub(super) async fn card(
    db: &Database,
    season: &str,
    result: &str,
) -> StoreResult<Option<Contribution>> {
    let row = collection(db, CONTRIBUTIONS)
        .find_one(doc! {"_id": stream_name(season, result)})
        .await?;
    Ok(row
        .map(mongodb::bson::deserialize_from_document)
        .transpose()?)
}

// verus-boundary 414592533e856b5483c179935a07c166d8a322d4107b5c3c58298b80cb4bb511 Run the verified pipeline and decode BSON rows, enforcing ranked_row before publication.
pub(super) async fn top(
    db: &Database,
    season: &str,
    limit: u32,
) -> StoreResult<Vec<(String, i64)>> {
    check_limit(limit)?;
    if !valid_name(season) {
        return Err("invalid season".into());
    }
    let pipeline = ranking_policy::ranking(season.as_bytes(), limit).map(document);
    let mut cursor = collection(db, CONTRIBUTIONS)
        .aggregate(pipeline)
        .collation(Collation::builder().locale("simple").build())
        .await?;
    let mut rows: Vec<(String, i64)> = Vec::new();
    while cursor.advance().await? {
        let row = cursor.deserialize_current()?;
        // MongoDB promotes an overflowing Long sum to Double. get_i64 rejects
        // it so a rounded or truncated score is never returned.
        let player = row.get_str("_id")?;
        let points = row.get_i64("total")?;
        let previous = rows.last().map(|(name, score)| (name.as_bytes(), *score));
        if !board_policy::ranked_row(limit, rows.len(), previous, player.as_bytes(), points) {
            return Err("leaderboard result violates the requested limit or ranking".into());
        }
        rows.push((player.to_owned(), points));
    }
    Ok(rows)
}

// verus-boundary 223b0446ef3bca5eb93f6f5d3a4642a2a3eea12928b285ed3490effba11ff7d9 Scan MongoDB bindings and replay committed aggregates into the projection.
pub(super) async fn rebuild(db: &Database, season: &str) -> StoreResult<usize> {
    if !valid_name(season) {
        return Err("invalid season".into());
    }
    let mut bindings = collection(db, "stateSnapshots")
        .find(document(ranking_policy::season_filter(season.as_bytes())))
        .collation(Collation::builder().locale("simple").build())
        .projection(doc! {"_id": 1})
        .await?;
    let target = MongoProjection(collection(db, CONTRIBUTIONS));
    let mut count = 0;
    while bindings.advance().await? {
        let binding = bindings.deserialize_current()?;
        let stream = binding.get_str("_id")?;
        let (result, _) = Journal::mongo(db, stream)?
            .restore::<ScoredResult>()
            .await?;
        // Opening a journal can bind its storage before any event is committed.
        if let Some(value) = result.state.0 {
            value.project(&target, stream, result.revision).await?;
            count += 1;
        }
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use mongodb::{bson::oid::ObjectId, Client};

    #[tokio::test]
    async fn invalid_components_limits_and_scores_fail_before_storage() -> StoreResult<()> {
        let db = Client::with_uri_str("mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=50")
            .await?
            .database("unused");
        for (season, result, player, points, error) in [
            ("a/b", "c", "p", 1, "invalid season or result"),
            ("a", "b/c", "p", 1, "invalid season or result"),
            ("a", "r", "p/q", 1, "invalid player"),
            ("a", "r", "p", 0, "points must be positive"),
        ] {
            assert_eq!(
                score(&db, season, result, player, points)
                    .await
                    .unwrap_err()
                    .to_string(),
                error
            );
        }
        assert_eq!(
            top(&db, "a", 0).await.unwrap_err().to_string(),
            "limit must be between 1 and 100"
        );
        assert_eq!(
            top(&db, "a", 101).await.unwrap_err().to_string(),
            "limit must be between 1 and 100"
        );
        assert_eq!(
            rebuild(&db, "").await.unwrap_err().to_string(),
            "invalid season"
        );
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires TEST_MONGODB_URI"]
    async fn immutable_scores_recover_and_rank_within_season() -> StoreResult<()> {
        let client = Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
        let db = client.database(&format!("test_scores_{}", ObjectId::new()));
        let result = check_scores(&db).await;
        let cleanup = db.drop().await;
        result?;
        cleanup?;
        Ok(())
    }

    async fn check_scores(db: &Database) -> StoreResult<()> {
        assert!(top(db, "s", 10).await?.is_empty());
        let (a, b, c) = tokio::join!(
            score(db, "s", "r", "A", i32::MAX),
            score(db, "s", "r", "A", i32::MAX),
            score(db, "s", "r", "A", i32::MAX)
        );
        let mut statuses = [a?, b?, c?];
        statuses.sort();
        assert_eq!(statuses, ["duplicate", "duplicate", "recorded"]);
        for (player, points) in [("A", 1), ("a", i32::MAX)] {
            assert_eq!(
                score(db, "s", "r", player, points)
                    .await
                    .unwrap_err()
                    .to_string(),
                "conflicting result"
            );
        }
        let target = collection(db, CONTRIBUTIONS);
        // Reject the projection after the authoritative event has committed.
        db.run_command(
            doc! {"collMod": CONTRIBUTIONS, "validator": {"player": {"$ne": "gap-player"}}},
        )
        .await?;
        let interrupted = score(db, "gap", "r", "gap-player", 5).await.unwrap_err();
        assert!(interrupted
            .downcast_ref::<mongodb::error::Error>()
            .is_some());
        assert!(top(db, "gap", 5).await?.is_empty());
        assert_eq!(
            Journal::mongo(db, &stream_name("gap", "r"))?
                .0
                .events
                .head()
                .await?,
            1
        );
        db.run_command(doc! {"collMod": CONTRIBUTIONS, "validator": {}})
            .await?;
        assert_eq!(score(db, "gap", "r", "gap-player", 5).await?, "duplicate");
        assert_eq!(top(db, "gap", 5).await?, [("gap-player".into(), 5)]);
        // Results, seasons and players are all case-sensitive.
        score(db, "s", "R", "A", 1).await?;
        score(db, "s", "tie1", "a", i32::MAX).await?;
        score(db, "s", "tie2", "a", 1).await?;
        score(db, "S", "r", "other", 42).await?;
        score(db, "s2", "r", "another", 54).await?;
        let total = i64::from(i32::MAX) + 1;
        let expected = vec![("A".into(), total), ("a".into(), total)];
        assert_eq!(top(db, "s", 1).await?, expected[..1]);
        assert_eq!(top(db, "s", 100).await?, expected);

        target
            .delete_many(document(ranking_policy::season_filter(b"s")))
            .await?;
        Journal::mongo(db, &stream_name("s", "empty"))?
            .restore::<ScoredResult>()
            .await?;
        assert_eq!(rebuild(db, "s").await?, 4);
        assert_eq!(rebuild(db, "s").await?, 4);
        assert_eq!(top(db, "s", 100).await?, expected);
        assert_eq!(top(db, "S", 2).await?, [("other".into(), 42)]);
        assert_eq!(top(db, "s2", 2).await?, [("another".into(), 54)]);
        Ok(())
    }
}
