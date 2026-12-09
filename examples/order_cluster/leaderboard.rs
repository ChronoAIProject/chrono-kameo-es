//! Immutable result streams and a rebuildable, one-document-per-result read model.
use super::{
    board_policy::{self, Contribution, Submission},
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

fn key_string(bytes: Vec<u8>) -> String {
    // The verified builder concatenates UTF-8 inputs and ASCII separators.
    String::from_utf8(bytes).expect("leaderboard key is assembled from UTF-8 components")
}

pub(super) fn stream_name(season: &str, result: &str) -> String {
    key_string(ranking_policy::stream_id(
        season.as_bytes(),
        result.as_bytes(),
    ))
}

impl From<Value> for Bson {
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

fn document(value: Value) -> Document {
    match Bson::from(value) {
        Bson::Document(doc) => doc,
        _ => unreachable!("ranking stages and season filters are always documents"),
    }
}

impl Contribution {
    fn validate(&self) -> StoreResult<()> {
        Ok(board_policy::validate_score(
            self.player.as_bytes(),
            self.points,
        )?)
    }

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

    fn apply(&mut self, value: Contribution) -> StoreResult<()> {
        value.validate()?;
        if !board_policy::record(&mut self.0, value) {
            return Err("result already recorded".into());
        }
        Ok(())
    }
}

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
    submitted.validate()?;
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
    let (status, revision) = match decision {
        Ok(revision) => ("recorded", revision),
        // An immutable result always has exactly one committed event. Retrying
        // a confirmed result repairs a crash between the event and projection.
        Err(CommandError::Rejected("duplicate")) => ("duplicate", 1),
        Err(CommandError::Rejected(reason)) => return Err(reason.into()),
        Err(CommandError::Unavailable(error)) => return Err(error),
    };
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

pub(super) fn check_limit(limit: u32) -> StoreResult<()> {
    if !board_policy::valid_limit(limit) {
        return Err("limit must be between 1 and 100".into());
    }
    Ok(())
}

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
