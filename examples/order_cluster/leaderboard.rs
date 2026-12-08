//! Immutable result streams and a rebuildable, one-document-per-result read model.
use super::valid_name;
use chrono_kameo_es::{
    projection::{MongoProjection, ProjectionStore},
    Aggregate, CommandError, Entity, Journal, StoreResult,
};
use mongodb::{
    bson::{doc, Document},
    options::{
        Acknowledgment, Collation, CollectionOptions, ReadConcern, ReadPreference,
        SelectionCriteria, WriteConcern,
    },
    Collection, Database,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::time::Duration;

const CONTRIBUTIONS: &str = "leaderboardContributions";

pub(super) fn stream_name(season: &str, result: &str) -> String {
    format!("leaderboard/{season}/{result}")
}

fn season_filter(season: &str) -> StoreResult<Document> {
    if !valid_name(season) {
        return Err("invalid season".into());
    }
    // '0' immediately follows '/' in simple collation. The default _id index
    // serves both scans, and season "s" never includes results from "s2".
    Ok(doc! {"_id": {"$gte": stream_name(season, ""), "$lt": format!("leaderboard/{season}0")}})
}

fn collection(db: &Database, name: &str) -> Collection<Document> {
    let options = CollectionOptions::builder()
        .write_concern(
            WriteConcern::builder()
                .w(Acknowledgment::Majority)
                .journal(true)
                .w_timeout(Duration::from_secs(4))
                .build(),
        )
        .read_concern(ReadConcern::majority())
        .selection_criteria(SelectionCriteria::ReadPreference(ReadPreference::Primary))
        .build();
    db.collection_with_options(name, options)
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Contribution {
    player: String,
    points: i32,
}

impl Contribution {
    fn validate(&self) -> StoreResult<()> {
        if !valid_name(&self.player) {
            return Err("invalid player".into());
        }
        if self.points <= 0 {
            return Err("points must be positive".into());
        }
        Ok(())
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
        if self.0.is_some() {
            return Err("result already recorded".into());
        }
        self.0 = Some(value);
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
        .execute(|state| match &state.0 {
            None => Ok(submitted.clone()),
            Some(prior) if prior == &submitted => Err("duplicate"),
            Some(_) => Err("conflicting result"),
        })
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

pub(super) async fn top(
    db: &Database,
    season: &str,
    limit: u32,
) -> StoreResult<Vec<(String, i64)>> {
    if !(1..=100).contains(&limit) {
        return Err("limit must be between 1 and 100".into());
    }
    let pipeline = [
        doc! {"$match": season_filter(season)?},
        doc! {"$group": {"_id": "$player", "total": {"$sum": {"$toLong": "$points"}}}},
        doc! {"$sort": {"total": -1, "_id": 1}},
        doc! {"$limit": i64::from(limit)},
    ];
    let mut cursor = collection(db, CONTRIBUTIONS)
        .aggregate(pipeline)
        .collation(Collation::builder().locale("simple").build())
        .await?;
    let mut rows = Vec::new();
    while cursor.advance().await? {
        let row = cursor.deserialize_current()?;
        // MongoDB promotes an overflowing Long sum to Double. get_i64 rejects
        // it so a rounded or truncated score is never returned.
        rows.push((row.get_str("_id")?.to_owned(), row.get_i64("total")?));
    }
    Ok(rows)
}

pub(super) async fn rebuild(db: &Database, season: &str) -> StoreResult<usize> {
    let mut bindings = collection(db, "stateSnapshots")
        .find(season_filter(season)?)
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

        target.delete_many(season_filter("s")?).await?;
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
