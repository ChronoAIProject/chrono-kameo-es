//! The public board shares season settings, while each terminal owns its viewing session.
use super::{
    board_policy::{self, FilterValue, SettingsWrite},
    collection, leaderboard, valid_name,
};
use chrono_kameo_es::{Aggregate, Entity, Journal, StoreResult};
use libp2p::PeerId;
use mongodb::{
    bson::{doc, Bson, Document},
    Database,
};
use serde::{Deserialize, Serialize};
use std::num::NonZeroUsize;

const SETTINGS: &str = "tournamentBoards";

pub(super) async fn set_board(
    db: &Database,
    season: &str,
    expected: i64,
    places: u32,
) -> StoreResult<i64> {
    if !valid_name(season) || expected < 0 {
        return Err("invalid season or revision".into());
    }
    leaderboard::check_limit(places)?;
    let plan = board_policy::settings_write(season, expected, places)
        .ok_or("settings revision exhausted")?;
    let (filter, update) = settings_documents(&plan);
    let receipt = collection(db, SETTINGS)
        .update_one(filter, update)
        .upsert(plan.upsert)
        .await?;
    plan.acknowledged(receipt.upserted_id.is_some(), receipt.matched_count)
        .ok_or_else(|| "settings version conflict".into())
}

fn settings_documents(plan: &SettingsWrite<'_>) -> (Document, Document) {
    let filter = plan
        .filter
        .into_iter()
        .flatten()
        .map(|(name, value)| {
            let bson = match value {
                FilterValue::Season(season) => Bson::from(season),
                FilterValue::Revision(revision) => Bson::from(revision),
            };
            (name.to_owned(), bson)
        })
        .collect();
    let fields: Document = plan
        .fields
        .into_iter()
        .map(|(name, value)| (name.to_owned(), Bson::from(value)))
        .collect();
    let mut update = Document::new();
    update.insert(plan.operator, fields);
    (filter, update)
}

pub(super) async fn settings(db: &Database, season: &str) -> StoreResult<(i64, u32)> {
    if !valid_name(season) {
        return Err("invalid season".into());
    }
    let row = collection(db, SETTINGS)
        .find_one(doc! {"_id":season})
        .await?
        .ok_or("board settings missing")?;
    Ok((row.get_i64("revision")?, row.get_i64("places")?.try_into()?))
}

#[derive(Default, Serialize, Deserialize)]
struct Views(u64);

#[derive(Serialize, Deserialize)]
enum ViewEvent {
    Viewed,
}

impl Aggregate for Views {
    type Event = ViewEvent;

    fn apply(&mut self, ViewEvent::Viewed: ViewEvent) -> StoreResult<()> {
        self.0 = board_policy::viewed(self.0).ok_or("view count exhausted")?;
        Ok(())
    }
}

fn view_journal(db: &Database, peer: PeerId) -> StoreResult<Journal> {
    Journal::mongo(db, &format!("board-views/{peer}"))
}

pub(super) async fn committed_views(db: &Database, peer: PeerId) -> StoreResult<u64> {
    Ok(view_journal(db, peer)?.restore::<Views>().await?.0.state.0)
}

pub(super) struct Viewer {
    peer: PeerId,
    season: Option<String>,
    writer: Option<Entity<Views>>,
}

impl Viewer {
    pub(super) fn new(peer: PeerId) -> Self {
        Self {
            peer,
            season: None,
            writer: None,
        }
    }

    pub(super) fn follow(&mut self, season: &str) -> StoreResult<()> {
        if !board_policy::follow(&mut self.season, season) {
            return Err("invalid season".into());
        }
        Ok(())
    }

    pub(super) async fn board(&mut self, db: &Database) -> StoreResult<()> {
        let season = board_policy::followed_season(&self.season)?;
        let (revision, places) = settings(db, season).await?;
        let rows = leaderboard::top(db, season, places).await?;
        let rows = serde_json::to_string(&rows)?;
        let meter = match self.count_view(db).await {
            Ok(_) => "queued",
            Err(error) => {
                eprintln!("view count unavailable: {error}");
                "unavailable"
            }
        };
        println!("board={rows} settings={revision} view={meter}");
        Ok(())
    }

    async fn count_view(&mut self, db: &Database) -> StoreResult<i64> {
        // A fresh peer identity per process gives every writer its own event stream.
        if self.writer.is_none() {
            self.writer = Some(
                Entity::write_behind(
                    view_journal(db, self.peer)?,
                    NonZeroUsize::new(32).unwrap(),
                    false,
                )
                .await?,
            );
        }
        let writer = self.writer.as_mut().expect("opened above");
        Ok(writer
            .execute(|_| Ok::<_, &'static str>(ViewEvent::Viewed))
            .await?)
    }

    pub(super) async fn flush(&self) -> StoreResult<()> {
        if let Some(writer) = &self.writer {
            writer.flush().await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compare_and_set_filter_reaches_the_mongo_command() {
        let create = board_policy::settings_write("autumn", 0, 4).unwrap();
        assert_eq!(
            settings_documents(&create),
            (
                doc! { "_id": "autumn" },
                doc! { "$setOnInsert": { "places": 4_i64, "revision": 1_i64 } }
            )
        );
        let update = board_policy::settings_write("spring", 19, 2).unwrap();
        assert_eq!(
            settings_documents(&update),
            (
                doc! { "_id": "spring", "revision": 19_i64 },
                doc! { "$set": { "places": 2_i64, "revision": 20_i64 } }
            )
        );
    }
}
