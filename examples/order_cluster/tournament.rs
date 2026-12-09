//! The public board shares season settings, while each terminal owns its viewing session.
use super::{
    board_policy::{self, FilterValue, SettingsWrite},
    cards, collection, leaderboard,
    realtime::CommandConnection,
    valid_name, watchlist,
};
use chrono_kameo_es::{Aggregate, Entity, Journal, StoreResult};
use kameo::prelude::*;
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

pub(super) enum View {
    Follow(String),
    Bookmark(String),
    Resume(String),
    Card(String),
    Pin(String, String),
    Unpin(String, String),
    Pins(String),
    Board,
    Flush,
}

#[derive(Actor)]
pub(super) struct Viewer {
    database: Database,
    redis: CommandConnection,
    peer: PeerId,
    season: Option<String>,
    writer: Option<Entity<Views>>,
}

impl Viewer {
    pub(super) fn new(peer: PeerId, database: Database) -> Self {
        Self {
            database,
            redis: CommandConnection::default(),
            peer,
            season: None,
            writer: None,
        }
    }

    async fn execute(&mut self, view: View) -> StoreResult<String> {
        match view {
            View::Follow(season) => {
                self.follow(&season)?;
                Ok(format!("following={season}"))
            }
            View::Bookmark(user) => {
                let season = board_policy::followed_season(&self.season)?;
                cards::save(&mut self.redis, self.database.name(), &user, season).await?;
                Ok(format!("saved={season}"))
            }
            View::Resume(user) => {
                let season = cards::resume(&mut self.redis, self.database.name(), &user).await?;
                self.follow(&season)?;
                Ok(format!("following={season}"))
            }
            View::Card(result) => {
                let season = board_policy::followed_season(&self.season)?;
                cards::read(&mut self.redis, &self.database, season, &result).await
            }
            View::Pin(user, result) => self.edit_pin(&user, &result, true).await,
            View::Unpin(user, result) => self.edit_pin(&user, &result, false).await,
            View::Pins(user) => watchlist::list(&mut self.redis, self.database.name(), &user).await,
            View::Board => self.board().await,
            View::Flush => self.flush().await.map(|()| "views flushed".into()),
        }
    }

    async fn edit_pin(&mut self, user: &str, result: &str, pin: bool) -> StoreResult<String> {
        let season = board_policy::followed_season(&self.season)?;
        watchlist::edit(
            &mut self.redis,
            self.database.name(),
            user,
            season,
            result,
            pin,
        )
        .await
    }

    fn follow(&mut self, season: &str) -> StoreResult<()> {
        if !board_policy::follow(&mut self.season, season) {
            return Err("invalid season".into());
        }
        Ok(())
    }

    async fn board(&mut self) -> StoreResult<String> {
        let season = board_policy::followed_season(&self.season)?;
        let (revision, places) = settings(&self.database, season).await?;
        let rows = leaderboard::top(&self.database, season, places).await?;
        let rows = serde_json::to_string(&rows)?;
        let meter = match self.count_view().await {
            Ok(_) => "queued",
            Err(error) => {
                eprintln!("view count unavailable: {error}");
                "unavailable"
            }
        };
        Ok(format!("board={rows} settings={revision} view={meter}"))
    }

    async fn count_view(&mut self) -> StoreResult<i64> {
        // A fresh peer identity per process gives every writer its own event stream.
        if self.writer.is_none() {
            self.writer = Some(
                Entity::write_behind(
                    view_journal(&self.database, self.peer)?,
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

    async fn flush(&self) -> StoreResult<()> {
        if let Some(writer) = &self.writer {
            writer.flush().await?;
        }
        Ok(())
    }
}

impl Message<View> for Viewer {
    type Reply = Result<String, String>;

    async fn handle(&mut self, view: View, _: &mut Context<Self, Self::Reply>) -> Self::Reply {
        self.execute(view).await.map_err(|error| error.to_string())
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
