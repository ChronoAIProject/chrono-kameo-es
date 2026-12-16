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

// verus-boundary dd09850da53785c83c203efbc467ca2ef765cdd8e86a1f1018c319f62a311a2b Execute the settings_write plan and pass the driver receipt to acknowledged.
pub(super) async fn set_board(
    db: &Database,
    season: &str,
    expected: i64,
    places: u32,
) -> StoreResult<i64> {
    let plan = board_policy::settings_write(season, expected, places)?;
    let (filter, update) = settings_documents(&plan);
    let receipt = collection(db, SETTINGS)
        .update_one(filter, update)
        .upsert(plan.upsert)
        .await?;
    plan.acknowledged(receipt.upserted_id.is_some(), receipt.matched_count)
        .ok_or_else(|| "settings version conflict".into())
}

// verus-boundary 38b021dc89ed327a456f1419cee14fe8ad977570aa17c33568a729fdf57258da Convert the verified filter and update fields into BSON documents.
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

// verus-boundary 660d17d32dee90b28ebcf5184524e64f600e4da912b6a3cedbc63ca8d976a470 Query MongoDB and decode the stored revision and place count.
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

    // verus-boundary 840bb2aff4eaba9510c2e18b1f0455bce6d7d631a99fd7325c06112cf208c922 Adapt the verified viewed counter transition to the Aggregate callback.
    fn apply(&mut self, ViewEvent::Viewed: ViewEvent) -> StoreResult<()> {
        self.0 = board_policy::viewed(self.0).ok_or("view count exhausted")?;
        Ok(())
    }
}

// verus-boundary be48fe48bb39123a0df19eeebc390b2bb373a85a3c894bf4315a85023a0e13d0 Bind a MongoDB journal to the libp2p peer's textual ID.
fn view_journal(db: &Database, peer: PeerId) -> StoreResult<Journal> {
    Journal::mongo(db, &format!("board-views/{peer}"))
}

// verus-boundary ef39fd001fdc7c73847a272f45254af41763286a92ce3878f2c58e0e4c811b5c Restore the writer's committed view events via the journal.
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
    // verus-boundary 57c7050cfafb0d922b5952f0fe7f3246f87ff8e7936e71063390e97726029f07 Construct a Viewer actor with its MongoDB handle, Redis client state and libp2p ID.
    pub(super) fn new(peer: PeerId, database: Database) -> Self {
        Self {
            database,
            redis: CommandConnection::default(),
            peer,
            season: None,
            writer: None,
        }
    }

    // verus-boundary 3a0b7e9f3f1e8ec9d51015c9d3afa42d8a02c0f867bbe08b53428d11f91bc588 Dispatch Kameo View messages and encode terminal replies from the service clients.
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

    // verus-boundary a0d4b6cb6f9d408ae3e345159f68f97c368e3aa769f28eb27fded1a75065fbc7 Resolve the session via followed_season and issue the Redis list mutation.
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

    // verus-boundary de0d474461da389fd5c4b1d1d2c36365ab598ee6f728daab81dc2a0144752f82 Convert board_policy::follow rejection to the viewer's boxed StoreResult error.
    fn follow(&mut self, season: &str) -> StoreResult<()> {
        if !board_policy::follow(&mut self.season, season) {
            return Err("invalid season".into());
        }
        Ok(())
    }

    // verus-boundary c3b92ad30437c35fcf18fb3d89f84e592f68cc14dcd671b545e665bf157cb854 Combine two MongoDB reads with a best-effort actor write and format the reply.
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

    // verus-boundary 0718eb40b18f99e2d967060a49f0c86fa8632fb4d093f1b1cb8a5ae101d6b048 Lazily open a write-behind entity and await its ViewEvent acknowledgement.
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

    // verus-boundary 0bfdfa09ce85e6f94759e37fd9aa8688fe2305d4b35b285a16204d9b9be8bba1 Await the optional write-behind entity's durable flush.
    async fn flush(&self) -> StoreResult<()> {
        if let Some(writer) = &self.writer {
            writer.flush().await?;
        }
        Ok(())
    }
}

impl Message<View> for Viewer {
    type Reply = Result<String, String>;

    // verus-boundary 90d5b5c2f83ad3cb626a625606ec637277bedf3824368f935aba0e17acb3d8d3 Convert Kameo mailbox replies into the remote string result.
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
