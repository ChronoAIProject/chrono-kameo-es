//! The public board shares season settings, while each terminal owns its viewing session.
use super::{
    board_policy::{self, SettingsWrite},
    collection, leaderboard, valid_name,
};
use chrono_kameo_es::{Aggregate, Entity, Journal, StoreResult};
use libp2p::PeerId;
use mongodb::{bson::doc, Database};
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
    let plan = board_policy::settings_write(expected).ok_or("settings revision exhausted")?;
    let boards = collection(db, SETTINGS);
    let fields = |revision| doc! {"places": i64::from(places), "revision": revision};
    let (next, updated) = match plan {
        // Only the creator updates settings when the expected revision is zero.
        SettingsWrite::Create(next) => {
            let result = boards
                .update_one(doc! {"_id":season}, doc! {"$setOnInsert":fields(next)})
                .upsert(true)
                .await?;
            (next, result.upserted_id.is_some())
        }
        SettingsWrite::Update(next) => {
            let result = boards
                .update_one(
                    doc! {"_id":season,"revision":expected},
                    doc! {"$set":fields(next)},
                )
                .await?;
            (next, result.matched_count == 1)
        }
    };
    if !updated {
        return Err("settings version conflict".into());
    }
    Ok(next)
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
