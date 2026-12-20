#[path = "statistics/daily.rs"]
mod daily;
#[path = "statistics/policy.rs"]
mod policy;
#[cfg(test)]
#[path = "statistics/tests.rs"]
mod tests;

use chrono_kameo_es::{
    crud::{MongoCrud, Published, State, WriteResult},
    projection::{MongoProjection, QueryResult},
    StoreResult,
};
use mongodb::{bson::oid::ObjectId, Client, Database};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Serialize, Deserialize)]
struct Profile {
    private_note: String,
    public: Card,
}

/// One slot per UTC day, January 1 through 8, 2026. Missing slots fail decoding.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Card {
    region: String,
    sales_cents: [u32; 8],
    refunds_cents: [u32; 8],
}

type Roster = BTreeMap<String, i64>;

#[derive(Debug, Default, PartialEq, serde::Serialize)]
struct Report {
    sales_cents: [u64; 8],
    refunds_cents: [u64; 8],
    active_merchants: [u64; 2],
    regions: BTreeMap<String, u64>,
}

// verus-boundary d59ec7dc3ea384a77843e925b6a50fb1b41bbb2ade837e2ee466156e7d00c9dd Read versioned public cards and serialize the output of the verified daily and window folds.
async fn report(view: &MongoProjection, roster: &Roster) -> StoreResult<Report> {
    let mut result = Report::default();
    for (id, &minimum) in roster {
        let card = match view.get::<Published<Card>>(id, minimum).await? {
            QueryResult::Missing => return Err(format!("{id} missing").into()),
            QueryResult::Behind { .. } => return Err(format!("{id} behind").into()),
            QueryResult::Ready { value, .. } => match value.state {
                State::Deleted => return Err(format!("{id} deleted").into()),
                State::Live(card) => card,
            },
        };
        let count = result.regions.entry(card.region).or_default();
        *count = policy::add(*count, 1).ok_or("region overflow")?;
        let mut seen = [false; 2];
        for (day, (sales, refunds)) in card
            .sales_cents
            .into_iter()
            .zip(card.refunds_cents)
            .enumerate()
        {
            result.sales_cents[day] =
                policy::add(result.sales_cents[day], sales).ok_or("sales overflow")?;
            result.refunds_cents[day] =
                policy::add(result.refunds_cents[day], refunds).ok_or("refund overflow")?;
            seen = policy::activity(seen, day, sales, refunds);
        }
        for (count, active) in result.active_merchants.iter_mut().zip(seen) {
            *count = policy::add(*count, u32::from(active)).ok_or("activity overflow")?;
        }
    }
    Ok(result)
}

// verus-boundary 90bf070aa013c8b06ae0b66f3acf0dd29ebc32ca3e11e46fc2b2a8cacbc029cf Save the synthetic private profile and require a committed MongoCrud receipt.
async fn save(
    source: &MongoCrud<Profile>,
    id: &str,
    expected: i64,
    card: Card,
) -> StoreResult<i64> {
    let profile = Profile {
        private_note: "internal only".into(),
        public: card,
    };
    match source.write(id, expected, State::Live(profile)).await? {
        WriteResult::Committed(v) => Ok(v),
        WriteResult::Conflict => Err("merchant version conflict".into()),
    }
}

// verus-boundary aa8d02c2d1880b49c8abf293dcce795fed15ce1f3a6f7da9dfe8acedb702ab14 Drive the MongoDB publication gap and replay using synthetic January profiles.
async fn exercise(db: &Database) -> StoreResult<Report> {
    let run = ObjectId::new().to_hex();
    let source = MongoCrud::new(db.collection(&format!("merchants_{run}")));
    let view = MongoProjection(db.collection(&format!("public_{run}")));
    let select = |p: &Profile| p.public.clone();
    let mut roster = Roster::new();
    let mut alice = Card {
        region: "east".into(),
        sales_cents: [10000, 0, 0, 0, 0, 0, 0, 0],
        refunds_cents: [0; 8],
    };
    for (id, card) in [
        ("alice", alice.clone()),
        (
            "bob",
            Card {
                sales_cents: [2500, 0, 0, 0, 0, 0, 0, 0],
                ..alice.clone()
            },
        ),
        (
            "cara",
            Card {
                region: "west".into(),
                sales_cents: [0, 0, 0, 0, 0, 0, 0, 800],
                ..alice.clone()
            },
        ),
        (
            "dan",
            Card {
                region: "west".into(),
                sales_cents: [100, 0, 0, 0, 0, 0, 0, 0],
                ..alice.clone()
            },
        ),
    ] {
        let version = save(&source, id, 0, card).await?;
        roster.insert(id.to_owned(), version);
        source.project(&view, id, version, &select).await?;
    }
    alice.region = "west".into();
    alice.refunds_cents[2] = 4000;
    let moved = save(&source, "alice", roster["alice"], alice).await?;
    roster.insert("alice".into(), moved);
    // Simulate a stop after commit and before publishing the new card.
    if !matches!(
        view.get::<Published<Card>>("alice", moved).await?,
        QueryResult::Behind { .. }
    ) {
        return Err("expected an unpublished update".into());
    }
    source.rebuild(&view, &select).await?;
    report(&view, &roster).await
}

// verus-boundary a8a01f71f20178f6048754393bf974b34bca2b4949fdbdc1498d32a773e5e35d Dispatch CLI arguments to the daily commands or print the original MongoDB report.
#[tokio::main]
async fn main() -> StoreResult<()> {
    let db = Client::with_uri_str(std::env::var("MONGODB_URI")?)
        .await?
        .default_database()
        .ok_or("include a demonstration database name")?;
    let args: Vec<_> = std::env::args().skip(1).collect();
    if !args.is_empty() {
        println!("{}", daily::run(&db, &args).await?);
        return Ok(());
    }
    let result = exercise(&db).await?;
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "first_day_utc":"2026-01-01",
            "window_ends_utc":["2026-01-07","2026-01-08"],
            "report": result
        }))?
    );
    Ok(())
}
