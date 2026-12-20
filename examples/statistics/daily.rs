//! One versioned source per UTC date. Only the daily sum leaves the source.
use super::*;
use mongodb::bson::DateTime;
use serde_json::{json, Value};

#[derive(Default, Serialize, Deserialize)]
struct Day {
    receipts: BTreeMap<String, u32>,
    cents: u64,
}

pub(super) struct Ledger {
    source: MongoCrud<Day>,
    totals: MongoProjection,
}

// verus-boundary a0b4fb07bdd756d086ee449edf739a611c0b2ab28ccfa6b667a984dcc569df03 Parse the date at UTC midnight with the BSON RFC 3339 decoder.
pub(super) fn midnight(day: &str) -> StoreResult<i64> {
    let date = DateTime::parse_rfc3339_str(format!("{day}T00:00:00Z"))?;
    Ok(date.timestamp_millis())
}

impl Ledger {
    // verus-boundary 1f8a73b00b2013e7aee734b9ecebd46055bbf894b52aaf8de7969f8e7e807bd0 Bind dedicated MongoDB source and projection collections.
    pub(super) fn new(db: &Database) -> Self {
        Self {
            source: MongoCrud::new(db.collection("daily_receipts")),
            totals: MongoProjection(db.collection("daily_totals")),
        }
    }

    // verus-boundary bba1723d4396353081fe5077dab83198db136e203077bb58854d29976fc18b43 Apply policy::record to the receipt read from MongoCrud and conditionally save that day.
    pub(super) async fn commit(
        &self,
        day: &str,
        receipt: u32,
        cents: u32,
    ) -> StoreResult<(i64, bool)> {
        midnight(day)?;
        let (version, mut data) = match self.source.get(day, 0).await? {
            QueryResult::Missing => (0, Day::default()),
            QueryResult::Ready {
                revision,
                value: State::Live(data),
            } => (revision, data),
            _ => return Err("daily source unavailable".into()),
        };
        let key = receipt.to_string();
        let (total, fresh) = policy::record(data.receipts.get(&key).copied(), data.cents, cents)
            .ok_or("conflicting receipt or amount overflow")?;
        if !fresh {
            return Ok((version, false));
        }
        data.receipts.insert(key, cents);
        data.cents = total;
        match self.source.write(day, version, State::Live(data)).await? {
            WriteResult::Committed(v) => Ok((v, true)),
            WriteResult::Conflict => Err("day changed concurrently, retry the same receipt".into()),
        }
    }

    // verus-boundary 68e59071cc4689843db77de63a549f5399f778d21d3c956825acbc6a9673d34e Forward the committed version to MongoCrud projection, including on replay.
    pub(super) async fn record(
        &self,
        day: &str,
        receipt: u32,
        cents: u32,
    ) -> StoreResult<(i64, bool)> {
        let (version, fresh) = self.commit(day, receipt, cents).await?;
        self.source
            .project(&self.totals, day, version, &|d| d.cents)
            .await?;
        Ok((version, fresh))
    }

    // verus-boundary c13717c699af0c0033eb22222b313b34593c41e0bee610cd335ad3b3f11fe49d Delegate full recovery to MongoCrud with the same public amount selector.
    pub(super) async fn rebuild(&self) -> StoreResult<u64> {
        self.source.rebuild(&self.totals, &|d| d.cents).await
    }

    // verus-boundary f6fe93ad9dd6c41764faf68a9776cd9b31af4af4e729fc2d6ca119f4f2322335 Read source and projection versions for the ordered UTC date range and encode absent days.
    pub(super) async fn range(
        &self,
        first: &str,
        last: &str,
    ) -> StoreResult<BTreeMap<String, u64>> {
        let (start, end) = (midnight(first)?, midnight(last)?);
        if !policy::ordered(start, end) {
            return Err("reversed date range".into());
        }
        let mut days = BTreeMap::new();
        for ms in (start..=end).step_by(86_400_000) {
            let iso = DateTime::from_millis(ms).try_to_rfc3339_string()?;
            let day = &iso[..10];
            let cents = match self.source.get(day, 0).await? {
                QueryResult::Missing => 0,
                QueryResult::Ready {
                    revision,
                    value: State::Live(_),
                } => match self.totals.get::<Published<u64>>(day, revision).await? {
                    QueryResult::Ready {
                        value:
                            Published {
                                state: State::Live(total),
                            },
                        ..
                    } => total,
                    _ => return Err(format!("{day} missing or behind").into()),
                },
                _ => return Err("daily source unavailable".into()),
            };
            days.insert(day.to_owned(), cents);
        }
        Ok(days)
    }
}

// verus-boundary 46cdf533e0c42c26070eab4f090c30b4bdfb85b049e5680bb9066e731ae2b814 Parse CLI arguments and serialize the result of the requested MongoDB operation.
pub(super) async fn run(db: &Database, args: &[String]) -> StoreResult<Value> {
    let ledger = Ledger::new(db);
    match args {
        [cmd, day, id, amount] if cmd == "record" => {
            let (revision, fresh) = ledger.record(day, id.parse()?, amount.parse()?).await?;
            Ok(json!({"date": day, "revision": revision, "added": fresh}))
        }
        [cmd, first, last] if cmd == "range" => Ok(json!(ledger.range(first, last).await?)),
        [cmd] if cmd == "rebuild" => Ok(json!({"processed":ledger.rebuild().await?})),
        _ => Err(
            "usage: statistics [record YYYY-MM-DD ID CENTS | range FIRST LAST | rebuild]".into(),
        ),
    }
}
