//! Execute one node's share of a benchmark phase using the ordinary application paths.
use super::{
    benchmark::{MAX_CLIENTS, MAX_OPERATIONS},
    leaderboard, route_score, valid_name, Members, Score,
};
use chrono_kameo_es::StoreResult;
use futures::{future, stream, StreamExt};
use mongodb::Database;
use std::{cell::Cell, future::Future, ops::Range, time::Instant};

enum Phase {
    Ingest,
    Duplicate,
    Top(Vec<(String, i64)>),
}

impl Phase {
    fn parse(name: &str, expected: &str) -> StoreResult<Self> {
        match name {
            "ingest" if expected == "[]" => Ok(Self::Ingest),
            "duplicate" if expected == "[]" => Ok(Self::Duplicate),
            "top" => {
                let rows: Vec<(String, i64)> = serde_json::from_str(expected)?;
                if rows.len() > 10 {
                    return Err("expected top ten contains more than ten entries".into());
                }
                Ok(Self::Top(rows))
            }
            _ => {
                Err("expected ingest or duplicate with [], or top with the expected ranking".into())
            }
        }
    }

    async fn sample(
        &self,
        database: &Database,
        members: &Members,
        season: &str,
        index: usize,
    ) -> StoreResult<u64> {
        let elapsed = match self {
            Self::Top(expected) => {
                let start = Instant::now();
                let actual = leaderboard::top(database, season, 10).await?;
                let elapsed = start.elapsed();
                if &actual != expected {
                    return Err(format!(
                        "top request {index}: expected {expected:?}, received {actual:?}"
                    )
                    .into());
                }
                elapsed
            }
            Self::Ingest | Self::Duplicate => {
                let (result_index, expected) = match self {
                    Self::Ingest => (index, "recorded"),
                    _ => (0, "duplicate"),
                };
                let score = Score {
                    season: season.to_owned(),
                    result: format!("r{result_index}"),
                    player: format!("p{:02}", result_index % 32),
                    points: 1 + (result_index % 7) as i32,
                };
                let start = Instant::now();
                let actual = route_score(&score, members).await?;
                let elapsed = start.elapsed();
                if actual != expected {
                    return Err(format!(
                        "score request {index} ({}): expected {expected}, received {actual}",
                        score.result
                    )
                    .into());
                }
                elapsed
            }
        };
        Ok(elapsed.as_nanos().try_into()?)
    }
}

fn checked_range(start: usize, count: usize) -> StoreResult<Range<usize>> {
    let end = start.checked_add(count).ok_or("benchmark range overflow")?;
    if count == 0 || end > MAX_OPERATIONS {
        return Err(format!("empty range or end exceeds {MAX_OPERATIONS}").into());
    }
    Ok(start..end)
}

// Admit at most one request per client slot. After the first failure, stop
// issuing requests and wait for any already dispatched work to finish.
async fn collect_samples<F, Fut>(
    range: Range<usize>,
    clients: usize,
    request: F,
) -> StoreResult<Vec<u64>>
where
    F: FnMut(usize) -> Fut,
    Fut: Future<Output = StoreResult<u64>>,
{
    if !(1..=MAX_CLIENTS).contains(&clients) {
        return Err(format!("clients must be between 1 and {MAX_CLIENTS}").into());
    }
    let mut samples = Vec::with_capacity(range.len());
    let stopped = Cell::new(false);
    let mut first_error = None;
    let mut completed = stream::iter(range)
        .take_while(|_| future::ready(!stopped.get()))
        .map(request)
        .buffer_unordered(clients);
    while let Some(reply) = completed.next().await {
        match reply {
            Ok(nanos) => samples.push(nanos),
            Err(error) => {
                stopped.set(true);
                first_error.get_or_insert(error);
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(samples),
    }
}

pub(super) async fn run(database: &Database, members: &Members, args: &[&str]) -> StoreResult<()> {
    let [name, season, start, count, clients, expected] = args else {
        return Err("usage: bench-phase PHASE SEASON START COUNT CLIENTS EXPECTED_JSON".into());
    };
    if !valid_name(season) {
        return Err("invalid season".into());
    }
    let phase = Phase::parse(name, expected)?;
    let range = checked_range(start.parse()?, count.parse()?)?;
    let samples = collect_samples(range, clients.parse()?, |index| {
        phase.sample(database, members, season, index)
    })
    .await?;
    println!("bench-samples={}", serde_json::to_string(&samples)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn bounded_requests_overlap_and_in_flight_work_drains_on_error() {
        let active = Cell::new(0);
        let peak = Cell::new(0);
        let issued = Cell::new(0);
        let result = collect_samples(0..10, 3, |index| {
            let active = &active;
            let peak = &peak;
            let issued = &issued;
            async move {
                issued.set(issued.get() + 1);
                active.set(active.get() + 1);
                peak.set(peak.get().max(active.get()));
                tokio::task::yield_now().await;
                active.set(active.get() - 1);
                if index < 3 {
                    Err("failed request".into())
                } else {
                    Ok(index as u64)
                }
            }
        })
        .await;
        assert_eq!(result.unwrap_err().to_string(), "failed request");
        assert_eq!((peak.get(), active.get(), issued.get()), (3, 0, 3));
    }

    #[test]
    fn invalid_ranges_and_expected_rows_are_rejected() {
        assert_eq!(
            checked_range(MAX_OPERATIONS - 1, 1).unwrap(),
            MAX_OPERATIONS - 1..MAX_OPERATIONS
        );
        assert!(checked_range(0, 0).is_err());
        assert!(checked_range(usize::MAX, 2).is_err());
        assert!(checked_range(MAX_OPERATIONS, 1).is_err());
        assert!(Phase::parse("ingest", r#"[["p00",1]]"#).is_err());
        assert!(Phase::parse("top", "invalid").is_err());
    }
}
