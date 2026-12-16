//! Execute one node's share of a benchmark phase using the ordinary application paths.
use super::{
    leaderboard,
    live_policy::{self, checked_range, MAX_CLIENTS},
    route_score, valid_name, Members, Score,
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
    // verus-boundary a1e79542182b82b1ba41c0123adba029b7f82d24fc5539d4bfd4c53e552ab19f Decode phase arguments and expected ranking JSON from the worker protocol.
    fn parse(name: &str, expected: &str) -> StoreResult<Self> {
        match name {
            "ingest" if expected == "[]" => Ok(Self::Ingest),
            "duplicate" if expected == "[]" => Ok(Self::Duplicate),
            "top" => {
                let rows: Vec<(String, i64)> = serde_json::from_str(expected)?;
                if rows.len() != live_policy::top_count(rows.len()) {
                    return Err("expected top ten contains more than ten entries".into());
                }
                Ok(Self::Top(rows))
            }
            _ => {
                Err("expected ingest or duplicate with [], or top with the expected ranking".into())
            }
        }
    }

    // verus-boundary e4221c23c9efd398fc52cf25b867c40d6ce4d58e07b936edd9dfe33079f51b16 Time score or top RPCs against the verified fixture and serialized ranking.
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
                let actual = leaderboard::top(database, season, live_policy::TOP_LIMIT).await?;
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
                let sample = live_policy::fixture(index, matches!(self, Self::Duplicate));
                let expected = sample.expected;
                let score = Score {
                    season: season.to_owned(),
                    result: format!("r{}", sample.result),
                    player: live_policy::player_name(sample.player),
                    points: sample.points,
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

// Admit at most one request per client slot. After the first failure, stop
// issuing requests and wait for any already dispatched work to finish.
// verus-boundary 9036bf913d1f809bed45947af01c2bb7ccf4f76a453fa62569b4279546614c46 Bound concurrent futures, drain after failure and retain the error via remember_failure.
async fn collect_samples<F, Fut>(
    range: Range<usize>,
    clients: usize,
    request: F,
) -> StoreResult<Vec<u64>>
where
    F: FnMut(usize) -> Fut,
    Fut: Future<Output = StoreResult<u64>>,
{
    if !live_policy::valid_clients(clients) {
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
                live_policy::remember_failure(&mut first_error, error);
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(samples),
    }
}

// verus-boundary edb5fa65d134ce467b75414a7c6c4271bff6aecb40714f8ba64b5fdaba26e887 Decode the benchmark command and serialize completed nanosecond samples.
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
    use live_policy::MAX_OPERATIONS;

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
