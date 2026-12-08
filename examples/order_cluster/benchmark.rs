//! A closed-loop three-peer benchmark over the same score and top operations as the demo.
use super::{demo, valid_name};
use chrono_kameo_es::StoreResult;
use demo::{Node, Ready};
use mongodb::bson::oid::ObjectId;
use serde::Serialize;
use std::{env, ops::Range, time::Instant};

pub(super) const MAX_OPERATIONS: usize = 1_000_000;
pub(super) const MAX_CLIENTS: usize = 256;
const PEERS: usize = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(super) struct Load {
    results: usize,
    requests: usize,
    clients_per_node: usize,
}

impl Load {
    pub(super) fn parse(args: &[String]) -> StoreResult<Self> {
        let (results, requests, clients_per_node) = match args {
            [] => (300, 300, 4),
            [results, requests, clients] => (results.parse()?, requests.parse()?, clients.parse()?),
            _ => {
                return Err("usage: order_cluster bench [RESULTS REQUESTS CLIENTS_PER_NODE]".into())
            }
        };
        if !(PEERS..=MAX_OPERATIONS).contains(&results)
            || !(PEERS..=MAX_OPERATIONS).contains(&requests)
        {
            return Err(
                format!("results and requests must each be in {PEERS}..={MAX_OPERATIONS}").into(),
            );
        }
        if !(1..=MAX_CLIENTS).contains(&clients_per_node) {
            return Err(format!("clients per node must be in 1..={MAX_CLIENTS}").into());
        }
        Ok(Self {
            results,
            requests,
            clients_per_node,
        })
    }
}

#[derive(Serialize)]
struct Phase {
    phase: &'static str,
    samples: usize,
    wall_ns: u64,
    requests_per_second: f64,
    p50_ns: u64,
    p95_ns: u64,
    p99_ns: u64,
}

#[derive(Serialize)]
pub(super) struct Report<'a> {
    season: &'a str,
    peers: usize,
    load: Load,
    warmup_per_phase: usize,
    phases: Vec<Phase>,
    final_ranking: Vec<(String, i64)>,
}

pub(super) fn run(uri: &str, args: &[String]) -> StoreResult<()> {
    let load = Load::parse(args)?;
    let season = match env::var("BENCH_SEASON") {
        Ok(season) if valid_name(&season) => season,
        Ok(_) => {
            return Err(
                "BENCH_SEASON must be a nonempty ASCII name using letters, digits, ., _ or -"
                    .into(),
            )
        }
        Err(env::VarError::NotPresent) => format!("bench-{}", ObjectId::new()),
        Err(error) => return Err(error.into()),
    };
    let nodes = demo::start_local(uri)?;
    let report = measure(nodes, &season, load)?;
    println!("{}", serde_json::to_string(&report)?);
    Ok(())
}

pub(super) fn measure(
    mut nodes: Vec<(Node, Ready)>,
    season: &str,
    load: Load,
) -> StoreResult<Report<'_>> {
    let warmup = format!("{season}-warmup");
    // Refuse a reused season before dispatch. A missing projection or a concurrent
    // run still cannot produce a valid ingest sample: the worker requires "recorded".
    for name in [&warmup, season] {
        nodes[0].0.expect(&format!("top {name} 1"), "top=[]")?;
    }
    let warmup_per_phase = (PEERS * load.clients_per_node)
        .min(load.results)
        .min(load.requests);
    let warmup_load = Load {
        results: warmup_per_phase,
        requests: warmup_per_phase,
        ..load
    };
    workloads(&mut nodes, &warmup, warmup_load)?;
    let (phases, final_ranking) = workloads(&mut nodes, season, load)?;
    demo::quit_nodes(nodes)?;
    Ok(Report {
        season,
        peers: PEERS,
        load,
        warmup_per_phase,
        phases,
        final_ranking,
    })
}

type Ranking = Vec<(String, i64)>;

fn workloads(
    nodes: &mut [(Node, Ready)],
    season: &str,
    load: Load,
) -> StoreResult<(Vec<Phase>, Ranking)> {
    let ranking = expected_ranking(load.results);
    let top = serde_json::to_string(&ranking[..ranking.len().min(10)])?;
    let mut phases = Vec::new();
    for (phase, count, expected) in [
        ("ingest", load.results, "[]"),
        ("duplicate", load.requests, "[]"),
        ("top", load.requests, top.as_str()),
    ] {
        phases.push(run_phase(
            nodes,
            season,
            phase,
            count,
            load.clients_per_node,
            expected,
        )?);
    }
    let expected = format!("top={}", serde_json::to_string(&ranking)?);
    for (node, _) in nodes {
        node.expect(&format!("top {season} 32"), &expected)?;
    }
    Ok((phases, ranking))
}

fn shard(total: usize, index: usize) -> Range<usize> {
    let extra = total % PEERS;
    let start = index * (total / PEERS) + index.min(extra);
    start..start + total / PEERS + usize::from(index < extra)
}

fn run_phase(
    nodes: &mut [(Node, Ready)],
    season: &str,
    phase: &'static str,
    total: usize,
    clients: usize,
    expected: &str,
) -> StoreResult<Phase> {
    let commands: Vec<_> = (0..PEERS)
        .map(|index| {
            let range = shard(total, index);
            format!(
                "bench-phase {phase} {season} {} {} {clients} {expected}",
                range.start,
                range.len()
            )
        })
        .collect();
    let begin = Instant::now();
    for ((node, _), command) in nodes.iter_mut().zip(&commands) {
        node.send(command)?;
    }
    let replies = nodes
        .iter()
        .map(|(node, _)| node.batch_reply())
        .collect::<StoreResult<Vec<_>>>()?;
    let wall = begin.elapsed();
    let mut latencies = Vec::with_capacity(total);
    for (index, reply) in replies.iter().enumerate() {
        let body = reply
            .strip_prefix("bench-samples=")
            .ok_or_else(|| format!("{phase} peer {index}: {reply}"))?;
        let samples: Vec<u64> = serde_json::from_str(body)?;
        if samples.len() != shard(total, index).len() {
            return Err(format!(
                "{phase} peer {index} returned {} samples, expected {}",
                samples.len(),
                shard(total, index).len()
            )
            .into());
        }
        latencies.extend(samples);
    }
    latencies.sort_unstable();
    let n = latencies.len();
    Ok(Phase {
        phase,
        samples: n,
        wall_ns: wall.as_nanos().try_into()?,
        requests_per_second: n as f64 / wall.as_secs_f64(),
        p50_ns: percentile(&latencies, 50),
        p95_ns: percentile(&latencies, 95),
        p99_ns: percentile(&latencies, 99),
    })
}

pub(super) fn percentile(sorted: &[u64], percent: usize) -> u64 {
    sorted[(sorted.len() * percent).div_ceil(100) - 1]
}

fn expected_ranking(results: usize) -> Ranking {
    let mut totals = [0_i64; 32];
    for index in 0..results {
        totals[index % 32] += 1 + (index % 7) as i64;
    }
    let mut ranking: Vec<_> = totals
        .iter()
        .enumerate()
        .filter(|(_, score)| **score > 0)
        .map(|(player, score)| (format!("p{player:02}"), *score))
        .collect();
    ranking.sort_unstable_by(|(p1, s1), (p2, s2)| s2.cmp(s1).then_with(|| p1.cmp(p2)));
    ranking
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clients_share_every_operation_even_for_uneven_sizes() {
        assert_eq!([shard(8, 0), shard(8, 1), shard(8, 2)], [0..3, 3..6, 6..8]);
        assert!(Load::parse(&["1".into(), "3".into(), "4".into()]).is_err());
        assert!(Load::parse(&["3".into(), "3".into(), "0".into()]).is_err());
        assert_eq!(Load::parse(&[]).unwrap().clients_per_node, 4);
    }

    #[test]
    fn percentiles_use_nearest_rank_in_the_combined_population() {
        let samples = (1..=101).collect::<Vec<_>>();
        assert_eq!(
            [
                percentile(&samples, 50),
                percentile(&samples, 95),
                percentile(&samples, 99)
            ],
            [51, 96, 100]
        );
    }

    #[test]
    fn independently_ranked_fixture_keeps_ties_and_repeat_players() {
        let ranking = expected_ranking(33);
        assert_eq!(ranking.len(), 32);
        assert_eq!(
            &ranking[..4],
            &[
                ("p06".into(), 7),
                ("p13".into(), 7),
                ("p20".into(), 7),
                ("p27".into(), 7)
            ]
        );
        assert_eq!(ranking.iter().find(|(p, _)| p == "p00").unwrap().1, 6);
    }
}
