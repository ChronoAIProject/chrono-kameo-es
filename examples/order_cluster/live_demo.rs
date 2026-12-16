//! Redis presence and non-replayed broadcasts across three running application nodes.
use super::{
    demo::{self, Node, Ready},
    live_policy::{deliveries, percentile},
};
use chrono_kameo_es::StoreResult;
use mongodb::bson::oid::ObjectId;
use serde::Serialize;
use std::{
    thread,
    time::{Duration, Instant},
};

// verus-boundary 9fd601c78bd792a8d3dbe6b4e9716aa138b41c3251c73376770991cede8b45a7 Create a unique BSON season, run local peers and serialize the latency report.
pub(super) fn run(uri: &str, samples: usize) -> StoreResult<()> {
    let nodes = demo::start_local(uri)?;
    let season = format!("live-{}", ObjectId::new());
    let report = exercise(nodes, &season, samples)?;
    println!("{}", serde_json::to_string(&report)?);
    Ok(())
}

#[derive(Serialize)]
pub(super) struct Report {
    broadcasts: usize,
    deliveries: usize,
    wall_ns: u64,
    broadcasts_per_second: f64,
    p50_ns: u64,
    p95_ns: u64,
    p99_ns: u64,
}

// verus-boundary feb079188b256cbc19437df0a5507b6078d855775db7c96bf1aa750cb00faab7 Exchange Redis-backed node commands and time paired deliveries with the OS clock.
pub(super) fn exercise(
    mut nodes: Vec<(Node, Ready)>,
    season: &str,
    samples: usize,
) -> StoreResult<Report> {
    let deliveries = deliveries(samples).ok_or("samples must be in 1..=10000")?;
    let [(publisher, _), (west, _), (north, _)] = nodes.as_mut_slice() else {
        return Err("expected three live peers".into());
    };
    let subscribe = format!("subscribe {season}");
    let subscribed = format!("subscribed={season}");
    west.expect(&subscribe, &subscribed)?;
    north.expect(&subscribe, &subscribed)?;
    publisher.expect(&format!("notice {season} warmup"), "subscribers=2")?;
    west.expect("receive 1000", "notice=warmup")?;
    north.expect("receive 1000", "notice=warmup")?;

    publisher.expect(&format!("notice {season}-other isolated"), "subscribers=0")?;
    west.expect("receive 10", "timeout")?;
    north.expect("receive 10", "timeout")?;

    publisher.expect(&format!("live {season}"), "live=unknown")?;
    north.expect("unsubscribe", "unsubscribed")?;
    publisher.expect(&format!("set-live {season} paused"), "live=paused")?;
    let while_away = publisher.command(&format!("notice {season} while-away"))?;
    // Redis may still be processing the closed socket. Check the subscriber's
    // observable delivery on rejoin, independently of the previous socket count.
    demo::require(
        matches!(while_away.as_str(), "subscribers=1" | "subscribers=2"),
        || format!("unexpected subscriber count while north was away: {while_away}"),
    )?;
    west.expect("receive 1000", "notice=while-away")?;
    north.expect(&subscribe, &subscribed)?;
    north.expect("receive 10", "timeout")?;

    north.expect(&format!("live {season}"), "live=paused")?;

    west.expect(&format!("heartbeat {season} viewer 60000"), "online=1")?;
    north.expect(&format!("heartbeat {season} viewer 60000"), "online=1")?;
    publisher.expect(&format!("heartbeat {season} temporary 20"), "online=2")?;
    thread::sleep(Duration::from_millis(25));
    north.expect(&format!("online {season}"), "online=1")?;
    publisher.expect(&format!("online {season}-other"), "online=0")?;

    let account = format!("viewer-{season}");
    let following = format!("following={season}");
    // A selection is local until the spectator explicitly saves it for another device.
    publisher.expect(
        &format!("follow {season}-qualifier"),
        &format!("following={season}-qualifier"),
    )?;
    publisher.expect(
        &format!("bookmark {account}"),
        &format!("saved={season}-qualifier"),
    )?;
    publisher.expect(&format!("follow {season}"), &following)?;
    publisher.expect(&format!("bookmark {account}"), &format!("saved={season}"))?;
    west.expect("card game", "error=follow a season on this node first")?;
    west.expect(&format!("resume {account}"), &following)?;
    west.expect(&format!("resume {account}-other"), "error=bookmark missing")?;
    let pin = format!("pin-result {account} game");
    let pinned = format!(r#"pins=[["{season}","game"]]"#);
    west.expect(&pin, &pinned)?;
    north.expect(&format!("pins {account}"), &pinned)?;
    publisher.expect(&format!("unpin-result {account} game"), "pins=[]")?;
    west.expect("card game", "card=unpublished source=mongo")?;
    west.expect(&format!("score {season} game alice 7"), "score=recorded")?;
    north.expect(&format!("score {season} game alice 7"), "score=duplicate")?;
    west.expect(
        "card game",
        r#"card={"player":"alice","points":7} source=mongo"#,
    )?;
    publisher.expect(
        "card game",
        r#"card={"player":"alice","points":7} source=redis"#,
    )?;
    north.expect(&format!("top {season} 1"), r#"top=[["alice",7]]"#)?;

    let mut latencies = Vec::with_capacity(samples);
    let start = Instant::now();
    for sequence in 0..samples {
        let notice = format!("notice {season} seq-{sequence}");
        let expected = format!("notice=seq-{sequence}");
        let sent = Instant::now();
        publisher.expect_quiet(&notice, "subscribers=2")?;
        west.expect_quiet("receive 1000", &expected)?;
        north.expect_quiet("receive 1000", &expected)?;
        latencies.push(sent.elapsed().as_nanos().try_into()?);
    }
    let elapsed = start.elapsed();
    latencies.sort_unstable();
    let report = Report {
        broadcasts: samples,
        deliveries,
        wall_ns: elapsed.as_nanos().try_into()?,
        broadcasts_per_second: samples as f64 / elapsed.as_secs_f64(),
        p50_ns: percentile(&latencies, 50),
        p95_ns: percentile(&latencies, 95),
        p99_ns: percentile(&latencies, 99),
    };
    demo::quit_nodes(nodes)?;
    Ok(report)
}
