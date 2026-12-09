#[path = "regressions/mongo_link.rs"]
mod mongo_link;

use super::demo::{self, require, Node, Ready, Shipment};
use chrono_kameo_es::StoreResult;
use mongo_link::MongoLink;
use mongodb::{bson::oid::ObjectId, Client};
use std::{env, net::TcpListener, process::Command};

pub(super) const TEST_NAME: &str = "regressions::cluster_faults";
const CHILD_ARGS: &str = "CHRONO_ORDER_CLUSTER_TEST_ARGS";
const CHILD_URI: &str = "CHRONO_ORDER_CLUSTER_TEST_MONGO_URI";

fn child_command(name: &str, uri: &str, seeds: &[String]) -> StoreResult<Command> {
    let mut args = vec![name.to_owned(), demo::LISTEN.to_owned()];
    args.extend_from_slice(seeds);
    let mut command = Command::new(env::current_exe()?);
    command
        .args(["--exact", TEST_NAME, "--ignored", "--nocapture"])
        .env(CHILD_ARGS, serde_json::to_string(&args)?)
        .env(CHILD_URI, uri);
    Ok(command)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires TEST_MONGODB_URI"]
async fn cluster_faults() -> StoreResult<()> {
    if let Ok(args) = env::var(CHILD_ARGS) {
        // libtest may leave the test name on the current output line.
        println!();
        let args: Vec<String> = serde_json::from_str(&args)?;
        let result = super::run_node(&args, &env::var(CHILD_URI)?).await;
        if let Err(error) = &result {
            println!("startup-error={error}");
        }
        return result;
    }

    with_mongo(exercise).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires TEST_MONGODB_URI"]
async fn leaderboard_survives_score_host_exit() -> StoreResult<()> {
    with_mongo(async |link| {
        let mut nodes = demo::start_three(|name, seeds| child_command(name, link.uri(), seeds))?;
        // Exceed libp2p's default 10 s idle interval, as a human at the terminal can.
        // West's first request must still reach east without another call warming the route.
        tokio::time::sleep(std::time::Duration::from_secs(15)).await;
        nodes[1]
            .0
            .expect("score idle-check g2 alice 7", "score=recorded")?;
        demo::score_and_recover(nodes, "playoffs")
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires TEST_MONGODB_URI"]
async fn tournament_serves_one_public_board_across_three_nodes() -> StoreResult<()> {
    with_mongo(async |link| {
        let nodes = demo::start_three(|name, seeds| child_command(name, link.uri(), seeds))?;
        demo::tournament(nodes, "cup")
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires TEST_MONGODB_URI"]
async fn benchmark_checks_concurrent_scores_duplicates_and_reads() -> StoreResult<()> {
    use super::benchmark;
    with_mongo(async |link| {
        let nodes = demo::start_three(|name, seeds| child_command(name, link.uri(), seeds))?;
        let load = benchmark::Load::parse(&["37".into(), "8".into(), "2".into()])?;
        let report = serde_json::to_value(benchmark::measure(nodes, "bench-ci", load)?)?;
        let phases = report["phases"]
            .as_array()
            .ok_or("missing benchmark phases")?;
        assert_eq!(phases.len(), 3);
        for (phase, (name, count)) in
            phases
                .iter()
                .zip([("ingest", 37), ("duplicate", 8), ("top", 8)])
        {
            assert_eq!(phase["phase"], name);
            assert_eq!(phase["samples"], count);
            assert!(phase["wall_ns"].as_u64().unwrap() > 0);
        }
        assert_eq!(report["final_ranking"].as_array().unwrap().len(), 32);
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires TEST_MONGODB_URI and TEST_REDIS_URL"]
async fn realtime_delivers_to_both_subscribers_and_expires_presence() -> StoreResult<()> {
    let redis = env::var("TEST_REDIS_URL")?;
    with_mongo(async |link| {
        let nodes = demo::start_three(|name, seeds| {
            let mut command = child_command(name, link.uri(), seeds)?;
            command.env("REDIS_URL", &redis);
            Ok(command)
        })?;
        let season = format!("live-{}", ObjectId::new());
        let report = serde_json::to_value(super::live_demo::exercise(nodes, &season, 8)?)?;
        assert_eq!(report["broadcasts"], 8);
        assert_eq!(report["deliveries"], 16);
        assert!(report["wall_ns"].as_u64().unwrap() > 0);
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires TEST_MONGODB_URI"]
async fn unavailable_redis_still_allows_durable_scores_and_rankings() -> StoreResult<()> {
    with_mongo(async |link| {
        let mut nodes = demo::start_three(|name, seeds| {
            let mut command = child_command(name, link.uri(), seeds)?;
            // TCP port zero has no listener, so every node sees a connection failure.
            command.env("REDIS_URL", "redis://127.0.0.1:0/");
            Ok(command)
        })?;
        for (input, index) in [
            ("live isolated", 0),
            ("set-live isolated paused", 1),
            ("pins sam", 2),
            ("notice isolated hello", 0),
            ("subscribe isolated", 1),
            ("heartbeat isolated viewer 1000", 2),
        ] {
            let response = nodes[index].0.command(input)?;
            require(response.starts_with("error="), || {
                format!("unavailable Redis returned {response:?} for {input}")
            })?;
        }
        nodes[1]
            .0
            .expect("score isolated game alice 7", "score=recorded")?;
        nodes[0]
            .0
            .expect("score isolated game alice 7", "score=duplicate")?;
        nodes[2]
            .0
            .expect("top isolated 1", r#"top=[["alice",7]]"#)?;
        let reader = &mut nodes[2].0;
        reader.expect("follow isolated", "following=isolated")?;
        require(
            reader.command("bookmark sam")?.starts_with("error="),
            || "saved without Redis acknowledgement".into(),
        )?;
        reader.expect(
            "card game",
            r#"card={"player":"alice","points":7} source=mongo"#,
        )?;
        demo::quit_nodes(nodes)
    })
    .await
}

async fn with_mongo(exercise: impl AsyncFnOnce(&MongoLink) -> StoreResult<()>) -> StoreResult<()> {
    let uri = env::var("TEST_MONGODB_URI")?;
    let database = format!("test_order_cluster_{}", ObjectId::new());
    let client = Client::with_uri_str(&uri).await?;
    let link = MongoLink::start(&uri, &database).await?;
    let result = exercise(&link).await;
    let shutdown = link.shutdown().await;
    let cleanup = client.database(&database).drop().await;
    result?;
    shutdown?;
    cleanup?;
    Ok(())
}

async fn exercise(link: &MongoLink) -> StoreResult<()> {
    let mut nodes = demo::start_three(|name, seeds| child_command(name, link.uri(), seeds))?;
    let [(east, east_ready), (west, west_ready), (north, _)] = nodes.as_mut_slice() else {
        return Err("expected east, west and north".into());
    };
    reject_bad_seeds(link.uri(), east_ready, west_ready)?;
    let east_member = format!("east={}", east_ready.peer);
    let west_member = format!("west={}", west_ready.peer);
    east.expect("members nonsense", "error=expected name=peer-id")?;
    east.expect(
        &format!("members {east_member} west={}", east_ready.peer),
        "error=duplicate node name or peer ID",
    )?;
    east.expect(
        &format!("members {west_member}"),
        "error=members must include this node and its current peer ID",
    )?;
    let activated = north.ship("42")?;
    activated.check("activate", "north", "accepted revision=1")?;
    let found = west.ship("42")?;
    found.check("lookup", "north", "already shipped")?;
    assert_eq!(found.actor, activated.actor);

    east.expect(&format!("members {east_member}"), "members updated")?;
    west.expect(&format!("members {west_member}"), "members updated")?;
    east.expect("owner isolated", "owner=east")?;
    west.expect("owner isolated", "owner=west")?;
    east.send("ship isolated")?;
    west.send("ship isolated")?;
    let left = Shipment::parse(east.line()?)?;
    let right = Shipment::parse(west.line()?)?;
    require(
        left.host == "east" && right.host == "west" && left.actor != right.actor,
        || format!("separate views did not activate distinct Actors: {left:?}, {right:?}"),
    )?;
    let mut outcomes = [left.result.as_str(), right.result.as_str()];
    outcomes.sort_unstable();
    assert_eq!(outcomes, ["accepted revision=1", "already shipped"]);
    west.expect("revision isolated", "revision=1")?;
    demo::configure(&mut nodes)?;
    let [(east, _), (west, _), _] = nodes.as_mut_slice() else {
        unreachable!()
    };
    west.expect("revision outage", "revision=0")?;
    link.set_online(false).await?;
    let outage = west.command("ship outage")?;
    require(
        outage.starts_with("error=") && outage.to_ascii_lowercase().contains("server selection"),
        || format!("disconnected MongoDB returned {outage:?}"),
    )?;
    link.set_online(true).await?;
    west.expect("revision outage", "revision=0")?;
    let resumed = west.ship("outage")?;
    require(resumed.result == "accepted revision=1", || {
        format!("recovered write: {resumed:?}")
    })?;
    let repeated = east.ship("outage")?;
    require(repeated.result == "already shipped", || {
        format!("repeated write: {repeated:?}")
    })?;
    west.expect("revision outage", "revision=1")?;

    // The seed owns this order. Its exit must leave the other two connected.
    demo::ship_and_recover(nodes, "seed-1")
}

fn reject_bad_seeds(uri: &str, east: &Ready, west: &Ready) -> StoreResult<()> {
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    let unavailable = format!(
        "/ip4/127.0.0.1/tcp/{}/p2p/{}",
        listener.local_addr()?.port(),
        east.peer
    );
    let (address, _) = east
        .address
        .rsplit_once("/p2p/")
        .ok_or("missing seed peer ID")?;
    for (seed, error) in [
        (unavailable.as_str(), "seed"),
        (
            &format!("{address}/p2p/{}", west.peer),
            "Unexpected peer ID",
        ),
        (address, "seed address must end in /p2p/<peer-id>"),
    ] {
        let mut probe = Node::spawn("probe", child_command("probe", uri, &[seed.to_owned()])?)?;
        let line = probe.line()?;
        require(
            line.starts_with("startup-error=") && line.contains(error),
            || format!("seed {seed} returned {line:?}"),
        )?;
        let status = probe.finish()?;
        require(!status.success(), || {
            format!("seed {seed} exited with {status}")
        })?;
    }
    Ok(())
}
