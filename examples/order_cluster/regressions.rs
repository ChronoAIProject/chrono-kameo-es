#[path = "regressions/mongo_link.rs"]
mod mongo_link;

use chrono_kameo_es::StoreResult;
use mongo_link::MongoLink;
use mongodb::{bson::oid::ObjectId, Client};
use std::{
    env,
    io::{BufRead, BufReader, Write},
    net::TcpListener,
    process::{Child, Command, ExitStatus, Stdio},
    sync::mpsc::{self, Receiver, RecvTimeoutError},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

const TEST_NAME: &str = "regressions::cluster_faults";
const CHILD_NODE: &str = "CHRONO_ORDER_CLUSTER_TEST_NODE";
const CHILD_SEED: &str = "CHRONO_ORDER_CLUSTER_TEST_SEED";
const CHILD_URI: &str = "CHRONO_ORDER_CLUSTER_TEST_MONGO_URI";
const LISTEN: &str = "/ip4/127.0.0.1/tcp/0";
const DEADLINE: Duration = Duration::from_secs(45);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires TEST_MONGODB_URI"]
async fn cluster_faults() -> StoreResult<()> {
    if let Ok(name) = env::var(CHILD_NODE) {
        // libtest may leave the test name on the current output line.
        println!();
        let mut args = vec![name, LISTEN.into()];
        args.extend(env::var(CHILD_SEED));
        let result = super::run_node(&args, env::var(CHILD_URI)).await;
        if let Err(error) = &result {
            println!("startup-error={error}");
        }
        return result;
    }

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
    let (mut east, east_ready) = Node::start("east", link.uri(), None)?;
    let (mut west, west_ready) = Node::start("west", link.uri(), Some(&east_ready.address))?;
    reject_bad_seeds(link.uri(), &east_ready, &west_ready)?;

    let east_member = format!("east={}", east_ready.peer);
    let west_member = format!("west={}", west_ready.peer);
    east.expect(
        &format!("members {east_member} {west_member}"),
        "members updated",
    )?;
    west.expect(
        &format!("members {west_member} {east_member}"),
        "members updated",
    )?;
    east.expect("members nonsense", "error=expected name=peer-id")?;
    east.expect(
        &format!("members {east_member} west={}", east_ready.peer),
        "error=duplicate node name or peer ID",
    )?;
    east.expect(
        &format!("members {west_member}"),
        "error=members must include this node and its current peer ID",
    )?;
    for node in [&mut east, &mut west] {
        node.expect("owner 42", "owner=east")?;
        node.expect("owner 44", "owner=west")?;
    }

    let activated = east.ship("42")?;
    activated.check("activate", "east", "accepted revision=1")?;
    let found = west.ship("42")?;
    found.check("lookup", "east", "already shipped")?;
    require(found.actor == activated.actor, || {
        format!(
            "lookup changed the Actor ID from {} to {}",
            activated.actor, found.actor
        )
    })?;

    east.send("ship 44")?;
    west.send("ship 44")?;
    let left = Shipment::parse(east.line()?)?;
    let right = Shipment::parse(west.line()?)?;
    require(
        left.host == "west" && right.host == "west" && left.actor == right.actor,
        || format!("first-use commands did not share the selected Actor: {left:?}, {right:?}"),
    )?;
    one_shipment(&left, &right)?;
    west.expect("revision 44", "revision=1")?;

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
    one_shipment(&left, &right)?;
    west.expect("revision isolated", "revision=1")?;
    east.expect(
        &format!("members {east_member} {west_member}"),
        "members updated",
    )?;
    west.expect(
        &format!("members {west_member} {east_member}"),
        "members updated",
    )?;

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

    east.crash()?;
    west.expect("owner 42", "owner=east")?;
    let stale = west.command("ship 42")?;
    require(
        stale == "error=selected node east is unavailable"
            || stale.starts_with("error=dial failure")
            || stale.starts_with("error=connection closed")
            || stale.starts_with("error=timeout"),
        || format!("command to the crashed peer returned {stale:?}"),
    )?;
    west.expect(&format!("members {west_member}"), "members updated")?;
    west.expect("owner 42", "owner=west")?;
    let recovered = west.ship("42")?;
    recovered.check("activate", "west", "already shipped")?;
    require(recovered.actor != activated.actor, || {
        format!("recovery used the stopped Actor {}", recovered.actor)
    })?;
    west.expect("revision 42", "revision=1")?;
    west.quit()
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
        let mut probe = Node::spawn("probe", uri, Some(seed))?;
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

fn require(condition: bool, message: impl FnOnce() -> String) -> StoreResult<()> {
    condition.then_some(()).ok_or_else(|| message().into())
}

struct Ready {
    peer: String,
    address: String,
}

#[derive(Debug)]
struct Shipment {
    route: String,
    host: String,
    actor: String,
    result: String,
}

impl Shipment {
    fn parse(line: String) -> StoreResult<Self> {
        let Some((route, rest)) = line
            .strip_prefix("route=")
            .and_then(|s| s.split_once(" host="))
        else {
            return Err(format!("expected a shipment result, got {line:?}").into());
        };
        let (host, rest) = rest.split_once(" actor=").ok_or("missing shipment Actor")?;
        let (actor, result) = rest
            .rsplit_once(" result=")
            .ok_or("missing shipment outcome")?;
        Ok(Self {
            route: route.into(),
            host: host.into(),
            actor: actor.into(),
            result: result.into(),
        })
    }

    fn check(&self, route: &str, host: &str, result: &str) -> StoreResult<()> {
        require(
            self.route == route && self.host == host && self.result == result,
            || format!("expected route={route} host={host} result={result}, got {self:?}"),
        )
    }
}

fn one_shipment(left: &Shipment, right: &Shipment) -> StoreResult<()> {
    let mut outcomes = [left.result.as_str(), right.result.as_str()];
    outcomes.sort_unstable();
    require(
        outcomes == ["accepted revision=1", "already shipped"],
        || format!("expected one durable shipment: {left:?}, {right:?}"),
    )
}

struct Node {
    name: String,
    child: Child,
    output: Receiver<std::io::Result<String>>,
    reader: Option<JoinHandle<()>>,
}

impl Node {
    fn spawn(name: &str, uri: &str, seed: Option<&str>) -> StoreResult<Self> {
        let mut command = Command::new(env::current_exe()?);
        command
            .args(["--exact", TEST_NAME, "--ignored", "--nocapture"])
            .env(CHILD_NODE, name)
            .env(CHILD_URI, uri)
            .env_remove(CHILD_SEED)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped());
        if let Some(seed) = seed {
            command.env(CHILD_SEED, seed);
        }
        let mut child = command.spawn()?;
        let stdout = child.stdout.take().expect("stdout is piped");
        let (send, output) = mpsc::channel();
        let reader = thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                if send.send(line).is_err() {
                    break;
                }
            }
        });
        Ok(Self {
            name: name.into(),
            child,
            output,
            reader: Some(reader),
        })
    }

    fn start(name: &str, uri: &str, seed: Option<&str>) -> StoreResult<(Self, Ready)> {
        let node = Self::spawn(name, uri, seed)?;
        let line = node.line()?;
        let (peer, address) = line
            .strip_prefix(&format!("node={name} peer="))
            .and_then(|s| s.split_once(" listen="))
            .ok_or_else(|| format!("{name} did not become ready: {line:?}"))?;
        Ok((
            node,
            Ready {
                peer: peer.into(),
                address: address.into(),
            },
        ))
    }

    fn line(&self) -> StoreResult<String> {
        let deadline = Instant::now() + DEADLINE;
        loop {
            let line = self
                .output
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .map_err(|error| format!("{}: waiting for response: {error}", self.name))??;
            if !line.trim().is_empty()
                && !line.starts_with("running ")
                && line.trim() != format!("test {TEST_NAME} ...")
            {
                println!("{} > {line}", self.name);
                return Ok(line);
            }
        }
    }

    fn send(&mut self, input: &str) -> StoreResult<()> {
        println!("{} < {input}", self.name);
        let stdin = self.child.stdin.as_mut().expect("stdin is piped");
        writeln!(stdin, "{input}")?;
        stdin.flush()?;
        Ok(())
    }

    fn command(&mut self, input: &str) -> StoreResult<String> {
        self.send(input)?;
        self.line()
    }

    fn expect(&mut self, input: &str, expected: &str) -> StoreResult<()> {
        let line = self.command(input)?;
        require(line == expected, || {
            format!(
                "{}: {input:?} returned {line:?}, expected {expected:?}",
                self.name
            )
        })
    }

    fn ship(&mut self, id: &str) -> StoreResult<Shipment> {
        Shipment::parse(self.command(&format!("ship {id}"))?)
    }

    fn crash(&mut self) -> StoreResult<()> {
        println!("{} < hard kill", self.name);
        self.child.kill()?;
        let status = self.finish()?;
        require(!status.success(), || {
            format!("hard-killed {} exited with {status}", self.name)
        })
    }

    fn quit(&mut self) -> StoreResult<()> {
        self.send("quit")?;
        let status = self.finish()?;
        require(status.success(), || {
            format!("{} exited with {status}", self.name)
        })
    }

    fn finish(&mut self) -> StoreResult<ExitStatus> {
        let deadline = Instant::now() + DEADLINE;
        loop {
            match self
                .output
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            {
                Ok(line) => println!("{} > {}", self.name, line?),
                Err(RecvTimeoutError::Disconnected) => return Ok(self.child.wait()?),
                Err(RecvTimeoutError::Timeout) => {
                    return Err(format!("{} did not close stdout", self.name).into())
                }
            }
        }
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}
