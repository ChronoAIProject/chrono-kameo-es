//! Launch three local peers and drive the node protocol available at the terminal.
use super::{board_policy, leaderboard, owner, Members};
use chrono_kameo_es::StoreResult;
use mongodb::bson::oid::ObjectId;
use std::{
    env,
    io::{BufRead, BufReader, Write},
    process::{Child, Command, ExitStatus, Stdio},
    sync::mpsc::{self, Receiver, RecvTimeoutError},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

pub(super) const LISTEN: &str = "/ip4/127.0.0.1/tcp/0";
const DEADLINE: Duration = Duration::from_secs(45);

// verus-boundary 6e9da29e935692a7b47d3e0aebb3593fecfd4883f579549a32406db8be07571c Allocate a BSON demo ID and run the local process recovery scenario.
pub(super) fn run(uri: &str) -> StoreResult<()> {
    let nodes = start_local(uri)?;
    let id = format!("demo-{}", ObjectId::new());
    ship_and_recover(nodes, &id)
}

// verus-boundary 907df556223c0350574bbeb2840c1269c686612465dd126e95d5ad4ceee1ee2a Allocate a BSON season and launch the score recovery scenario.
pub(super) fn run_leaderboard(uri: &str) -> StoreResult<()> {
    let nodes = start_local(uri)?;
    let season = format!("demo-{}", ObjectId::new());
    score_and_recover(nodes, &season)
}

// verus-boundary 798dca3c64cd9ac0763b21b9ff874c3186631025a055f102b7a0c7f00666aecb Launch the three-process tournament using a new BSON ID.
pub(super) fn run_tournament(uri: &str) -> StoreResult<()> {
    tournament(start_local(uri)?, &format!("cup-{}", ObjectId::new()))
}

// verus-boundary 4c6b76012e6ac1ea815ffe4587de1ffa4bce9e3106bc12ddd7f8f226f3dd5250 Configure child executables, MongoDB environment and listen addresses.
pub(super) fn start_local(uri: &str) -> StoreResult<Vec<(Node, Ready)>> {
    start_three(|name, seeds| {
        let mut command = Command::new(env::current_exe()?);
        command
            .args([name, LISTEN])
            .args(seeds)
            .env("MONGODB_URI", uri);
        Ok(command)
    })
}

// verus-boundary 260225f7e0251fc7fe8267ee9170278026ad342ce97d51a0ed92b699af25e84e Start peers in order and pass each live listener address to later peers.
pub(super) fn start_three(
    launch: impl Fn(&str, &[String]) -> StoreResult<Command>,
) -> StoreResult<Vec<(Node, Ready)>> {
    let mut nodes = Vec::with_capacity(3);
    let mut seeds = Vec::new();
    for name in ["east", "west", "north"] {
        let (node, ready) = Node::start(name, launch(name, &seeds)?)?;
        // The survivors stay directly connected whichever owner exits.
        seeds.push(ready.address.clone());
        nodes.push((node, ready));
    }
    configure(&mut nodes)?;
    Ok(nodes)
}

// verus-boundary ed149d3b1c6a9d3ae75e272d65eec64abc5aba9538a7447fefe2e7b7970b38ee Broadcast the libp2p member frames and await each node acknowledgement.
pub(super) fn configure(nodes: &mut [(Node, Ready)]) -> StoreResult<Members> {
    let mut command = String::from("members");
    let members = member_list(nodes);
    for (name, peer) in &members {
        command.push_str(&format!(" {name}={peer}"));
    }
    for (node, _) in nodes {
        node.expect(&command, "members updated")?;
    }
    Ok(members)
}

// verus-boundary db711c694c99c2d119c9e4bb8bcf2283976e124c0bbdb6ec0fb6445ee2d70c2f Exercise process loss and validate real actor replies via one_commit and recovered_shipment.
pub(super) fn ship_and_recover(mut nodes: Vec<(Node, Ready)>, id: &str) -> StoreResult<()> {
    let members = member_list(&nodes);
    let (host, _) = owner(id, &members).ok_or("missing order host")?;
    for (node, _) in &mut nodes {
        node.expect(&format!("owner {id}"), &format!("owner={host}"))?;
    }
    for (node, _) in &mut nodes {
        node.send(&format!("ship {id}"))?;
    }
    let replies: Vec<_> = nodes
        .iter()
        .map(|(node, _)| Shipment::parse(node.line()?))
        .collect::<StoreResult<_>>()?;
    let actor = &replies[0].actor;
    let outcomes: Vec<_> = replies.iter().map(|reply| reply.result.as_str()).collect();
    require(
        board_policy::one_commit(&outcomes, "accepted revision=1", "already shipped")
            && replies.iter().all(|reply| {
                reply.host == host
                    && reply.actor == *actor
                    && matches!(reply.route.as_str(), "activate" | "lookup")
            }),
        || format!("three entries expected one shipment on the same Actor at {host}: {replies:?}"),
    )?;
    crash_host(&mut nodes, host)?;
    let observer = &mut nodes[0].0;
    observer.expect(&format!("owner {id}"), &format!("owner={host}"))?;
    expect_unavailable(observer, &format!("ship {id}"), host)?;

    let survivors = configure(&mut nodes)?;
    let (new_host, _) = owner(id, &survivors).ok_or("missing replacement host")?;
    let mut replacement = None;
    for (node, _) in &mut nodes {
        node.expect(&format!("owner {id}"), &format!("owner={new_host}"))?;
        let reply = node.ship(id)?;
        require(
            board_policy::recovered_shipment(
                new_host,
                actor,
                replacement.as_deref(),
                &reply.host,
                &reply.actor,
                &reply.result,
            ),
            || format!("recovery on {new_host} did not reuse the replacement Actor: {reply:?}"),
        )?;
        replacement = Some(reply.actor);
        node.expect(&format!("revision {id}"), "revision=1")?;
    }
    for (node, _) in &mut nodes {
        node.quit()?;
    }
    Ok(())
}

// verus-boundary 170e1adf77d15831e2d43598c254e4655815cb0f11d82be9a49bda880e70573b Sequence the qualifier and failover exchanges before child shutdown.
pub(super) fn score_and_recover(mut nodes: Vec<(Node, Ready)>, season: &str) -> StoreResult<()> {
    play_qualifiers(&mut nodes, season)?;
    play_final_after_failover(&mut nodes, season)?;
    quit_nodes(nodes)
}

// verus-boundary 7b7cf12eb217217eebe71281681096cbbf5b261e5f6803a0e697ace81ee1a63c Send concurrent score frames, validate via one_commit and inspect JSON rankings.
fn play_qualifiers(nodes: &mut [(Node, Ready)], season: &str) -> StoreResult<()> {
    let first = format!("score {season} g1 alice 7");
    for (node, _) in nodes.iter_mut() {
        node.send(&first)?;
    }
    let outcomes: Vec<_> = nodes
        .iter()
        .map(|(node, _)| node.line())
        .collect::<StoreResult<_>>()?;
    require(
        board_policy::one_commit(
            &outcomes.iter().map(String::as_str).collect::<Vec<_>>(),
            "score=recorded",
            "score=duplicate",
        ),
        || format!("expected one recorded result and two duplicates, received {outcomes:?}"),
    )?;

    for ((node, _), score) in nodes
        .iter_mut()
        .zip(["g2 alice 5", "g3 bob 10", "g4 cara 10"])
    {
        node.expect(&format!("score {season} {score}"), "score=recorded")?;
    }
    nodes[0].0.expect(
        &format!("score {season} g1 alice 8"),
        "error=conflicting result",
    )?;
    for (node, _) in nodes.iter_mut() {
        node.expect(
            &format!("top {season} 2"),
            r#"top=[["alice",12],["bob",10]]"#,
        )?;
    }

    Ok(())
}

// verus-boundary af3a1585f1e0bcf7bf0abf3653d5b4657bf4415c719ffc334e7ce18bc586903e Kill the score host and check survivor replies after membership changes.
fn play_final_after_failover(nodes: &mut Vec<(Node, Ready)>, season: &str) -> StoreResult<()> {
    let first = format!("score {season} g1 alice 7");
    let key = leaderboard::stream_name(season, "g1");
    let members = member_list(nodes);
    let (host, _) = owner(&key, &members).ok_or("missing score host")?;
    crash_host(nodes, host)?;
    expect_unavailable(&mut nodes[0].0, &first, host)?;
    configure(nodes)?;

    for (node, _) in nodes.iter_mut() {
        node.expect(&first, "score=duplicate")?;
        node.expect(
            &format!("top {season} 3"),
            r#"top=[["alice",12],["bob",10],["cara",10]]"#,
        )?;
    }
    nodes[0]
        .0
        .expect(&format!("rebuild {season}"), "rebuilt=4")?;
    nodes[1]
        .0
        .expect(&format!("score {season} g5 cara 3"), "score=recorded")?;
    for (node, _) in nodes.iter_mut() {
        node.expect(
            &format!("top {season} 3"),
            r#"top=[["cara",13],["alice",12],["bob",10]]"#,
        )?;
    }
    Ok(())
}

// verus-boundary 28a7395cc2f9b2d52e0d8fa326afcc5a23d2118fcd05f47a2fe2d65edb8c27f3 Drive settings races, viewer sessions and durable counters across live child pipes.
pub(super) fn tournament(mut nodes: Vec<(Node, Ready)>, season: &str) -> StoreResult<()> {
    println!("Season {season}: publish two places using a versioned MongoDB document.");
    nodes[0]
        .0
        .expect(&format!("set-board {season} 0 2"), "settings=1")?;
    nodes[1].0.expect(
        &format!("set-board {season} 0 3"),
        "error=settings version conflict",
    )?;

    println!("Each terminal owns its viewing session. Follow the season on each node.");
    let follow = format!("follow {season}");
    let following = format!("following={season}");
    nodes[0].0.expect(&follow, &following)?;
    nodes[1]
        .0
        .expect("board", "error=follow a season on this node first")?;
    for (node, _) in &mut nodes[1..] {
        node.expect(&follow, &following)?;
    }

    println!("Qualifiers: commit official results, then read their shared projection.");
    play_qualifiers(&mut nodes, season)?;
    for (node, _) in &mut nodes {
        node.expect(
            "board",
            r#"board=[["alice",12],["bob",10]] settings=1 view=queued"#,
        )?;
        node.expect("flush-views", "views flushed")?;
    }
    let writers: Vec<_> = nodes.iter().map(|(_, ready)| ready.peer).collect();
    for writer in &writers {
        nodes[1]
            .0
            .expect(&format!("views {writer}"), "committed views=1")?;
    }

    println!("Final: change the public board to one place, then stop the first result's host.");
    let update = format!("set-board {season} 1 1");
    nodes[1].0.send(&update)?;
    nodes[2].0.send(&update)?;
    let mut replies = [nodes[1].0.line()?, nodes[2].0.line()?];
    replies.sort_unstable();
    require(
        replies == ["error=settings version conflict", "settings=2"],
        || format!("expected exactly one settings update, got {replies:?}"),
    )?;
    nodes[2]
        .0
        .expect(&format!("settings {season}"), "settings=2 places=1")?;
    play_final_after_failover(&mut nodes, season)?;
    for (node, _) in &mut nodes {
        node.expect("board", r#"board=[["cara",13]] settings=2 view=queued"#)?;
        node.expect("flush-views", "views flushed")?;
    }
    for writer in writers {
        let live = nodes.iter().any(|(_, ready)| ready.peer == writer);
        nodes[0].0.expect(
            &format!("views {writer}"),
            if live {
                "committed views=2"
            } else {
                "committed views=1"
            },
        )?;
    }
    quit_nodes(nodes)
}

// verus-boundary da85049a6d0c39ab15bbb0f8d277a0fe223c9a1d1657f807783e41182e000289 Request shutdown and join each child process.
pub(super) fn quit_nodes(mut nodes: Vec<(Node, Ready)>) -> StoreResult<()> {
    for (node, _) in &mut nodes {
        node.quit()?;
    }
    Ok(())
}

// verus-boundary c3ceba743f1ba109316a919b606bcaa39add1cdf2e0018e13751287b42b51cce Collect actual libp2p identifiers from child readiness frames.
fn member_list(nodes: &[(Node, Ready)]) -> Members {
    nodes
        .iter()
        .map(|(node, ready)| (node.name.clone(), ready.peer))
        .collect()
}

// verus-boundary 5153b3f9066f40901b9a7ae74a745599cf1bc2d4b195acb46cdae64bbc158a47 Locate the named process handle and wait for its forced exit.
fn crash_host(nodes: &mut Vec<(Node, Ready)>, host: &str) -> StoreResult<()> {
    let index = nodes
        .iter()
        .position(|(node, _)| node.name == host)
        .ok_or_else(|| format!("unknown host {host}"))?;
    let (mut stopped, _) = nodes.remove(index);
    stopped.crash()
}

// verus-boundary 1c991dcccaf86b59bc9250193421688d9d0e849876d0ee63623ca19c195eca60 Match the terminal protocol's libp2p error frames after host loss.
fn expect_unavailable(observer: &mut Node, command: &str, host: &str) -> StoreResult<()> {
    let stale = observer.command(command)?;
    require(
        stale == format!("error=selected node {host} is unavailable")
            || [
                "error=dial failure",
                "error=connection closed",
                "error=timeout",
            ]
            .iter()
            .any(|prefix| stale.starts_with(prefix)),
        || format!("command to stopped host {host} returned {stale:?}"),
    )
}

// verus-boundary 632d02887dcb96e72f0bba914bcdb692163d4e2c75bb20969f29ffb9208473c5 Convert a failed process observation into a lazy diagnostic and boxed StoreResult error.
pub(super) fn require(condition: bool, message: impl FnOnce() -> String) -> StoreResult<()> {
    condition.then_some(()).ok_or_else(|| message().into())
}

pub(super) struct Ready {
    pub peer: libp2p::PeerId,
    pub address: String,
}

#[derive(Debug)]
pub(super) struct Shipment {
    pub route: String,
    pub host: String,
    pub actor: String,
    pub result: String,
}

impl Shipment {
    // verus-boundary 8a42ad8e18348fa985e80c230cb8944cd2cc4e6f3a8ba863b86aa3eac0a59c30 Decode the textual shipment frame including Kameo's debug actor identity.
    pub(super) fn parse(line: String) -> StoreResult<Self> {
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

    #[cfg(test)]
    pub(super) fn check(&self, route: &str, host: &str, result: &str) -> StoreResult<()> {
        require(
            self.route == route && self.host == host && self.result == result,
            || format!("expected route={route} host={host} result={result}, got {self:?}"),
        )
    }
}

pub(super) struct Node {
    name: String,
    child: Child,
    output: Receiver<std::io::Result<String>>,
    reader: Option<JoinHandle<()>>,
}

impl Node {
    // verus-boundary c5ce4825659d2417b9a066be831960258ded27093f572e6a78f6e0db19dbdff9 Spawn a subprocess and forward stdout through a reader thread.
    pub(super) fn spawn(name: &str, mut command: Command) -> StoreResult<Self> {
        command.stdin(Stdio::piped()).stdout(Stdio::piped());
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

    // verus-boundary 238609dbe7079498f784736fa8d771a61a8f28e2b41847e454ef853fdac19b6b Consume the child readiness frame and decode the libp2p peer address.
    fn start(name: &str, command: Command) -> StoreResult<(Self, Ready)> {
        let node = Self::spawn(name, command)?;
        let line = node.line()?;
        let (peer, address) = line
            .strip_prefix(&format!("node={name} peer="))
            .and_then(|s| s.split_once(" listen="))
            .ok_or_else(|| format!("{name} did not become ready: {line:?}"))?;
        println!("ready name={name} pid={} peer={peer}", node.child.id());
        Ok((
            node,
            Ready {
                peer: peer.parse()?,
                address: address.into(),
            },
        ))
    }

    // verus-boundary e98ad9fa7e6a610992f5ee6a8d827b889dec725a3d28779442f8a6d0a6e2357e Read and log one response from a named process.
    pub(super) fn line(&self) -> StoreResult<String> {
        let line = self.read_line()?;
        println!("{} > {line}", self.name);
        Ok(line)
    }

    // verus-boundary 8c6963fa6a7573d9ca6d50f48dbe081f9919d43d3e1620409c7bf42b063f5e19 Await channel frames under the process deadline and skip test runner output.
    fn read_line(&self) -> StoreResult<String> {
        let deadline = Instant::now() + DEADLINE;
        loop {
            let line = self
                .output
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .map_err(|error| format!("{}: waiting for response: {error}", self.name))??;
            #[cfg(test)]
            if line.starts_with("running ")
                || line.trim() == format!("test {} ...", super::regressions::TEST_NAME)
            {
                continue;
            }
            if !line.trim().is_empty() {
                return Ok(line);
            }
        }
    }

    /// A benchmark batch can take minutes. Its worker reports one completion
    /// line or closes the pipe on exit. Keep individual samples off the console.
    // verus-boundary d8001ea3df800aca99150552dfb874380138e1f2815161cda19e32b3e2d2d6a1 Block on the benchmark worker completion channel.
    pub(super) fn batch_reply(&self) -> StoreResult<String> {
        self.output
            .recv()
            .map_err(|error| format!("{}: waiting for batch: {error}", self.name))?
            .map_err(Into::into)
    }

    // verus-boundary 1499c223c99ef57a82323429b47f0e6c59c7ab55c54d86c814978d7f388adaff Log the command and send a frame to the child pipe.
    pub(super) fn send(&mut self, input: &str) -> StoreResult<()> {
        println!("{} < {input}", self.name);
        self.write_line(input)
    }

    // verus-boundary f3d1b7e6eba301478fc1d085fa3f2ed4bf6f36267ff38bcb48eb93d8cd618b70 Write and flush a newline-delimited command through child stdin.
    fn write_line(&mut self, input: &str) -> StoreResult<()> {
        let stdin = self.child.stdin.as_mut().expect("stdin is piped");
        writeln!(stdin, "{input}")?;
        stdin.flush()?;
        Ok(())
    }

    // verus-boundary 9b11e0b765775c012721b7be398a28314524cc4b5e372667cbf4ee2be3c3a90d Exchange an unlogged latency sample through the process pipes.
    pub(super) fn expect_quiet(&mut self, input: &str, expected: &str) -> StoreResult<()> {
        self.write_line(input)?;
        let line = self.read_line()?;
        self.check_reply(input, &line, expected)
    }

    // verus-boundary 2cf02a6316abab1c89abab645f67529cfde595907d7ac4ce439bf8a68cc98c0a Perform a logged terminal request and response.
    pub(super) fn command(&mut self, input: &str) -> StoreResult<String> {
        self.send(input)?;
        self.line()
    }

    // verus-boundary 8f66937e5d5f141394e4877745e41fa7ff65424dfe0371cfa7100cf83ebf2c79 Check a live subprocess command against its expected reply.
    pub(super) fn expect(&mut self, input: &str, expected: &str) -> StoreResult<()> {
        let line = self.command(input)?;
        self.check_reply(input, &line, expected)
    }

    // verus-boundary 4074bbca5b9431c51d39c05da3cd345de5a49ce87ed9c1af390db836160f52f5 Compare wire text and report the process, command and unexpected frame.
    fn check_reply(&self, input: &str, line: &str, expected: &str) -> StoreResult<()> {
        require(line == expected, || {
            format!(
                "{}: {input:?} returned {line:?}, expected {expected:?}",
                self.name
            )
        })
    }

    // verus-boundary 4f4fd13ae98d860271fe7b0964dce299043629f11a1629b61b22a836a2247e7d Exchange the ship frame and decode its Kameo reply.
    pub(super) fn ship(&mut self, id: &str) -> StoreResult<Shipment> {
        Shipment::parse(self.command(&format!("ship {id}"))?)
    }

    // verus-boundary f63ab6f2536abc512ea7a5f5f8e253c378b5de3480f73de81b5eb8f4fd6ace90 Kill the OS child, drain its output and check the exit status.
    fn crash(&mut self) -> StoreResult<()> {
        println!("{} < hard kill", self.name);
        self.child.kill()?;
        let status = self.finish()?;
        require(!status.success(), || {
            format!("hard-killed {} exited with {status}", self.name)
        })
    }

    // verus-boundary 8e6bc626c9dbd7f358359b69f26528d464aea3def8c8c9f55c494f31e4836f84 Send the shutdown frame and check the process exit status.
    fn quit(&mut self) -> StoreResult<()> {
        self.send("quit")?;
        let status = self.finish()?;
        require(status.success(), || {
            format!("{} exited with {status}", self.name)
        })
    }

    // verus-boundary 54b1ed7eff35bd2e028fe2c785fe93de49ec728549bbd524b57a022781cffcf7 Drain the stdout channel and wait for the OS exit status or report timeout.
    pub(super) fn finish(&mut self) -> StoreResult<ExitStatus> {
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
    // verus-boundary 4970584b71143a360e7332546ca70a72d2df676b5d21eae379e045f44c17736d Reap any remaining process and join its reader thread.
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
