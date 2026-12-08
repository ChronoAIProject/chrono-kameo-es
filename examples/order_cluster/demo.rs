//! Launch three local peers and drive the node protocol available at the terminal.
use super::{leaderboard, owner, Members};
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

pub(super) fn run(uri: &str) -> StoreResult<()> {
    let nodes = start_local(uri)?;
    let id = format!("demo-{}", ObjectId::new());
    ship_and_recover(nodes, &id)
}

pub(super) fn run_leaderboard(uri: &str) -> StoreResult<()> {
    let nodes = start_local(uri)?;
    let season = format!("demo-{}", ObjectId::new());
    score_and_recover(nodes, &season)
}

pub(super) fn run_tournament(uri: &str) -> StoreResult<()> {
    tournament(start_local(uri)?, &format!("cup-{}", ObjectId::new()))
}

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
    let mut outcomes: Vec<_> = replies.iter().map(|reply| reply.result.as_str()).collect();
    outcomes.sort_unstable();
    require(
        outcomes == ["accepted revision=1", "already shipped", "already shipped"]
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
            reply.host == new_host
                && reply.result == "already shipped"
                && reply.actor != *actor
                && replacement
                    .as_ref()
                    .is_none_or(|prior| *prior == reply.actor),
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

pub(super) fn score_and_recover(mut nodes: Vec<(Node, Ready)>, season: &str) -> StoreResult<()> {
    play_qualifiers(&mut nodes, season)?;
    play_final_after_failover(&mut nodes, season)?;
    quit_nodes(nodes)
}

fn play_qualifiers(nodes: &mut [(Node, Ready)], season: &str) -> StoreResult<()> {
    let first = format!("score {season} g1 alice 7");
    for (node, _) in nodes.iter_mut() {
        node.send(&first)?;
    }
    let mut outcomes: Vec<_> = nodes
        .iter()
        .map(|(node, _)| node.line())
        .collect::<StoreResult<_>>()?;
    outcomes.sort_unstable();
    require(
        outcomes == ["score=duplicate", "score=duplicate", "score=recorded"],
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

pub(super) fn quit_nodes(mut nodes: Vec<(Node, Ready)>) -> StoreResult<()> {
    for (node, _) in &mut nodes {
        node.quit()?;
    }
    Ok(())
}

fn member_list(nodes: &[(Node, Ready)]) -> Members {
    nodes
        .iter()
        .map(|(node, ready)| (node.name.clone(), ready.peer))
        .collect()
}

fn crash_host(nodes: &mut Vec<(Node, Ready)>, host: &str) -> StoreResult<()> {
    let index = nodes
        .iter()
        .position(|(node, _)| node.name == host)
        .ok_or_else(|| format!("unknown host {host}"))?;
    let (mut stopped, _) = nodes.remove(index);
    stopped.crash()
}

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

    pub(super) fn line(&self) -> StoreResult<String> {
        let line = self.read_line()?;
        println!("{} > {line}", self.name);
        Ok(line)
    }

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
    pub(super) fn batch_reply(&self) -> StoreResult<String> {
        self.output
            .recv()
            .map_err(|error| format!("{}: waiting for batch: {error}", self.name))?
            .map_err(Into::into)
    }

    pub(super) fn send(&mut self, input: &str) -> StoreResult<()> {
        println!("{} < {input}", self.name);
        self.write_line(input)
    }

    fn write_line(&mut self, input: &str) -> StoreResult<()> {
        let stdin = self.child.stdin.as_mut().expect("stdin is piped");
        writeln!(stdin, "{input}")?;
        stdin.flush()?;
        Ok(())
    }

    pub(super) fn expect_quiet(&mut self, input: &str, expected: &str) -> StoreResult<()> {
        self.write_line(input)?;
        let line = self.read_line()?;
        self.check_reply(input, &line, expected)
    }

    pub(super) fn command(&mut self, input: &str) -> StoreResult<String> {
        self.send(input)?;
        self.line()
    }

    pub(super) fn expect(&mut self, input: &str, expected: &str) -> StoreResult<()> {
        let line = self.command(input)?;
        self.check_reply(input, &line, expected)
    }

    fn check_reply(&self, input: &str, line: &str, expected: &str) -> StoreResult<()> {
        require(line == expected, || {
            format!(
                "{}: {input:?} returned {line:?}, expected {expected:?}",
                self.name
            )
        })
    }

    pub(super) fn ship(&mut self, id: &str) -> StoreResult<Shipment> {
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
