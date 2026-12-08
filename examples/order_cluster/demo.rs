//! Launch three local peers and drive the node protocol available at the terminal.
use super::{owner, Members};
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
    let nodes = start_three(|name, seeds| {
        let mut command = Command::new(env::current_exe()?);
        command
            .args([name, LISTEN])
            .args(seeds)
            .env("MONGODB_URI", uri);
        Ok(command)
    })?;
    let id = format!("demo-{}", ObjectId::new());
    ship_and_recover(nodes, &id)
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
    let mut members = Members::new();
    for (node, ready) in nodes.iter() {
        command.push_str(&format!(" {}={}", node.name, ready.peer));
        members.insert(node.name.clone(), ready.peer);
    }
    for (node, _) in nodes {
        node.expect(&command, "members updated")?;
    }
    Ok(members)
}

pub(super) fn ship_and_recover(mut nodes: Vec<(Node, Ready)>, id: &str) -> StoreResult<()> {
    let members = nodes
        .iter()
        .map(|(node, ready)| (node.name.clone(), ready.peer))
        .collect();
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
    let owner_index = nodes
        .iter()
        .position(|(node, _)| node.name == host)
        .ok_or("unknown order host")?;
    let (mut stopped, _) = nodes.remove(owner_index);
    stopped.crash()?;

    let observer = &mut nodes[0].0;
    observer.expect(&format!("owner {id}"), &format!("owner={host}"))?;
    let stale = observer.command(&format!("ship {id}"))?;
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
    )?;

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
                println!("{} > {line}", self.name);
                return Ok(line);
            }
        }
    }

    pub(super) fn send(&mut self, input: &str) -> StoreResult<()> {
        println!("{} < {input}", self.name);
        let stdin = self.child.stdin.as_mut().expect("stdin is piped");
        writeln!(stdin, "{input}")?;
        stdin.flush()?;
        Ok(())
    }

    pub(super) fn command(&mut self, input: &str) -> StoreResult<String> {
        self.send(input)?;
        self.line()
    }

    pub(super) fn expect(&mut self, input: &str, expected: &str) -> StoreResult<()> {
        let line = self.command(input)?;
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
