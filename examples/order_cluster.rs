//! Run the three-peer activation and recovery demo against a shared MongoDB journal.
#[path = "order_cluster/bench_worker.rs"]
mod bench_worker;
#[path = "order_cluster/benchmark.rs"]
mod benchmark;
#[path = "order_cluster/board_policy.rs"]
mod board_policy;
#[path = "order_cluster/broadcast.rs"]
mod broadcast;
#[path = "order_cluster/cards.rs"]
mod cards;
#[path = "order_cluster/demo.rs"]
mod demo;
#[path = "order_cluster/leaderboard.rs"]
mod leaderboard;
#[path = "order_cluster/lease_policy.rs"]
mod lease_policy;
#[path = "order_cluster/live_demo.rs"]
mod live_demo;
#[path = "order_cluster/live_policy.rs"]
mod live_policy;
#[path = "support/order.rs"]
mod model;
#[path = "order_cluster/network.rs"]
mod network;
#[path = "order_cluster/presence.rs"]
mod presence;
#[path = "order_cluster/ranking_policy.rs"]
mod ranking_policy;
#[path = "order_cluster/realtime.rs"]
mod realtime;
#[path = "order_cluster/tournament.rs"]
mod tournament;

#[path = "order_cluster/venue.rs"]
mod venue;
#[path = "order_cluster/watchlist.rs"]
mod watchlist;
#[path = "order_cluster/watchlist_policy.rs"]
mod watchlist_policy;

use board_policy::{host_name, order_name, valid_name};
use chrono_kameo_es::{CommandError, Entity, Journal, StoreResult};
use futures::TryStreamExt;
use kameo::{
    error::{ActorStopReason, RemoteSendError},
    prelude::*,
};
use libp2p::PeerId;
use model::Order;
use mongodb::{
    bson::Document,
    options::{
        Acknowledgment, CollectionOptions, ReadConcern, ReadPreference, SelectionCriteria,
        WriteConcern,
    },
    Client, Collection, Database,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    convert::Infallible,
    io::{self, BufRead, Write},
    time::Duration,
};
use tournament::{View, Viewer};

#[derive(Actor, RemoteActor)]
struct OrderActor(Entity<Order>);

#[derive(Serialize, Deserialize)]
struct Ship;

#[remote_message]
impl Message<Ship> for OrderActor {
    type Reply = Result<i64, String>;

    // verus-boundary 7734ffad8caaade553cd2d69e29c9474b8228de96e91559bf8a5035c4954427d Remote Kameo Ship awaits Entity::execute and serializes the Order::ship result.
    async fn handle(&mut self, _: Ship, _: &mut Context<Self, Self::Reply>) -> Self::Reply {
        self.0
            .execute(Order::ship)
            .await
            .map_err(|error| match error {
                CommandError::Rejected(reason) => reason.to_owned(),
                CommandError::Unavailable(error) => error.to_string(),
            })
    }
}

#[derive(RemoteActor)]
struct OrderHost {
    database: Database,
    orders: HashMap<String, ActorRef<OrderActor>>,
}

impl Actor for OrderHost {
    type Args = Self;
    type Error = Infallible;

    // verus-boundary 95b0ed7d33341782442036c2a6eca2748afd0353f49b4b69c9027797c05a945c Kameo Actor startup callback transfers its host and mailbox reference.
    async fn on_start(host: Self, _: ActorRef<Self>) -> Result<Self, Self::Error> {
        Ok(host)
    }

    // verus-boundary 5e36010dae778732f49e36318333096b5dcf0f11455f69b626f037b3471f8eb3 Kameo shutdown awaits retirement of registered actors.
    async fn on_stop(
        &mut self,
        _: WeakActorRef<Self>,
        _: ActorStopReason,
    ) -> Result<(), Self::Error> {
        for actor in self.orders.values() {
            let _ = actor.stop_gracefully().await;
            let _ = actor.wait_for_shutdown_result().await;
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct Activate(String);

#[remote_message]
impl Message<Activate> for OrderHost {
    type Reply = Result<RemoteActorRef<OrderActor>, String>;

    // verus-boundary 0488e9801cf3a5652807b661c9414bc7516597f3b5f7b6ef58d44fae7dbd68a4 Route Kameo references via activation and await registry publication or teardown.
    async fn handle(
        &mut self,
        Activate(id): Activate,
        _: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        // The host mailbox serializes activation. Lookup can miss while registration propagates.
        let cached = self.orders.get(&id).map(|actor| (actor, actor.is_alive()));
        match board_policy::activation(cached) {
            board_policy::Activation::Reuse(actor) => return Ok(actor.into_remote_ref().await),
            board_policy::Activation::AwaitRetirement(actor) => {
                // Let the old actor remove its registry entry before reusing the name.
                let _ = actor.wait_for_shutdown_result().await;
            }
            board_policy::Activation::Spawn => {}
        }
        let journal = journal(&self.database, &id).map_err(|error| error.to_string())?;
        let actor = OrderActor::spawn(OrderActor(Entity::open(journal, false)));
        if let Err(error) = actor.register(order_name(&id)).await {
            let _ = actor.stop_gracefully().await;
            let _ = actor.wait_for_shutdown_result().await;
            return Err(error.to_string());
        }
        let remote = actor.into_remote_ref().await;
        self.orders.insert(id, actor);
        Ok(remote)
    }
}

#[derive(Serialize, Deserialize)]
struct Score {
    season: String,
    result: String,
    player: String,
    points: i32,
}

#[remote_message]
impl Message<Score> for OrderHost {
    type Reply = Result<String, String>;

    // verus-boundary d66127ec265e5d726027f4e76a24e957198e2abeccfada01f016ffb75e2d4820 Remote Score delegates to the MongoDB leaderboard and converts wire errors.
    async fn handle(&mut self, score: Score, _: &mut Context<Self, Self::Reply>) -> Self::Reply {
        leaderboard::score(
            &self.database,
            &score.season,
            &score.result,
            &score.player,
            score.points,
        )
        .await
        .map(str::to_owned)
        .map_err(|error| error.to_string())
    }
}

// verus-boundary 51b75f3497d20cec62cd631b54aacb6d710d8e48ecadf7c5faa05dc18c5a6fd6 Configure the driver's majority concern, journal and primary selection.
fn collection(db: &Database, name: &str) -> Collection<Document> {
    let options = CollectionOptions::builder()
        .write_concern(
            WriteConcern::builder()
                .w(Acknowledgment::Majority)
                .journal(true)
                .w_timeout(Duration::from_secs(4))
                .build(),
        )
        .read_concern(ReadConcern::majority())
        .selection_criteria(SelectionCriteria::ReadPreference(ReadPreference::Primary))
        .build();
    db.collection_with_options(name, options)
}

// verus-boundary 6328e568abf36bb30998cef8b9556ea3cb95d980322b09aa3dc702ab185df935 Open the MongoDB journal using the verified order_name.
fn journal(database: &Database, id: &str) -> StoreResult<Journal> {
    Journal::mongo(database, &order_name(id))
}

type Members = BTreeMap<String, PeerId>;

// verus-boundary 5b50725f4d789a41da99d0aff93535866aa832a42a93d10c281570a2620317c2 Compute SHA-256 over wire identifiers and feed big-endian words to Owners::consider.
fn owner<'a>(id: &str, members: &'a Members) -> Option<(&'a str, PeerId)> {
    // Membership is ordered by stable node name. A tied digest selects the last name.
    let mut owners = board_policy::owners();
    for (name, peer) in members {
        let digest: [u8; 32] = Sha256::new()
            .chain_update(id)
            .chain_update([0])
            .chain_update(name.as_bytes())
            .finalize()
            .into();
        let (high, low) = digest.split_at(16);
        owners.consider(
            (name.as_str(), *peer),
            (
                u128::from_be_bytes(high.try_into().expect("16-byte high word")),
                u128::from_be_bytes(low.try_into().expect("16-byte low word")),
            ),
        );
    }
    owners.selected()
}

// verus-boundary f83b7e1aeb0cce13db3fcbd8f1f4d028aa5118b85338c619cbdec896c60e6064 Decode libp2p peer IDs, checking membership via add_member and named_member.
fn parse_members(entries: &[&str], local: (&str, PeerId)) -> StoreResult<Members> {
    let mut members = Members::new();
    for entry in entries {
        let (name, peer) = entry.split_once('=').ok_or("expected name=peer-id")?;
        if !valid_name(name) {
            return Err("invalid node name".into());
        }
        let peer = peer.parse()?;
        if !board_policy::add_member(&mut members, name.to_owned(), peer) {
            return Err("duplicate node name or peer ID".into());
        }
    }
    if !board_policy::named_member(&members, &local.0.to_owned(), &local.1) {
        return Err("members must include this node and its current peer ID".into());
    }
    Ok(members)
}

// verus-boundary c5c4c87ae7db11bfd1742fd97e30a1f2a7d3fe28cf5cfbea36d3d5fc97bc4712 Consume Kameo discovery replies until a remote reference passes the peer filter.
async fn find<A>(
    name: String,
    accept: impl Fn(&PeerId) -> bool,
) -> StoreResult<Option<RemoteActorRef<A>>>
where
    A: Actor + kameo::remote::RemoteActor + 'static,
{
    let mut matches = RemoteActorRef::<A>::lookup_all(name);
    while let Some(actor) = matches.try_next().await? {
        if actor.id().peer_id().is_some_and(&accept) {
            return Ok(Some(actor));
        }
    }
    Ok(None)
}

// verus-boundary 6f1860847ca271947bd41ffffc6f991a16268522506324c5b373622d84d29ebc Resolve the SHA-256 owner against the live Kameo registry.
async fn selected_host(id: &str, members: &Members) -> StoreResult<RemoteActorRef<OrderHost>> {
    let (name, peer) = owner(id, members).ok_or("no configured members")?;
    find::<OrderHost>(host_name(name), |found| *found == peer)
        .await?
        .ok_or_else(|| format!("selected node {name} is unavailable").into())
}

// verus-boundary 05f1c57bcee5d3217227b197df587ac10bedcf3aec9daa6b43fe7f90d84eb710 Query registered peers via configured_peer or send the remote Activate request.
async fn route(
    id: &str,
    members: &Members,
) -> StoreResult<(&'static str, RemoteActorRef<OrderActor>)> {
    if let Some(actor) = find(order_name(id), |peer| {
        board_policy::configured_peer(members, peer)
    })
    .await?
    {
        return Ok(("lookup", actor));
    }

    let host = selected_host(id, members).await?;
    let actor = host
        .ask(&Activate(id.to_owned()))
        .await
        .map_err(|error| error.to_string())?;
    Ok(("activate", actor))
}

// verus-boundary eeb68fbebada5d32f06bb762286af2fb53cdf7ea7df14507d760b40fc3a74848 Send Ship and print the remote actor identity and handler result.
async fn ship(id: &str, members: &Members) -> StoreResult<()> {
    let (route, actor) = route(id, members).await?;
    let actor_id = actor.id();
    let peer = actor_id.peer_id().ok_or("missing actor peer ID")?;
    let (host, _) = members
        .iter()
        .find(|(_, member)| *member == peer)
        .ok_or("unknown actor host")?;
    let result = match actor.ask(&Ship).await {
        Ok(revision) => format!("accepted revision={revision}"),
        Err(RemoteSendError::HandlerError(reason)) if reason == "already shipped" => reason,
        Err(error) => return Err(error.to_string().into()),
    };
    println!("route={route} host={host} actor={actor_id:?} result={result}");
    Ok(())
}

// verus-boundary 34c4cab23027a126b20cc51f78ce7f7c6da2f86172f2ff0f43d80756993cb694 Parse the terminal score fields and print the remote result.
async fn submit_score(
    season: &str,
    result: &str,
    player: &str,
    points: &str,
    members: &Members,
) -> StoreResult<()> {
    let score = Score {
        season: season.into(),
        result: result.into(),
        player: player.into(),
        points: points.parse()?,
    };
    println!("score={}", route_score(&score, members).await?);
    Ok(())
}

// verus-boundary 886dfda1fd0b60f8920e01fb5a6fb42f02cc288cf2ff83ff75170999facde4af Discover and ask the remote host for the leaderboard stream.
async fn route_score(score: &Score, members: &Members) -> StoreResult<String> {
    let host = selected_host(
        &leaderboard::stream_name(&score.season, &score.result),
        members,
    )
    .await?;
    Ok(host.ask(score).await.map_err(|error| match error {
        RemoteSendError::HandlerError(reason) => reason,
        error => error.to_string(),
    })?)
}

// verus-boundary addc6ad13ab03c3d80311afd29201bf9ec4b6a0a66bcac5037230ff7e9322c60 Await MongoDB ranking and encode the command reply as JSON.
async fn show_top(database: &Database, season: &str, limit: &str) -> StoreResult<()> {
    let rows = leaderboard::top(database, season, limit.parse()?).await?;
    println!("top={}", serde_json::to_string(&rows)?);
    Ok(())
}

// verus-boundary e4b834ea4d4df437894feec61375c5593ed8a9a05135e2e2bed734fcb9b529f9 Manage Viewer mailbox lifetime and await the final flush and shutdown.
async fn run(name: &str, peer: PeerId, database: Database) -> StoreResult<()> {
    let viewer = Viewer::spawn(Viewer::new(peer, database.clone()));
    let result = serve(name, peer, &database, &viewer).await;
    let flushed = view_reply(&viewer, View::Flush).await;
    viewer.stop_gracefully().await?;
    viewer.wait_for_shutdown_result().await?;
    result?;
    flushed.map(drop)
}

// verus-boundary fccb479c03e8059a5556335e433de78ee887a6e78594c267d2254f9a5ea3c21e Convert Kameo transport and handler errors to command replies.
async fn view_reply(viewer: &ActorRef<Viewer>, request: View) -> StoreResult<String> {
    Ok(viewer.ask(request).await.map_err(|error| match error {
        kameo::error::SendError::HandlerError(message) => message,
        error => error.to_string(),
    })?)
}

// verus-boundary d7337577b32293a0aabe016fb44732aa55b3a717536defddf8676d6e7381a504 Read command frames, dispatch database or actor operations and flush stdout.
async fn serve(
    name: &str,
    peer: PeerId,
    database: &Database,
    viewer: &ActorRef<Viewer>,
) -> StoreResult<()> {
    let mut members = Members::from([(name.to_owned(), peer)]);
    let mut audience = realtime::Audience::default();
    for line in io::stdin().lock().lines() {
        let line = line?;
        let fields: Vec<_> = line.split_whitespace().collect();
        let result = match fields.as_slice() {
            [] => continue,
            ["quit"] => break,
            ["members", entries @ ..] => parse_members(entries, (name, peer)).map(|next| {
                members = next;
                println!("members updated");
            }),
            ["owner", id] if valid_name(id) => {
                let (placement, _) = owner(id, &members).ok_or("no configured members")?;
                println!("owner={placement}");
                Ok(())
            }
            ["set-board", season, expected, places] => async {
                let revision = tournament::set_board(database, season, expected.parse()?, places.parse()?).await?;
                println!("settings={revision}");
                Ok(())
            }.await,
            ["settings", season] => tournament::settings(database, season).await
                .map(|(rev, places)| println!("settings={rev} places={places}")),
            ["follow", season] => view_reply(viewer, View::Follow((*season).into())).await.map(|line| println!("{line}")),
            ["bookmark", user] => view_reply(viewer, View::Bookmark((*user).into())).await.map(|line| println!("{line}")),
            ["resume", user] => view_reply(viewer, View::Resume((*user).into())).await.map(|line| println!("{line}")),
            ["pin-result", user, result] => view_reply(viewer, View::Pin((*user).into(), (*result).into())).await.map(|line| println!("{line}")),
            ["unpin-result", user, result] => view_reply(viewer, View::Unpin((*user).into(), (*result).into())).await.map(|line| println!("{line}")),
            ["pins", user] => view_reply(viewer, View::Pins((*user).into())).await.map(|line| println!("{line}")),
            ["card", result] => view_reply(viewer, View::Card((*result).into())).await.map(|line| println!("{line}")),
            ["board"] => view_reply(viewer, View::Board).await.map(|line| println!("{line}")),
            ["flush-views"] => view_reply(viewer, View::Flush).await.map(|line| println!("{line}")),
            ["views", writer] => async {
                let count = tournament::committed_views(database, writer.parse()?).await?;
                println!("committed views={count}");
                Ok(())
            }.await,
            ["subscribe" | "unsubscribe" | "receive" | "notice" | "heartbeat" | "online" | "set-live" | "live", ..] => audience.execute(database.name(), &fields).await,
            ["bench-phase", args @ ..] => bench_worker::run(database, &members, args).await,
            ["score", season, result, player, points] => {
                submit_score(season, result, player, points, &members).await
            }
            ["top", season, limit] => show_top(database, season, limit).await,
            ["rebuild", season] => leaderboard::rebuild(database, season)
                .await
                .map(|count| println!("rebuilt={count}")),
            ["ship", id] if valid_name(id) => ship(id, &members).await,
            ["revision", id] if valid_name(id) => match journal(database, id) {
                Ok(journal) => journal.restore::<Order>().await.map(|(order, _)| {
                    println!("revision={}", order.revision);
                }),
                Err(error) => Err(error),
            },
            _ => {
                Err("use members name=peer-id ..., owner ID, ship ID, revision ID, score SEASON RESULT PLAYER POINTS, top SEASON N, rebuild SEASON, set-board SEASON EXPECTED_REVISION PLACES, settings SEASON, follow SEASON, bookmark ACCOUNT, resume ACCOUNT, pin-result ACCOUNT RESULT, unpin-result ACCOUNT RESULT, pins ACCOUNT, live SEASON, set-live SEASON STATE, card RESULT, board, flush-views, views PEER_ID, or quit".into())
            }
        };
        if let Err(error) = result {
            println!("error={error}");
        }
        io::stdout().flush()?;
    }
    Ok(())
}

#[tokio::main]
// verus-boundary 6d187c0feda945b1ba1a40deaa4a7caccb51c4a111c7ee836de3b474f7414f64 Tokio entry reads environment and routes CLI modes, validating live samples via deliveries.
async fn main() -> StoreResult<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let uri = std::env::var("MONGODB_URI").map_err(|error| format!("MONGODB_URI: {error}"))?;
    if args.is_empty() {
        demo::run(&uri)
    } else if args.first().is_some_and(|arg| arg == "bench")
        && !args.get(1).is_some_and(|arg| arg.starts_with('/'))
    {
        benchmark::run(&uri, &args[1..])
    } else if args.first().is_some_and(|arg| arg == "realtime")
        && !args.get(1).is_some_and(|arg| arg.starts_with('/'))
    {
        let samples = match &args[1..] {
            [] => 100,
            [count] => count.parse()?,
            _ => return Err("usage: order_cluster realtime [SAMPLES]".into()),
        };
        live_policy::deliveries(samples).ok_or("samples must be in 1..=10000")?;
        std::env::var("REDIS_URL").map_err(|error| format!("REDIS_URL: {error}"))?;
        live_demo::run(&uri, samples)
    } else if args == ["tournament"] {
        demo::run_tournament(&uri)
    } else if args == ["leaderboard"] {
        demo::run_leaderboard(&uri)
    } else {
        run_node(&args, &uri).await
    }
}

// verus-boundary d9d623255f6711ea71a53318a2ec561b2f889aef54db2a951d463bb7dda0cd82 Initialize MongoDB, libp2p and Kameo and await their shutdown.
async fn run_node(args: &[String], mongo_uri: &str) -> StoreResult<()> {
    let [name, listen, seeds @ ..] = args else {
        return Err("usage: order_cluster [NODE LISTEN_MULTIADDR [SEED_MULTIADDR ...]]".into());
    };
    let seeds = seeds
        .iter()
        .map(|seed| seed.parse())
        .collect::<Result<_, _>>()?;
    if !valid_name(name) {
        return Err("invalid node name".into());
    }
    let client = Client::with_uri_str(mongo_uri).await?;
    let database = client
        .default_database()
        .ok_or("include a database in MONGODB_URI")?;
    let (peer, listen, swarm) = network::start(listen.parse()?, seeds).await?;
    let host = OrderHost::spawn(OrderHost {
        database: database.clone(),
        orders: HashMap::new(),
    });
    let result = async {
        host.register(host_name(name)).await?;
        println!("node={name} peer={peer} listen={listen}/p2p/{peer}");
        io::stdout().flush()?;
        run(name, peer, database).await
    }
    .await;
    let _ = host.stop_gracefully().await;
    let shutdown = host.wait_for_shutdown_result().await;
    swarm.abort();
    let _ = swarm.await;
    client.shutdown().await;
    result?;
    shutdown?;
    Ok(())
}

#[cfg(test)]
#[path = "order_cluster/regressions.rs"]
mod regressions;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn concurrent_activation_reuses_the_registered_actor() -> StoreResult<()> {
        let (_, _, swarm) = network::start("/ip4/127.0.0.1/tcp/0".parse()?, Vec::new()).await?;
        let database = Client::with_uri_str("mongodb://127.0.0.1:27017/")
            .await?
            .database("orders");
        let host = OrderHost::spawn(OrderHost {
            database,
            orders: HashMap::new(),
        });
        let (first, second) = tokio::join!(
            host.ask(Activate("42".into())),
            host.ask(Activate("42".into())),
        );
        let _ = host.stop_gracefully().await;
        let shutdown = host.wait_for_shutdown_result().await;
        swarm.abort();
        let _ = swarm.await;
        assert_eq!(
            first.map_err(|error| error.to_string())?.id(),
            second.map_err(|error| error.to_string())?.id()
        );
        shutdown?;
        Ok(())
    }

    #[test]
    fn placement_uses_the_same_names_after_a_peer_restarts() {
        let members = Members::from([
            ("east".into(), PeerId::random()),
            ("west".into(), PeerId::random()),
            ("north".into(), PeerId::random()),
        ]);
        let restarted = Members::from([
            ("east".into(), PeerId::random()),
            ("west".into(), members["west"]),
            ("north".into(), members["north"]),
        ]);
        for id in ["42", "44", "seed-1"] {
            assert_eq!(
                owner(id, &members).unwrap().0,
                owner(id, &restarted).unwrap().0
            );
        }
        assert_eq!(owner("44", &members).unwrap().0, "west");
        assert_eq!(owner("42", &members).unwrap().0, "north");
        assert_eq!(owner("seed-1", &members).unwrap().0, "east");
        assert_eq!(
            owner("42", &Members::from([("east".into(), members["east"])])),
            Some(("east", members["east"]))
        );
    }
}
