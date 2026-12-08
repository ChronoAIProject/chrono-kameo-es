use chrono_kameo_es::StoreResult;
use futures::StreamExt;
use kameo::remote;
use libp2p::{
    identify,
    multiaddr::Protocol,
    noise,
    swarm::{NetworkBehaviour, SwarmEvent},
    tcp, yamux, Multiaddr, PeerId, Swarm, SwarmBuilder,
};
use std::{collections::HashSet, time::Duration};
use tokio::task::JoinHandle;

const STARTUP_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(NetworkBehaviour)]
struct Behaviour {
    kameo: remote::Behaviour,
    identify: identify::Behaviour,
}

/// Start the Swarm and return after the listener and configured seeds are ready.
/// The caller owns the task and must abort and await it at shutdown.
pub async fn start(
    listen: Multiaddr,
    seeds: Vec<Multiaddr>,
) -> StoreResult<(PeerId, Multiaddr, JoinHandle<()>)> {
    let mut swarm = SwarmBuilder::with_new_identity()
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            noise::Config::new,
            yamux::Config::default,
        )?
        .with_behaviour(|key| Behaviour {
            kameo: remote::Behaviour::new(key.public().to_peer_id(), Default::default()),
            identify: identify::Behaviour::new(identify::Config::new(
                "/chrono-kameo-es/order-cluster/1".into(),
                key.public(),
            )),
        })?
        // An idle terminal can resume through any member of this fixed mesh.
        .with_swarm_config(|cfg| cfg.with_idle_connection_timeout(Duration::from_secs(u64::MAX)))
        .build();

    let peer_id = *swarm.local_peer_id();
    let listener_id = swarm.listen_on(listen)?;
    let mut pending = HashSet::new();
    for mut address in seeds {
        let Some(Protocol::P2p(peer)) = address.pop() else {
            return Err("seed address must end in /p2p/<peer-id>".into());
        };
        if address.is_empty() || peer == peer_id || !pending.insert(peer) {
            return Err("seed must identify a distinct peer at a listen address".into());
        }
        swarm.add_peer_address(peer, address.clone());
        swarm.dial(address.with(Protocol::P2p(peer)))?;
    }

    let listen_addr = tokio::time::timeout(STARTUP_TIMEOUT, async {
        let mut listen_addr: Option<Multiaddr> = None;
        while let Some(event) = swarm.next().await {
            learn_addresses(&mut swarm, &event);
            match event {
                SwarmEvent::NewListenAddr {
                    listener_id: id,
                    address,
                } if id == listener_id => listen_addr = Some(address),
                SwarmEvent::ConnectionEstablished { peer_id, .. } => {
                    pending.remove(&peer_id);
                }
                SwarmEvent::OutgoingConnectionError {
                    peer_id: Some(peer),
                    error,
                    ..
                } if pending.contains(&peer) => {
                    return Err(format!("connecting to seed {peer} failed: {error}"));
                }
                SwarmEvent::ListenerClosed {
                    listener_id: id,
                    reason,
                    ..
                } if id == listener_id => {
                    return Err(match reason {
                        Ok(()) => "listener closed during startup".into(),
                        Err(error) => format!("listener failed during startup: {error}"),
                    });
                }
                _ => {}
            }
            if let (true, Some(address)) = (pending.is_empty(), listen_addr.as_ref()) {
                return Ok(address.clone());
            }
        }
        Err("swarm stopped during startup".into())
    })
    .await
    .map_err(|_| "timed out waiting for the listener and seed")??;

    swarm.behaviour().kameo.try_init_global()?;
    let task = tokio::spawn(async move {
        while let Some(event) = swarm.next().await {
            learn_addresses(&mut swarm, &event);
        }
    });
    Ok((peer_id, listen_addr, task))
}

fn learn_addresses(swarm: &mut Swarm<Behaviour>, event: &SwarmEvent<BehaviourEvent>) {
    if let SwarmEvent::Behaviour(BehaviourEvent::Identify(identify::Event::Received {
        peer_id,
        info,
        ..
    })) = event
    {
        // The socket observed for an inbound dial may be an ephemeral port.
        // Kameo's Kademlia registry learns the advertised listeners through this API.
        for address in &info.listen_addrs {
            swarm.add_peer_address(*peer_id, address.clone());
        }
    }
}
