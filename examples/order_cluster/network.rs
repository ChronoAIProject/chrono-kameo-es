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
use std::time::Duration;
use tokio::task::JoinHandle;

const STARTUP_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(NetworkBehaviour)]
struct Behaviour {
    kameo: remote::Behaviour,
    identify: identify::Behaviour,
}

/// Start the Swarm and return after the listener and optional seed are ready.
/// The caller owns the task and must abort and await it at shutdown.
pub async fn start(
    listen: Multiaddr,
    seed: Option<Multiaddr>,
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
        .build();

    let peer_id = *swarm.local_peer_id();
    let listener_id = swarm.listen_on(listen)?;
    let seed_peer = match seed {
        Some(mut address) => {
            let Some(Protocol::P2p(peer)) = address.pop() else {
                return Err("seed address must end in /p2p/<peer-id>".into());
            };
            if address.is_empty() || peer == peer_id {
                return Err("seed must identify another peer at a listen address".into());
            }
            swarm.add_peer_address(peer, address.clone());
            swarm.dial(address.with(Protocol::P2p(peer)))?;
            Some(peer)
        }
        None => None,
    };

    let listen_addr = tokio::time::timeout(STARTUP_TIMEOUT, async {
        let mut listen_addr: Option<Multiaddr> = None;
        let mut seed_connected = seed_peer.is_none();
        while let Some(event) = swarm.next().await {
            learn_addresses(&mut swarm, &event);
            match event {
                SwarmEvent::NewListenAddr {
                    listener_id: id,
                    address,
                } if id == listener_id => listen_addr = Some(address),
                SwarmEvent::ConnectionEstablished { peer_id, .. } if Some(peer_id) == seed_peer => {
                    seed_connected = true;
                }
                SwarmEvent::OutgoingConnectionError {
                    peer_id: Some(peer),
                    error,
                    ..
                } if Some(peer) == seed_peer => {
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
            if let (true, Some(address)) = (seed_connected, listen_addr.as_ref()) {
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
