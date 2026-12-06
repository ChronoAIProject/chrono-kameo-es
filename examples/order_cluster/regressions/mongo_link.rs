use chrono_kameo_es::StoreResult;
use mongodb::options::{ConnectionString, HostInfo, ServerAddress};
use tokio::{
    io::copy_bidirectional,
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    task::{JoinHandle, JoinSet},
};

pub(super) struct MongoLink {
    uri: String,
    changes: mpsc::Sender<LinkChange>,
    task: JoinHandle<StoreResult<()>>,
}

struct LinkChange {
    online: bool,
    applied: oneshot::Sender<()>,
}

impl MongoLink {
    pub(super) async fn start(uri: &str, database: &str) -> StoreResult<Self> {
        let upstream = upstream_address(uri)?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let uri = format!(
            "mongodb://{address}/{database}?directConnection=true&serverSelectionTimeoutMS=1500&connectTimeoutMS=1000&heartbeatFrequencyMS=500"
        );
        let (changes, incoming) = mpsc::channel(1);
        let task = tokio::spawn(forward(listener, upstream, incoming));
        Ok(Self { uri, changes, task })
    }

    pub(super) fn uri(&self) -> &str {
        &self.uri
    }

    pub(super) async fn set_online(&self, online: bool) -> StoreResult<()> {
        let (applied, confirmation) = oneshot::channel();
        self.changes
            .send(LinkChange { online, applied })
            .await
            .map_err(|_| "Mongo proxy stopped before changing link state")?;
        confirmation.await?;
        Ok(())
    }

    pub(super) async fn shutdown(self) -> StoreResult<()> {
        drop(self.changes);
        self.task.await?
    }
}

fn upstream_address(uri: &str) -> StoreResult<(String, u16)> {
    const FIXTURE_REQUIREMENT: &str =
        "Mongo proxy requires a single TCP mongodb:// host without credentials or options";
    if uri.contains(['@', '?']) {
        return Err(FIXTURE_REQUIREMENT.into());
    }
    let HostInfo::HostIdentifiers(hosts) = ConnectionString::parse(uri)?.host_info else {
        return Err(FIXTURE_REQUIREMENT.into());
    };
    let [ServerAddress::Tcp { host, port }] = hosts.as_slice() else {
        return Err(FIXTURE_REQUIREMENT.into());
    };
    Ok((host.clone(), port.unwrap_or(27017)))
}

async fn forward(
    listener: TcpListener,
    upstream: (String, u16),
    mut changes: mpsc::Receiver<LinkChange>,
) -> StoreResult<()> {
    let mut online = true;
    let mut connections = JoinSet::new();
    let result = loop {
        tokio::select! {
            change = changes.recv() => {
                let Some(change) = change else { break Ok(()) };
                online = change.online;
                if !online {
                    // Aborting and joining drops both sockets before acknowledging the cut.
                    connections.shutdown().await;
                }
                let _ = change.applied.send(());
            }
            accepted = listener.accept() => {
                let (mut client, _) = match accepted {
                    Ok(connection) => connection,
                    Err(error) => break Err(error.into()),
                };
                if online {
                    let upstream = upstream.clone();
                    connections.spawn(async move {
                        if let Ok(mut mongo) = TcpStream::connect(upstream).await {
                            // Connection errors are expected during a fault test.
                            let _ = copy_bidirectional(&mut client, &mut mongo).await;
                        }
                    });
                }
            }
            completed = connections.join_next(), if !connections.is_empty() => {
                if let Some(Err(error)) = completed {
                    break Err(error.into());
                }
            }
        }
    };
    connections.shutdown().await;
    result
}
