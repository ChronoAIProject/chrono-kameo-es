//! Per-node Redis connections for the live audience commands.
use super::{broadcast, presence};
use chrono_kameo_es::StoreResult;
use redis::{aio::MultiplexedConnection, AsyncConnectionConfig, Client};
use std::time::Duration;

#[derive(Default)]
pub(super) struct Audience {
    commands: Option<MultiplexedConnection>,
    subscription: broadcast::Broadcast,
}

fn client() -> StoreResult<Client> {
    let uri = std::env::var("REDIS_URL").map_err(|error| format!("REDIS_URL: {error}"))?;
    Ok(Client::open(uri)?)
}

impl Audience {
    async fn commands(&mut self) -> StoreResult<&mut MultiplexedConnection> {
        if self.commands.is_none() {
            let config = AsyncConnectionConfig::new()
                .set_connection_timeout(Some(Duration::from_secs(2)))
                .set_response_timeout(Some(Duration::from_secs(3)));
            self.commands = Some(
                client()?
                    .get_multiplexed_async_connection_with_config(&config)
                    .await?,
            );
        }
        Ok(self.commands.as_mut().expect("installed above"))
    }

    pub(super) async fn execute(&mut self, args: &[&str]) -> StoreResult<()> {
        let result = match args {
            ["subscribe", season] => {
                self.subscription.subscribe(&client()?, season).await?;
                println!("subscribed={season}");
                Ok(())
            }
            ["unsubscribe"] => {
                self.subscription.disconnect();
                println!("unsubscribed");
                Ok(())
            }
            ["receive", wait] => {
                match self.subscription.next(wait.parse()?).await? {
                    Some(message) => println!("notice={message}"),
                    None => println!("timeout"),
                }
                Ok(())
            }
            ["notice", season, message] => broadcast::publish(self.commands().await?, season, message).await
                .map(|count| println!("subscribers={count}")),
            ["heartbeat", season, session, ttl] => {
                let ttl = ttl.parse()?;
                presence::execute(self.commands().await?, season, Some((session, ttl))).await
                    .map(|count| println!("online={count}"))
            }
            ["online", season] => presence::execute(self.commands().await?, season, None).await
                .map(|count| println!("online={count}")),
            _ => Err("use subscribe SEASON, unsubscribe, receive WAIT_MS, notice SEASON TEXT, heartbeat SEASON SESSION TTL_MS, or online SEASON".into()),
        };
        // A failed publish may already have reached subscribers. Drop a broken
        // command connection and let the next command reconnect without replay.
        if let Err(error) = &result {
            if error.downcast_ref::<redis::RedisError>().is_some() {
                self.commands = None;
            }
        }
        result
    }
}
