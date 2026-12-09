//! Per-node Redis connections for the live audience commands.
use super::{broadcast, presence, venue};
use chrono_kameo_es::StoreResult;
use redis::{aio::MultiplexedConnection, AsyncConnectionConfig, Client};
use std::time::Duration;

#[derive(Default)]
pub(super) struct Audience {
    commands: CommandConnection,
    subscription: broadcast::Broadcast,
}

fn client() -> StoreResult<Client> {
    let uri = std::env::var("REDIS_URL").map_err(|error| format!("REDIS_URL: {error}"))?;
    Ok(Client::open(uri)?)
}

#[derive(Default)]
pub(super) struct CommandConnection(Option<MultiplexedConnection>);

impl CommandConnection {
    pub(super) async fn connect(client: &Client) -> StoreResult<Self> {
        let config = AsyncConnectionConfig::new()
            .set_connection_timeout(Some(Duration::from_secs(2)))
            .set_response_timeout(Some(Duration::from_secs(3)));
        Ok(Self(Some(
            client
                .get_multiplexed_async_connection_with_config(&config)
                .await?,
        )))
    }

    async fn get(&mut self) -> StoreResult<&mut MultiplexedConnection> {
        if self.0.is_none() {
            *self = Self::connect(&client()?).await?;
        }
        Ok(self.0.as_mut().expect("installed above"))
    }

    pub(super) async fn query<T: redis::FromRedisValue>(
        &mut self,
        command: &redis::Cmd,
    ) -> StoreResult<T> {
        match command.query_async(self.get().await?).await {
            Ok(reply) => Ok(reply),
            Err(error) => {
                self.0 = None;
                Err(error.into())
            }
        }
    }
}

impl Audience {
    pub(super) async fn execute(&mut self, database: &str, args: &[&str]) -> StoreResult<()> {
        let result = match args {
            ["set-live", season, phase] => venue::publish(&mut self.commands, database, season, phase).await
                .map(|()| println!("live={phase}")),
            ["live", season] => venue::current(&mut self.commands, database, season).await
                .map(|phase| println!("live={phase}")),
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
            ["notice", season, message] => broadcast::publish(self.commands.get().await?, season, message).await
                .map(|count| println!("subscribers={count}")),
            ["heartbeat", season, session, ttl] => {
                let ttl = ttl.parse()?;
                presence::execute(self.commands.get().await?, season, Some((session, ttl))).await
                    .map(|count| println!("online={count}"))
            }
            ["online", season] => presence::execute(self.commands.get().await?, season, None).await
                .map(|count| println!("online={count}")),
            _ => Err("use subscribe SEASON, unsubscribe, receive WAIT_MS, notice SEASON TEXT, heartbeat SEASON SESSION TTL_MS, online SEASON, set-live SEASON PHASE, or live SEASON".into()),
        };
        // A failed publish may already have reached subscribers. Drop a broken
        // command connection and let the next command reconnect without replay.
        if let Err(error) = &result {
            if error.downcast_ref::<redis::RedisError>().is_some() {
                self.commands.0 = None;
            }
        }
        result
    }
}
