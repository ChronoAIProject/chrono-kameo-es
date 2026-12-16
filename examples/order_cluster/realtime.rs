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

// verus-boundary 0482e911717bc1af17df9ad29e731e20f816d12597692ae0bb0725e81df6c843 Read REDIS_URL and initialize the Redis driver.
fn client() -> StoreResult<Client> {
    let uri = std::env::var("REDIS_URL").map_err(|error| format!("REDIS_URL: {error}"))?;
    Ok(Client::open(uri)?)
}

#[derive(Default)]
pub(super) struct CommandConnection(Option<MultiplexedConnection>);

impl CommandConnection {
    // verus-boundary 518d912343ec9c4cc7798041df599cae13c98e794ee6d08bec6a1a8241f867c9 Configure timeouts and open a multiplexed Redis connection.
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

    // verus-boundary 542c447dc3fa49d51021e00e1ba0efb074319b3cb2cdac685658bc2dce667f06 Lazily acquire the driver socket for the next command.
    async fn get(&mut self) -> StoreResult<&mut MultiplexedConnection> {
        if self.0.is_none() {
            *self = Self::connect(&client()?).await?;
        }
        Ok(self.0.as_mut().expect("installed above"))
    }

    // verus-boundary 44ede19121796e1b8804b27585b34a5f59139c41e05fdf97a4af03fe3b2f3cb7 Await Redis driver replies and discard failed connections via disconnect.
    pub(super) async fn query<T: redis::FromRedisValue>(
        &mut self,
        command: &redis::Cmd,
    ) -> StoreResult<T> {
        match command.query_async(self.get().await?).await {
            Ok(reply) => Ok(reply),
            Err(error) => {
                super::live_policy::disconnect(&mut self.0);
                Err(error.into())
            }
        }
    }
}

impl Audience {
    // verus-boundary 2bfa55f5acd7ac998b1cb11258921a94319ebccaa368794e55013e66d0cb7a02 Decode audience commands and write replies while propagating Redis errors.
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
                super::live_policy::disconnect(&mut self.commands.0);
            }
        }
        result
    }
}
