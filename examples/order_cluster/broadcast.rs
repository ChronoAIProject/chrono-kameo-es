//! Redis Pub/Sub channels span all database indices on a server. The application
//! prefix and season scope the audience. Messages are live notifications only.
use super::valid_name;
use chrono_kameo_es::StoreResult;
use futures::StreamExt;
use redis::aio::{MultiplexedConnection, PubSub};
use std::time::Duration;

fn channel(season: &str) -> StoreResult<String> {
    if !valid_name(season) {
        return Err("invalid broadcast season".into());
    }
    Ok(format!("chrono-kameo-es:live:broadcast:{season}"))
}

fn validate_message(message: &str) -> StoreResult<()> {
    if message.len() > 128 || !valid_name(message) {
        return Err(
            "broadcast message must be 1..=128 ASCII letters, digits, '.', '_' or '-'".into(),
        );
    }
    Ok(())
}

#[derive(Default)]
pub(super) struct Broadcast {
    subscription: Option<PubSub>,
}

impl Broadcast {
    pub(super) async fn subscribe(
        &mut self,
        client: &redis::Client,
        season: &str,
    ) -> StoreResult<()> {
        let channel = channel(season)?;
        let subscription = tokio::time::timeout(Duration::from_secs(3), async {
            let mut subscription = client.get_async_pubsub().await?;
            subscription.subscribe(channel).await?;
            redis::RedisResult::Ok(subscription)
        })
        .await
        .map_err(|_| "timed out opening broadcast subscription")??;
        // Preserve the old receiver, including any queued messages, until Redis
        // acknowledges the replacement subscription.
        self.subscription = Some(subscription);
        Ok(())
    }

    pub(super) fn disconnect(&mut self) {
        self.subscription = None;
    }

    pub(super) async fn next(&mut self, wait_ms: u64) -> StoreResult<Option<String>> {
        if !(1..=5_000).contains(&wait_ms) {
            return Err("broadcast wait must be 1..=5000 milliseconds".into());
        }
        let subscription = self
            .subscription
            .as_mut()
            .ok_or("no active broadcast subscription")?;
        let received = tokio::time::timeout(
            Duration::from_millis(wait_ms),
            subscription.on_message().next(),
        )
        .await;
        match received {
            Err(_) => Ok(None),
            Ok(None) => {
                self.disconnect();
                Err("broadcast subscription closed".into())
            }
            Ok(Some(message)) => {
                let text: String = message.get_payload()?;
                validate_message(&text)?;
                Ok(Some(text))
            }
        }
    }
}

pub(super) async fn publish(
    connection: &mut MultiplexedConnection,
    season: &str,
    message: &str,
) -> StoreResult<u64> {
    validate_message(message)?;
    Ok(redis::cmd("PUBLISH")
        .arg(channel(season)?)
        .arg(message)
        .query_async(connection)
        .await?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use mongodb::bson::oid::ObjectId;

    #[tokio::test]
    async fn validates_tokens_wait_and_active_subscription() {
        assert!(channel("group A").is_err());
        assert!(channel("group-A").is_ok());
        assert!(validate_message(&"a".repeat(128)).is_ok());
        for message in ["", "line\nbreak", &"a".repeat(129)] {
            assert!(validate_message(message).is_err());
        }
        let mut viewer = Broadcast::default();
        assert!(viewer
            .next(0)
            .await
            .unwrap_err()
            .to_string()
            .contains("wait"));
        assert!(viewer
            .next(5001)
            .await
            .unwrap_err()
            .to_string()
            .contains("wait"));
        assert!(viewer
            .next(1)
            .await
            .unwrap_err()
            .to_string()
            .contains("no active"));
    }

    #[tokio::test]
    #[ignore = "requires TEST_REDIS_URL"]
    async fn stalled_replacement_keeps_the_acknowledged_subscription() -> StoreResult<()> {
        let client = redis::Client::open(std::env::var("TEST_REDIS_URL")?)?;
        let mut connection = client.get_multiplexed_async_connection().await?;
        let season = ObjectId::new().to_hex();
        let mut viewer = Broadcast::default();
        viewer.subscribe(&client, &season).await?;

        let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let stalled = redis::Client::open(format!("redis://{}/", silent.local_addr()?))?;
        let error = viewer.subscribe(&stalled, "replacement").await.unwrap_err();
        assert_eq!(
            error.to_string(),
            "timed out opening broadcast subscription"
        );
        assert_eq!(publish(&mut connection, &season, "still-live").await?, 1);
        assert_eq!(viewer.next(1000).await?.as_deref(), Some("still-live"));
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a TCP TEST_REDIS_URL"]
    async fn lost_subscription_returns_an_error_and_drops_the_dead_connection() -> StoreResult<()> {
        let client = redis::Client::open(std::env::var("TEST_REDIS_URL")?)?;
        let info = client.get_connection_info();
        let redis::ConnectionAddr::Tcp(host, port) = info.addr() else {
            return Err("this disconnect fixture requires a plaintext TCP Redis server".into());
        };
        // This test holds a duplicate descriptor solely for cutting its own socket.
        let socket = tokio::net::TcpStream::connect((host.as_str(), *port))
            .await?
            .into_std()?;
        let cut = socket.try_clone()?;
        let mut subscription = PubSub::new(
            info.redis_settings(),
            tokio::net::TcpStream::from_std(socket)?,
        )
        .await?;
        subscription
            .subscribe(channel(&ObjectId::new().to_hex())?)
            .await?;
        let mut viewer = Broadcast {
            subscription: Some(subscription),
        };
        cut.shutdown(std::net::Shutdown::Both)?;
        assert_eq!(
            viewer.next(1000).await.unwrap_err().to_string(),
            "broadcast subscription closed"
        );
        assert_eq!(
            viewer.next(1000).await.unwrap_err().to_string(),
            "no active broadcast subscription"
        );
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires TEST_REDIS_URL"]
    async fn replacement_discards_old_inbox_and_only_delivers_live_messages() -> StoreResult<()> {
        let client = redis::Client::open(std::env::var("TEST_REDIS_URL")?)?;
        let mut connection = client.get_multiplexed_async_connection().await?;
        let first = ObjectId::new().to_hex();
        let second = ObjectId::new().to_hex();
        let mut viewer = Broadcast::default();
        viewer.subscribe(&client, &first).await?;
        assert_eq!(publish(&mut connection, &first, "first").await?, 1);
        assert!(viewer.subscribe(&client, "invalid season").await.is_err());
        assert_eq!(viewer.next(1000).await?.as_deref(), Some("first"));

        assert_eq!(publish(&mut connection, &first, "in-old-inbox").await?, 1);
        viewer.subscribe(&client, &second).await?;
        assert_eq!(viewer.next(10).await?, None);
        assert_eq!(publish(&mut connection, &second, "second").await?, 1);
        assert_eq!(viewer.next(1000).await?.as_deref(), Some("second"));

        viewer.disconnect();
        publish(&mut connection, &second, "during-gap").await?;
        viewer.subscribe(&client, &second).await?;
        assert_eq!(viewer.next(10).await?, None);
        publish(&mut connection, &second, "after-gap").await?;
        assert_eq!(viewer.next(1000).await?.as_deref(), Some("after-gap"));
        Ok(())
    }
}
