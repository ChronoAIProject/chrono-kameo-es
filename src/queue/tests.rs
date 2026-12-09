use super::*;
use crate::{Aggregate, Entity, Journal};
use mongodb::bson::oid::ObjectId;
use std::num::NonZeroUsize;
use std::sync::Arc;

#[derive(serde::Serialize, serde::Deserialize, Default)]
struct Total(i64);
impl Aggregate for Total {
    type Event = i64;
    fn apply(&mut self, delta: i64) -> StoreResult<()> {
        self.0 += delta;
        Ok(())
    }
}

// Stop after publishing two events and recording the first in the journal.
// A fresh broker connection must deliver both, including the lost acknowledgement.
async fn recovery<F, Fut>(open: F, event_kind: &str, replay_without_offset: bool) -> StoreResult<()>
where
    F: Fn(bool) -> Fut,
    Fut: std::future::Future<Output = StoreResult<Arc<dyn WriteQueue>>>,
{
    let client = mongodb::Client::with_uri_str(std::env::var("TEST_MONGODB_URI")?).await?;
    let db = client.database(&format!("test_queue_{}", ObjectId::new()));
    let settings = std::collections::HashMap::from([
        ("EVENT_STORE_PROVIDER".into(), event_kind.into()),
        ("REDIS_URL".into(), std::env::var("TEST_REDIS_URL")?),
    ]);
    let journal = Journal(crate::providers(&db, "counter", &settings)?);
    let maintenance = Journal(crate::providers(&db, "counter", &settings)?);
    let queue = open(false).await?;
    journal.restore::<Total>().await?;
    for (revision, payload) in [(1, "7"), (2, "2")] {
        queue
            .enqueue(Record {
                revision,
                payload: payload.into(),
            })
            .await?;
    }
    let first = queue.receive().await?.ok_or("first delivery missing")?;
    assert_eq!(first.record.revision, 1);
    // A real receipt paired with a different payload must leave the FIFO intact.
    let mut mismatched = first.clone();
    mismatched.record.payload.push('0');
    assert!(queue.acknowledge(&mismatched).await.is_err());
    assert_eq!(queue.receive().await?.as_ref(), Some(&first));
    assert!(journal.0.events.append(0, &first.record.payload).await?);
    maintenance.checkpoint::<Total>(true).await?;
    assert_eq!(maintenance.0.states.load().await?.unwrap().revision, 1);
    assert_eq!(journal.0.events.read(0, 1).await?, vec![first.record]);
    drop(queue);
    let reopened = open(false).await?;
    let mut owner = Entity::<Total>::write_behind_with_queue(
        journal.clone(),
        NonZeroUsize::MIN,
        true,
        reopened,
    )
    .await?;
    owner
        .execute(|state| {
            assert_eq!(state.0, 9);
            Ok::<_, ()>(5)
        })
        .await?;
    owner.flush().await?;
    drop(owner);
    let queue = open(false).await?;
    assert!(queue.receive().await?.is_none());
    let (total, _) = journal.restore::<Total>().await?;
    assert_eq!((total.revision, total.state.0), (3, 14));
    let log = journal.0.events.read(0, 3).await?;
    assert_eq!(
        log.iter()
            .map(|r| (r.revision, r.payload.as_str()))
            .collect::<Vec<_>>(),
        [(1, "7"), (2, "2"), (3, "5")]
    );
    maintenance.checkpoint::<Total>(true).await?;
    assert_eq!(journal.0.events.read(0, 3).await?, log[2..]);
    if replay_without_offset {
        // A new group on the same dedicated partition has the broker state
        // of an expired group: no stored offset, with all records retained.
        let expired = open(true).await?;
        let owner = Entity::<Total>::write_behind_with_queue(
            journal.clone(),
            NonZeroUsize::MIN,
            false,
            expired.clone(),
        )
        .await?;
        owner.flush().await?;
        drop(owner);
        drop(expired);
        assert!(open(true).await?.receive().await?.is_none());
        assert_eq!(journal.restore::<Total>().await?.0.state.0, 14);
    }
    queue
        .enqueue(Record {
            revision: 3,
            payload: "99".into(),
        })
        .await?;
    let reopened =
        Entity::<Total>::write_behind_with_queue(journal, NonZeroUsize::MIN, false, queue.clone())
            .await;
    assert_eq!(
        reopened
            .err()
            .ok_or("mismatched delivery was accepted")?
            .to_string(),
        "redelivery does not match a confirmed event"
    );
    assert_eq!(queue.receive().await?.unwrap().record.payload, "99");
    db.drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MongoDB and AOF Redis"]
async fn redis_queue_recovers_into_both_event_stores() -> StoreResult<()> {
    let url = std::env::var("TEST_REDIS_URL")?;
    for kind in ["mongo", "redis"] {
        let stream = ObjectId::new().to_hex();
        recovery(
            |_| async {
                Ok(Arc::new(RedisQueue::connect(&url, &stream, 0).await?) as Arc<dyn WriteQueue>)
            },
            kind,
            false,
        )
        .await?;
    }
    Ok(())
}

#[cfg(feature = "kafka")]
#[tokio::test]
#[ignore = "requires Kafka, MongoDB and AOF Redis"]
async fn kafka_queue_recovers_into_redis() -> StoreResult<()> {
    use rdkafka::{
        admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
        client::DefaultClientContext,
        error::RDKafkaErrorCode,
        ClientConfig,
    };
    use std::time::{Duration, Instant};
    let mut config = ClientConfig::new();
    config.set("bootstrap.servers", std::env::var("TEST_KAFKA_BROKERS")?);
    let topic = format!("queue-{}", ObjectId::new());
    let admin: AdminClient<DefaultClientContext> = config.create()?;
    let options = AdminOptions::new();
    let created = admin
        .create_topics(
            &[NewTopic::new(&topic, 1, TopicReplication::Fixed(1))],
            &options,
        )
        .await?;
    assert!(created[0].is_ok(), "{created:?}");

    // CreateTopics can succeed before the broker serves offsets for the new leader.
    let new_topic = topic.clone();
    let admin = tokio::task::spawn_blocking(move || {
        let deadline = Instant::now() + Duration::from_secs(10);
        let backoff = Duration::from_millis(100);
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match admin.inner().fetch_watermarks(&new_topic, 0, remaining) {
                Ok(_) => return Ok(admin),
                Err(error)
                    if error.rdkafka_error_code()
                        == Some(RDKafkaErrorCode::NotLeaderForPartition)
                        && deadline.saturating_duration_since(Instant::now()) > backoff =>
                {
                    std::thread::sleep(backoff);
                }
                Err(error) => return Err(error),
            }
        }
    })
    .await??;

    recovery(
        |expired| {
            let config = config.clone();
            let topic = &topic;
            async move {
                let group = if expired {
                    "expired-writer"
                } else {
                    "order-writer"
                };
                Ok(
                    Arc::new(KafkaQueue::connect(config, topic, 0, group, "counter").await?)
                        as Arc<dyn WriteQueue>,
                )
            }
        },
        "redis",
        true,
    )
    .await?;
    admin.delete_topics(&[&topic], &options).await?;
    Ok(())
}

#[tokio::test]
async fn memory_queue_releases_capacity_only_after_acknowledgement() -> StoreResult<()> {
    let queue = MemoryQueue::new(NonZeroUsize::MIN);
    let event = Record {
        revision: 1,
        payload: "7".into(),
    };
    queue.enqueue(event.clone()).await?;
    let pending = queue.receive().await?.unwrap();
    assert!(queue.enqueue(event.clone()).await.is_err());
    assert_eq!(queue.receive().await?.unwrap(), pending);
    queue.acknowledge(&pending).await?;
    queue.enqueue(event).await
}
