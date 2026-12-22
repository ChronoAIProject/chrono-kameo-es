use super::*;
use crate::recovery_policy::{event_provider, EventProvider};
use std::num::NonZeroU32;

impl StorageScenario {
    /// Check the application's write mode and the three provider selectors
    /// before opening clients. Pass `None` only when the mode was omitted.
    /// Only a write returns a mode. The factories reuse the provider settings.
    // verus-boundary 34ba754fb602e6669f45eee1eb191918994972d8a71a0ca1c4c916cc80c542a2 Pass the four selectors and compiled Kafka support to resolve_storage.
    pub fn resolve(
        self,
        mode: Option<&str>,
        settings: &std::collections::HashMap<String, String>,
    ) -> Result<Option<WriteMode>, &'static str> {
        let get = |key: &str| settings.get(key).map(String::as_str);
        crate::recovery_policy::resolve_storage(
            self,
            mode,
            get("EVENT_STORE_PROVIDER"),
            get("STATE_STORE_PROVIDER"),
            get("WRITE_QUEUE_PROVIDER"),
            cfg!(feature = "kafka"),
        )
    }
}

// verus-boundary 34adec14207334decb5b7973cf26ea7b25c4e98a36bdcccaac9dce607f644977 Parses the environment value as NonZeroU32 and reports capacity_allows_recovery failures.
fn redis_event_max_entries(value: &str) -> StoreResult<NonZeroU32> {
    // Standalone checkpoints retain the latest event to verify a pending FIFO
    // receipt. The stream needs room for a successor after recovery.
    value
        .parse::<NonZeroU32>()
        .ok()
        .filter(|limit| {
            crate::recovery_policy::storage_policy::capacity_allows_recovery(limit.get())
        })
        .ok_or_else(|| "REDIS_EVENT_MAX_ENTRIES must be an integer from 2 to 4294967295".into())
}

// verus-boundary 546a7c0b653be7eaece2798b0d76d23584fb7eee7a22aa688bd3a09755848526 Reads configuration and builds dynamic store clients using event_provider.
pub fn providers(
    db: &mongodb::Database,
    stream: &str,
    env: &std::collections::HashMap<String, String>,
) -> StoreResult<Stores> {
    let event_kind = env.get("EVENT_STORE_PROVIDER").map(String::as_str);
    let events: Arc<dyn EventStore> = match event_provider(event_kind) {
        Some(EventProvider::Mongo) => Arc::new(mongo::MongoEventStore::new(db, stream)),
        Some(EventProvider::Redis) => {
            let url = env
                .get("REDIS_URL")
                .map_or("redis://127.0.0.1:26379/", String::as_str);
            let replicas = env.get("REDIS_AOF_REPLICAS").map_or(Ok(0), |s| s.parse())?;
            let max_entries = env
                .get("REDIS_EVENT_MAX_ENTRIES")
                .map(|value| redis_event_max_entries(value))
                .transpose()?;
            Arc::new(redis::RedisEventStore::new(
                db.name(),
                stream,
                url,
                replicas,
                max_entries,
            )?)
        }
        None => return Err("EVENT_STORE_PROVIDER must be mongo or redis".into()),
    };
    let states: Arc<dyn StateStore> =
        match event_provider(env.get("STATE_STORE_PROVIDER").map(String::as_str)) {
            Some(EventProvider::Mongo) => Arc::new(mongo::MongoStateStore::new(
                db,
                stream,
                event_kind.unwrap_or("mongo"),
            )),
            _ => return Err("STATE_STORE_PROVIDER must be mongo".into()),
        };
    Ok(Stores { events, states })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn application_selects_the_mode_independently_of_provider_settings() {
        let settings = std::collections::HashMap::new();
        let scenario = StorageScenario::Write;
        assert_eq!(
            scenario.resolve(Some("memory"), &settings),
            Ok(Some(WriteMode::Memory))
        );
        assert_eq!(
            scenario.resolve(None, &settings),
            Ok(Some(WriteMode::Durable))
        );
        assert!(scenario.resolve(Some(""), &settings).is_err());
    }

    #[test]
    fn event_capacity_accepts_limits_that_leave_room_for_recovery() {
        for value in ["", "-1", "0", "1", "2.5", "4294967296"] {
            assert!(redis_event_max_entries(value).is_err(), "{value}");
        }
        assert_eq!(redis_event_max_entries("2").unwrap().get(), 2);
        assert_eq!(
            redis_event_max_entries("4294967295").unwrap().get(),
            u32::MAX
        );
    }
}
