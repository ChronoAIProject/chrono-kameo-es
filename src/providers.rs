use super::*;

pub fn providers(
    db: &mongodb::Database,
    stream: &str,
    env: &std::collections::HashMap<String, String>,
) -> StoreResult<Stores> {
    let event_kind = env
        .get("EVENT_STORE_PROVIDER")
        .map_or("mongo", String::as_str);
    let events: Arc<dyn EventStore> = match event_kind {
        "mongo" => Arc::new(mongo::MongoEventStore::new(db, stream)),
        "redis" => {
            let url = env
                .get("REDIS_URL")
                .map_or("redis://127.0.0.1:26379/", String::as_str);
            let replicas = env.get("REDIS_AOF_REPLICAS").map_or(Ok(0), |s| s.parse())?;
            Arc::new(redis::RedisEventStore::new(
                db.name(),
                stream,
                url,
                replicas,
            )?)
        }
        _ => return Err("EVENT_STORE_PROVIDER must be mongo or redis".into()),
    };
    let states: Arc<dyn StateStore> = match env.get("STATE_STORE_PROVIDER").map(String::as_str) {
        None | Some("mongo") => Arc::new(mongo::MongoStateStore::new(db, stream, event_kind)),
        _ => return Err("STATE_STORE_PROVIDER must be mongo".into()),
    };
    Ok(Stores { events, states })
}
