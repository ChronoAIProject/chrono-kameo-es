use super::*;
use mongodb::{
    bson::{self, doc, Document},
    options::{
        Acknowledgment, CollectionOptions, ReadConcern, ReadPreference, SelectionCriteria,
        WriteConcern,
    },
    Collection, Database,
};
use std::time::Duration;

fn collection(db: &Database, name: &str) -> Collection<Document> {
    let options = CollectionOptions::builder()
        .write_concern(
            WriteConcern::builder()
                .w(Acknowledgment::Majority)
                .journal(true)
                .w_timeout(Duration::from_secs(4))
                .build(),
        )
        .read_concern(ReadConcern::majority())
        .selection_criteria(SelectionCriteria::ReadPreference(ReadPreference::Primary))
        .build();
    db.collection_with_options(name, options)
}

pub(super) struct MongoStateStore {
    snapshots: Collection<Document>,
    stream: String,
    event_kind: String,
}

impl MongoStateStore {
    pub fn new(db: &Database, stream: &str, event_kind: &str) -> Self {
        Self {
            snapshots: collection(db, "stateSnapshots"),
            stream: stream.into(),
            event_kind: event_kind.into(),
        }
    }
    fn identity(&self) -> Document {
        doc! {"_id": &self.stream, "eventStore": &self.event_kind}
    }
}

#[async_trait]
impl StateStore for MongoStateStore {
    async fn load(&self) -> StoreResult<Option<Record>> {
        // Bind the choice before the first claim, including concurrent cold starts.
        // The unique _id selects one binding even if replicas choose different stores.
        let snapshot = self
            .snapshots
            .find_one_and_update(
                doc! {"_id": &self.stream},
                doc! {"$setOnInsert": {"revision": 0_i64, "eventStore": &self.event_kind}},
            )
            .upsert(true)
            .return_document(mongodb::options::ReturnDocument::After)
            .await?
            .ok_or("missing snapshot binding")?;
        if snapshot.get_str("eventStore")? != self.event_kind {
            return Err("stream already bound to another event store".into());
        }
        if snapshot.get_i64("revision")? == 0 {
            return Ok(None);
        }
        Ok(Some(bson::deserialize_from_document(snapshot)?))
    }

    async fn save(&self, snapshot: &Record) -> StoreResult<()> {
        let document = bson::serialize_to_document(snapshot)?;
        let update = doc! {"$replaceWith":{"$cond":[
            {"$lt":["$revision",snapshot.revision]},
            {"$mergeObjects":["$$ROOT",{"$literal":document}]},"$$ROOT"
        ]}};
        let result = self
            .snapshots
            .update_one(self.identity(), vec![update])
            .await?;
        if result.matched_count == 0 {
            return Err("missing snapshot binding".into());
        }
        Ok(())
    }
}

pub(super) struct MongoEventStore {
    logs: Collection<Document>,
    stream: String,
}

impl MongoEventStore {
    pub fn new(db: &Database, stream: &str) -> Self {
        Self {
            logs: collection(db, "eventStreams"),
            stream: stream.into(),
        }
    }
    // Bucket -1 is the permanent head. Other buckets hold sealed pages.
    fn id(&self, bucket: i64) -> Document {
        doc! { "stream": &self.stream, "bucket": bucket }
    }
    fn entries(doc: Document) -> StoreResult<Vec<Record>> {
        #[derive(Deserialize)]
        struct Page {
            events: Vec<Record>,
        }
        Ok(bson::deserialize_from_document::<Page>(doc)?.events)
    }
}

#[async_trait]
impl EventStore for MongoEventStore {
    async fn head(&self) -> StoreResult<i64> {
        let head = self
            .logs
            .find_one(doc! {"_id": self.id(-1)})
            .projection(doc! {"revision":1})
            .await?;
        Ok(match head {
            Some(d) => d.get_i64("revision")?,
            None => 0,
        })
    }

    async fn append(&self, expected: i64, payload: &str) -> StoreResult<bool> {
        let revision = expected.checked_add(1).ok_or("stream exhausted")?;
        let entry = doc! {"revision":revision, "payload":payload};
        let head = doc! {"_id":self.id(-1), "revision":expected};
        if expected == 0 {
            // Initialize separately so all subsequent writes can use the same CAS.
            self.logs
                .update_one(
                    doc! {"_id":self.id(-1)},
                    doc! {"$setOnInsert":{"revision":0_i64,"events":[]}},
                )
                .upsert(true)
                .await?;
        }
        let update = if expected > 0 && expected % PAGE as i64 == 0 {
            // Persist the old page before replacing the active array. A crash at
            // either write leaves a readable log. Concurrent writers archive the same page.
            let Some(old) = self.logs.find_one(head.clone()).await? else {
                return Ok(false);
            };
            let events = old.get_array("events")?;
            if !events.is_empty() {
                self.logs
                    .update_one(
                        doc! {"_id":self.id((expected-1) / PAGE as i64)},
                        doc! {"$setOnInsert":{"events":events}},
                    )
                    .upsert(true)
                    .await?;
            }
            doc! {"$set":{"revision":revision,"events":[entry]}}
        } else {
            doc! {"$set":{"revision":revision},"$push":{"events":entry}}
        };
        Ok(self.logs.update_one(head, update).await?.matched_count == 1)
    }

    async fn read(&self, after: i64, through: i64) -> StoreResult<Vec<Record>> {
        // Check the active page first. When it moves, its archive is already durable.
        let bucket = after / PAGE as i64;
        let last = bucket.saturating_add(1).saturating_mul(PAGE as i64);
        let current = self
            .logs
            .find_one(doc! {"_id":self.id(-1),"revision":{"$lte":last}})
            .await?;
        let page = match current {
            Some(doc) => Some(doc),
            None => self.logs.find_one(doc! {"_id":self.id(bucket)}).await?,
        };
        Ok(match page {
            Some(doc) => Self::entries(doc)?
                .into_iter()
                .filter(|e| e.revision > after && e.revision <= through)
                .collect(),
            None => Vec::new(),
        })
    }

    async fn read_for_replay(&self, after: i64, through: i64) -> StoreResult<Vec<Record>> {
        // The primary's majority reads already return durable records.
        self.read(after, through).await
    }

    async fn prune(&self, through: i64) -> StoreResult<bool> {
        // The compound BSON _id keeps each stream's sealed pages in revision order.
        let older = doc! {"_id":{"$gte":self.id(0), "$lte":self.id((through-1) / PAGE as i64)},
        "events.0.revision":{"$lte":through}};
        if let Some(page) = self.logs.find_one(older).sort(doc! {"_id":1}).await? {
            let id = doc! {"_id":page.get_document("_id")?};
            if Self::entries(page)?
                .last()
                .is_some_and(|e| e.revision <= through)
            {
                self.logs.delete_one(id).await?;
            } else {
                self.logs
                    .update_one(id, doc! {"$pull":{"events":{"revision":{"$lte":through}}}})
                    .await?;
            }
            return Ok(true);
        }
        self.logs
            .update_one(
                doc! {"_id":self.id(-1)},
                doc! {"$pull":{"events":{"revision":{"$lte":through}}}},
            )
            .await?;
        Ok(false)
    }
}
