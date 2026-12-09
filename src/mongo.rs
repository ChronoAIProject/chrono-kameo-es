use super::*;
use crate::recovery_policy::{command_policy::next_revision, storage_policy};
use mongodb::{
    bson::{self, doc, Document},
    options::{
        Acknowledgment, CollectionOptions, ReadConcern, ReadPreference, SelectionCriteria,
        WriteConcern,
    },
    Collection, Database,
};
use std::{fmt, sync::LazyLock, time::Duration};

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
        let newer = revision_update_condition(snapshot.revision, "$revision".into());
        let update = doc! {"$replaceWith":{"$cond":[
            newer,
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

/// MongoDB evaluates this guard against the stored value inside the atomic update.
pub(super) fn revision_update_condition(incoming: i64, stored: bson::Bson) -> bson::Bson {
    match storage_policy::revision_predicate(incoming) {
        Some((operator, bound)) => doc! {operator: [stored, bound]}.into(),
        None => false.into(),
    }
}

const BSON_DOCUMENT_LIMIT: usize = 16 * 1024 * 1024;
static EVENT_OVERHEAD: LazyLock<usize> = LazyLock::new(|| {
    bson::serialize_to_vec(&event(1, ""))
        .expect("valid MongoDB event")
        .len()
});

/// A serialized payload that cannot fit into a MongoDB event page.
#[derive(Debug, PartialEq, Eq)]
pub struct MongoEventTooLarge {
    /// UTF-8 length of the submitted serialized payload.
    pub payload_bytes: usize,
    /// Maximum payload length, if the stream ID leaves room for an event.
    pub max_payload_bytes: Option<usize>,
}

impl fmt::Display for MongoEventTooLarge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.max_payload_bytes {
            Some(max) => write!(
                f,
                "MongoDB event payload is {} bytes, exceeding the {} byte limit for this stream",
                self.payload_bytes, max
            ),
            None => {
                f.write_str("MongoDB stream ID leaves no room for an event in one BSON document")
            }
        }
    }
}

impl Error for MongoEventTooLarge {}

/// Maximum UTF-8 bytes in a serialized MongoDB event payload for this stream.
/// Returns None if the stream ID alone leaves no room for an event.
pub fn mongo_event_max_payload_bytes(stream: &str) -> Option<usize> {
    static HEAD_OVERHEAD: LazyLock<usize> = LazyLock::new(|| {
        let mut head = active_page(1, 0, vec![event(1, "")]);
        head.insert("_id", legacy_id("", -1));
        head.insert("prunedThrough", 0_i64);
        bson::serialize_to_vec(&head)
            .expect("valid MongoDB head")
            .len()
    });
    crate::recovery_policy::payload_limit(BSON_DOCUMENT_LIMIT, *HEAD_OVERHEAD, stream.len())
}

fn legacy_id(stream: &str, bucket: i64) -> Document {
    doc! {"stream": stream, "bucket": bucket}
}

fn event(revision: i64, payload: &str) -> Document {
    doc! {"revision": revision, "payload": payload}
}

fn active_page(revision: i64, page_after: i64, events: Vec<Document>) -> Document {
    doc! {"revision": revision, "pageAfter": page_after, "sealed": false, "events": events}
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

    fn head_id(&self) -> Document {
        doc! {"_id": legacy_id(&self.stream, -1)}
    }

    fn archive_id(&self, through: i64) -> Document {
        doc! {"stream": &self.stream, "through": through}
    }

    fn entries(doc: Document) -> StoreResult<Vec<Record>> {
        #[derive(Deserialize)]
        struct Page {
            events: Vec<Record>,
        }
        Ok(bson::deserialize_from_document::<Page>(doc)?.events)
    }

    async fn archive(&self, old: &Document) -> StoreResult<()> {
        let events = old.get_array("events")?;
        if events.is_empty() {
            return Ok(());
        }
        let revision = old.get_i64("revision")?;
        let id = if old.contains_key("pageAfter") {
            self.archive_id(revision)
        } else {
            // Reuse any archive left by an interrupted v0.3.0 rollover.
            legacy_id(&self.stream, (revision - 1) / PAGE as i64)
        };
        self.logs
            .update_one(doc! {"_id": id}, doc! {"$setOnInsert": {"events": events}})
            .upsert(true)
            .await?;
        Ok(())
    }

    async fn replace_page(
        &self,
        filter: Document,
        revision: i64,
        page_after: i64,
        events: Vec<Document>,
    ) -> StoreResult<bool> {
        let update = doc! {
            "$set": active_page(revision, page_after, events),
            "$max": {"prunedThrough": 0_i64}
        };
        Ok(self.logs.update_one(filter, update).await?.matched_count == 1)
    }

    async fn prune_archive(&self, page: Document, through: i64) -> StoreResult<()> {
        let id = doc! {"_id": page.get_document("_id")?};
        let last = page
            .get_array("events")?
            .last()
            .and_then(bson::Bson::as_document)
            .ok_or("missing last archived event")?
            .get_i64("revision")?;
        // A delayed rollover can retry its archive upsert after deletion. The
        // watermark keeps that copy invisible and a later prune can reclaim it.
        self.logs
            .update_one(
                self.head_id(),
                doc! {"$max": {"prunedThrough": storage_policy::prune_through(through, last)}},
            )
            .await?;
        if last <= through {
            self.logs.delete_one(id).await?;
        } else {
            self.logs
                .update_one(
                    id,
                    doc! {"$pull": {"events": {"revision": {"$lte": through}}}},
                )
                .await?;
        }
        Ok(())
    }
}

#[async_trait]
impl EventStore for MongoEventStore {
    async fn head(&self) -> StoreResult<i64> {
        let head = self
            .logs
            .find_one(self.head_id())
            .projection(doc! {"revision": 1})
            .await?;
        Ok(match head {
            Some(d) => d.get_i64("revision")?,
            None => 0,
        })
    }

    fn validate_payload(&self, payload: &str) -> StoreResult<()> {
        let max_payload_bytes = mongo_event_max_payload_bytes(&self.stream);
        if max_payload_bytes.is_none_or(|max| payload.len() > max) {
            return Err(MongoEventTooLarge {
                payload_bytes: payload.len(),
                max_payload_bytes,
            }
            .into());
        }
        Ok(())
    }

    async fn append(&self, expected: i64, payload: &str) -> StoreResult<bool> {
        self.validate_payload(payload)?;
        if expected < 0 {
            return Ok(false);
        }
        let revision = next_revision(expected).ok_or("stream exhausted")?;
        let entry = event(revision, payload);
        let mut head = self.head_id();
        head.insert("revision", expected);
        if expected == 0 {
            let mut initial = active_page(revision, 0, vec![entry.clone()]);
            initial.insert("prunedThrough", 0_i64);
            let result = self
                .logs
                .update_one(self.head_id(), doc! {"$setOnInsert": initial})
                .upsert(true)
                .await?;
            if result.upserted_id.is_some() {
                return Ok(true);
            }
            // A prior writer may have left an empty revision-zero head.
            // The normal CAS below can fill it, even if this writer lost the upsert.
        }

        // BSON adds the event document, a one-byte type and the NUL-terminated array key.
        let room = storage_policy::page_room(BSON_DOCUMENT_LIMIT, *EVENT_OVERHEAD, payload.len())
            .ok_or("MongoDB event cannot fit in a page")? as i64;
        let mut fits = head.clone();
        fits.insert("sealed", false);
        fits.insert(
            "$expr",
            doc! {"$and": [
                {"$lt": [{"$subtract": ["$revision", "$pageAfter"]}, PAGE as i64]},
                {"$lte": [
                    {"$add": [
                        {"$bsonSize": "$$ROOT"},
                        {"$strLenBytes": {"$toString": {"$size": "$events"}}}
                    ]},
                    room
                ]}
            ]},
        );
        let update = doc! {"$set": {"revision": revision}, "$push": {"events": &entry}};
        if self.logs.update_one(fits, update).await?.matched_count == 1 {
            return Ok(true);
        }

        // Seal before archiving so a smaller competing append cannot extend
        // the page after its archive has been written. A retry can finish a seal.
        let Some(old) = self
            .logs
            .find_one_and_update(
                head.clone(),
                // A legacy head cannot grow after upgrade. Keep its original
                // BSON size, since it may already be full.
                vec![doc! {"$set": {"sealed": {"$cond": [
                    {"$eq": [{"$type": "$pageAfter"}, "missing"]}, "$$REMOVE", true
                ]}}}],
            )
            .return_document(mongodb::options::ReturnDocument::After)
            .await?
        else {
            return Ok(false);
        };
        self.archive(&old).await?;
        self.replace_page(head, revision, expected, vec![entry])
            .await
    }

    async fn read(&self, after: i64, through: i64) -> StoreResult<Vec<Record>> {
        let after = after.max(0);
        if after >= through {
            return Ok(Vec::new());
        }
        let bucket = after / PAGE as i64;
        let last = bucket.saturating_add(1).saturating_mul(PAGE as i64);
        // Read active-page metadata and, if applicable, its events together.
        // An active page moved by a concurrent append is already archived.
        let contains_next = doc! {"$cond": [
            {"$eq": [{"$type": "$pageAfter"}, "missing"]},
            {"$lte": ["$revision", last]},
            {"$lte": ["$pageAfter", {"$max": [after, "$prunedThrough"]}]}
        ]};
        let Some(head) = self
            .logs
            .find_one(self.head_id())
            .projection(doc! {
                "pageAfter": 1,
                "prunedThrough": 1,
                "events": {"$cond": [contains_next, "$events", "$$REMOVE"]}
            })
            .await?
        else {
            return Ok(Vec::new());
        };
        let watermark = head.get_i64("prunedThrough").unwrap_or(0);
        let in_range = |event: &Record| {
            storage_policy::visible_revision(after, through, watermark, event.revision)
        };
        let after = after.max(watermark);
        if after >= through {
            return Ok(Vec::new());
        }
        if head.contains_key("events") {
            return Ok(Self::entries(head)?.into_iter().filter(in_range).collect());
        }
        if let Some(legacy) = self
            .logs
            .find_one(doc! {"_id": legacy_id(&self.stream, after / PAGE as i64)})
            .await?
        {
            let entries: Vec<_> = Self::entries(legacy)?
                .into_iter()
                .filter(in_range)
                .collect();
            if !entries.is_empty() {
                return Ok(entries);
            }
        }
        let Ok(page_after) = head.get_i64("pageAfter") else {
            return Ok(Vec::new());
        };
        let archived = doc! {"_id": {
            "$gt": self.archive_id(after),
            "$lte": self.archive_id(page_after)
        }};
        Ok(
            match self.logs.find_one(archived).sort(doc! {"_id": 1}).await? {
                Some(page) => Self::entries(page)?.into_iter().filter(in_range).collect(),
                None => Vec::new(),
            },
        )
    }

    async fn read_for_replay(&self, after: i64, through: i64) -> StoreResult<Vec<Record>> {
        // The primary's majority reads already return durable records.
        self.read(after, through).await
    }

    async fn prune(&self, through: i64) -> StoreResult<bool> {
        if through <= 0 {
            return Ok(false);
        }
        loop {
            let Some(head) = self
                .logs
                .find_one(self.head_id())
                .projection(doc! {
                    "revision": 1,
                    "pageAfter": 1,
                    "events": {"$cond": [
                        {"$eq": [{"$type": "$pageAfter"}, "missing"]}, "$events", "$$REMOVE"
                    ]}
                })
                .await?
            else {
                return Ok(false);
            };
            let revision = head.get_i64("revision")?;
            let through = storage_policy::prune_through(through, revision);
            if through == 0 {
                return Ok(false);
            }
            let Ok(page_after) = head.get_i64("pageAfter") else {
                // Move the v0.3.0 active page into its legacy archive before
                // adding the cleanup watermark to the head.
                self.archive(&head).await?;
                let mut legacy = self.head_id();
                legacy.insert("revision", revision);
                legacy.insert("pageAfter", doc! {"$exists": false});
                self.replace_page(legacy, revision, revision, Vec::new())
                    .await?;
                continue;
            };
            let covered = doc! {"$lte": through};
            let legacy = doc! {
                "_id": {
                    "$gte": legacy_id(&self.stream, 0),
                    "$lte": legacy_id(&self.stream, (through - 1) / PAGE as i64)
                },
                "events.0.revision": &covered
            };
            let archived = doc! {
                "_id": {"$gt": self.archive_id(0), "$lte": self.archive_id(page_after)},
                "events.0.revision": &covered
            };
            for filter in [legacy, archived] {
                if let Some(page) = self.logs.find_one(filter).sort(doc! {"_id": 1}).await? {
                    self.prune_archive(page, through).await?;
                    return Ok(true);
                }
            }

            let mut active = self.head_id();
            active.insert("pageAfter", page_after);
            let result = self
                .logs
                .update_one(
                    active,
                    doc! {
                        "$max": {"prunedThrough": through},
                        "$pull": {"events": {"revision": covered}}
                    },
                )
                .await?;
            if result.matched_count == 1 {
                return Ok(false);
            }
        }
    }
}
