use super::*;
use crate::recovery_policy::{command_policy::append_revision, storage_policy};
use mongodb::{
    bson::{self, doc, Document},
    options::{
        Acknowledgment, CollectionOptions, ReadConcern, ReadPreference, SelectionCriteria,
        WriteConcern,
    },
    Collection, Database,
};
use std::{fmt, sync::LazyLock, time::Duration};

// verus-boundary 51b75f3497d20cec62cd631b54aacb6d710d8e48ecadf7c5faa05dc18c5a6fd6 Configures MongoDB read preference and durability on a driver collection.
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
    // verus-boundary e6ae269304b484da851c3cf40511c3d92a89d58afcf868af6731e3c6141b8f9c Binds the snapshot collection to the stream and event provider.
    pub fn new(db: &Database, stream: &str, event_kind: &str) -> Self {
        Self {
            snapshots: collection(db, "stateSnapshots"),
            stream: stream.into(),
            event_kind: event_kind.into(),
        }
    }
    // verus-boundary 4dba24a5eacd92d0af04abe6bafd2baad067d9bbb713261a99c09077f6beac84 Encodes the MongoDB snapshot identity as BSON.
    fn identity(&self) -> Document {
        doc! {"_id": &self.stream, "eventStore": &self.event_kind}
    }

    // verus-boundary 46f7069a430ff12e85006f01069fcdc8171a6160da922273871954c722f091f2 Validate BSON metadata with snapshot_has_payload before decoding a saved record.
    fn decode(&self, snapshot: Document) -> StoreResult<Option<Record>> {
        if storage_policy::snapshot_has_payload(
            snapshot.get_str("eventStore")?,
            &self.event_kind,
            snapshot.get_i64("revision")?,
        )? {
            Ok(Some(bson::deserialize_from_document(snapshot)?))
        } else {
            Ok(None)
        }
    }
}

#[async_trait]
impl StateStore for MongoStateStore {
    // verus-boundary f11c05d1817155cc39675f433ab4c8735e38dc2b5eee255c189f1ff8dba66cf2 Return only the snapshot for a caller that does not publish a projection.
    async fn load(&self) -> StoreResult<Option<Record>> {
        match self.load_for_projection().await? {
            ProjectionSource::Unbound => Ok(None),
            ProjectionSource::Bound(snapshot) => Ok(snapshot),
        }
    }

    // verus-boundary 60b5bd0a0f4220b1c14f1d7994a6fcd245d4ba7c6f4670336548b783f1d159b9 Query by stream ID alone so a mismatched binding reaches the shared decoder.
    async fn load_for_projection(&self) -> StoreResult<ProjectionSource> {
        match self.snapshots.find_one(doc! {"_id": &self.stream}).await? {
            Some(snapshot) => self.decode(snapshot).map(ProjectionSource::Bound),
            None => Ok(ProjectionSource::Unbound),
        }
    }

    // verus-boundary 60603a0adb2e34aaf6aced8bc217c427614a69d6a233efb39aa19c2c2f1b9fa7 Claim the MongoDB binding atomically and pass the returned row to the shared decoder.
    async fn load_for_write(&self) -> StoreResult<Option<Record>> {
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
        self.decode(snapshot)
    }

    // verus-boundary 3b9f0c59a9f804d6392792ca2b83dcbdd5dc6180786b5b32298e779876c301cb Sends the guarded snapshot update and checks the driver match count.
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
// verus-boundary 522fd503d303ec0005a4f9258ebd46b2d15d6c5b3c3e67ceccd9e9808b95701c Renders the verified revision_predicate as a BSON expression.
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
    // verus-boundary 4e6a061f7596fcc8634ab7f833fb73ca9b5b3b8ac56c807afc77c7e4b8727231 Formats the stream-specific BSON limit error through std::fmt.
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
// verus-boundary 62c768764df794fd4409f2b965486948a947333ef04f0ee602ab8167d34c1dcf Measures serialized BSON overhead for payload_limit using LazyLock.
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

// verus-boundary 07fecd97fdd29f6e98a86af2ae7a31a63bcd3b6ba5520b598b9315cbf51804dd Encodes the legacy MongoDB compound key.
fn legacy_id(stream: &str, bucket: i64) -> Document {
    doc! {"stream": stream, "bucket": bucket}
}

// verus-boundary c134906fb7dc4da7ba94056554afeea23fd6d8688772befaf3dd888224034532 Encodes a revision and serialized payload as BSON.
fn event(revision: i64, payload: &str) -> Document {
    doc! {"revision": revision, "payload": payload}
}

// verus-boundary e87f1f3d261e10ccd22fba78677106ac54fd5cf9d9ae207edb1d3e2571e25c0c Builds the MongoDB active page document with its event array.
fn active_page(revision: i64, page_after: i64, events: Vec<Document>) -> Document {
    doc! {"revision": revision, "pageAfter": page_after, "sealed": false, "events": events}
}

pub(super) struct MongoEventStore {
    logs: Collection<Document>,
    stream: String,
}

impl MongoEventStore {
    // verus-boundary a9932830e5d55fb58ad6b8760d3efc20a3420ba0972e8cd1cf8488e57ca2c852 Opens the MongoDB event collection for the requested stream.
    pub fn new(db: &Database, stream: &str) -> Self {
        Self {
            logs: collection(db, "eventStreams"),
            stream: stream.into(),
        }
    }

    // verus-boundary e282fdfa827f771e4da6b5b149abe5c503762437ba6d3218e654dc14b91abbb8 Encodes the reserved MongoDB head key as BSON.
    fn head_id(&self) -> Document {
        doc! {"_id": legacy_id(&self.stream, -1)}
    }

    // verus-boundary b8976c8abafac038d33d012328fa448c7f6df6c8f5e7d028e35bdd5e07709d97 Encodes the MongoDB archive key with the inclusive revision.
    fn archive_id(&self, through: i64) -> Document {
        doc! {"stream": &self.stream, "through": through}
    }

    // verus-boundary 42adc585a0042733a8443e6216ad2c03ee58ce3b40236d60e371ec2c2e2458b6 Deserializes a MongoDB event array through Serde.
    fn entries(doc: Document) -> StoreResult<Vec<Record>> {
        #[derive(Deserialize)]
        struct Page {
            events: Vec<Record>,
        }
        Ok(bson::deserialize_from_document::<Page>(doc)?.events)
    }

    // verus-boundary 404e3dd71fc869e57939832734ac623c5372bd2c06ce7191e85d1727e56e4ee3 Upserts a BSON archive using legacy_bucket for older page keys.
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
            let bucket = storage_policy::legacy_bucket(revision).ok_or("invalid legacy head")?;
            legacy_id(&self.stream, bucket)
        };
        self.logs
            .update_one(doc! {"_id": id}, doc! {"$setOnInsert": {"events": events}})
            .upsert(true)
            .await?;
        Ok(())
    }

    // verus-boundary 43b7317cf6ddbfcc035197f9ca854c526ba642cbb8217b9bf29ff48596b208c0 Performs the MongoDB page replacement and decodes its match count.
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

    // verus-boundary 1ee2031e5f67b88616003b735786e38d1041c5854a9747bb539c024818476f9e Applies archive_prune to MongoDB watermark and archive writes.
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
        let (end, remove_page) = storage_policy::archive_prune(through, last);
        self.logs
            .update_one(self.head_id(), doc! {"$max": {"prunedThrough": end}})
            .await?;
        if remove_page {
            self.logs.delete_one(id).await?;
        } else {
            self.logs
                .update_one(id, doc! {"$pull": {"events": {"revision": {"$lte": end}}}})
                .await?;
        }
        Ok(())
    }
}

#[async_trait]
impl EventStore for MongoEventStore {
    // verus-boundary dc85ead0ebe3b60daa17b90e1ca9bbefea164291555362faeff0d6f727b30c86 Reads and decodes the head projection from MongoDB.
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

    // verus-boundary c3d32e5552611b6de7995ae7ef1f783999bfbb02257776f1da39573b5c875759 Reports payload_fits against measured BSON overhead as a boxed store error.
    fn validate_payload(&self, payload: &str) -> StoreResult<()> {
        let max_payload_bytes = mongo_event_max_payload_bytes(&self.stream);
        if !storage_policy::payload_fits(payload.len(), max_payload_bytes) {
            return Err(MongoEventTooLarge {
                payload_bytes: payload.len(),
                max_payload_bytes,
            }
            .into());
        }
        Ok(())
    }

    // verus-boundary 0e2810966255e794a37ef66ad1f6337ffe5cf5d3b728801e344c8828bf98314f Issues MongoDB CAS and rollover operations using append_revision and page_room.
    async fn append(&self, expected: i64, payload: &str) -> StoreResult<bool> {
        self.validate_payload(payload)?;
        let Some(revision) = append_revision(expected)? else {
            return Ok(false);
        };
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

    // verus-boundary 7e48ea2e765aaff29fcde352132dff7699908de0031f5477a55dab111eef5057 Executes MongoDB page queries under read_window and visible_revision.
    async fn read(&self, after: i64, through: i64) -> StoreResult<Vec<Record>> {
        let Some((after, _, last)) = storage_policy::read_window(after, through, 0) else {
            return Ok(Vec::new());
        };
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
        let Some((after, bucket, _)) = storage_policy::read_window(after, through, watermark)
        else {
            return Ok(Vec::new());
        };
        if head.contains_key("events") {
            return Ok(Self::entries(head)?.into_iter().filter(in_range).collect());
        }
        if let Some(legacy) = self
            .logs
            .find_one(doc! {"_id": legacy_id(&self.stream, bucket)})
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

    // verus-boundary 7fafaab91aef81663d8b546553d22c1748a6c3ce924a0e9c8c2cb482d4a7a3ae Uses primary majority reads as the MongoDB replay durability barrier.
    async fn read_for_replay(&self, after: i64, through: i64) -> StoreResult<Vec<Record>> {
        // The primary's majority reads already return durable records.
        self.read(after, through).await
    }

    // verus-boundary 848a9b97e8913276d556d8497f299c95884a077fd82978c66f9b89cf5bd59fec Sends bounded MongoDB archive and active-page operations using prune_through and legacy_bucket.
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
            let Some(last_bucket) = storage_policy::legacy_bucket(through) else {
                return Ok(false);
            };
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
                    "$lte": legacy_id(&self.stream, last_bucket)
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
