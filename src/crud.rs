//! Single-document CRUD with independently recoverable, versioned public views.
//! Use distinct, dedicated collections with simple collation and acknowledged writes.
//! Keep deleted records in both collections. Public values must round trip through JSON.
//!
//! ```no_run
//! use chrono_kameo_es::{
//!     crud::{MongoCrud, Published, State, WriteResult},
//!     projection::{MongoProjection, QueryResult},
//!     StoreResult,
//! };
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Serialize, Deserialize)]
//! struct Profile { name: String, private_note: String }
//!
//! #[tokio::main]
//! async fn main() -> StoreResult<()> {
//!     let db = mongodb::Client::with_uri_str(std::env::var("MONGODB_URI")?).await?
//!         .default_database().ok_or("include a database name")?;
//!     let source = MongoCrud::new(db.collection("profiles"));
//!     let public = MongoProjection(db.collection("publicNames"));
//!     let select = |p: &Profile| p.name.clone();
//!     let id = "first";
//!     let profile = Profile { name: "Lin".into(), private_note: "internal".into() };
//!     let WriteResult::Committed(v) = source.write(id, 0, State::Live(profile)).await? else {
//!         return Err("ID already exists".into());
//!     };
//!     println!("committed {v}");
//!     source.project(&public, id, v, &select).await?;
//!     let read: QueryResult<Published<String>> = public.get(id, v).await?;
//!     println!("{read:?}");
//!     assert_eq!(source.write(id, v, State::Deleted).await?, WriteResult::Committed(2));
//!     // Simulate a missed publication and recover from the source alone.
//!     source.rebuild(&public, &select).await?;
//!     let read: QueryResult<Published<String>> = public.get(id, 2).await?;
//!     println!("{read:?}");
//!     Ok(())
//! }
//! ```
use crate::{
    projection::{decode_query, MongoProjection, ProjectionStore, QueryResult},
    recovery_policy::storage_policy::{crud_receipt, crud_write, is_deleted, valid_crud_id},
    StoreResult,
};
use mongodb::{
    bson::{self, doc, Document},
    Collection,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::marker::PhantomData;

pub use crate::recovery_policy::storage_policy::{State, WriteResult};

/// Decode with `MongoProjection::get::<Published<Public>>`.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Published<T> {
    pub state: State<T>,
}

/// One source collection per schema. All writers must follow the same revision protocol.
pub struct MongoCrud<T> {
    source: MongoProjection,
    data: PhantomData<T>,
}

impl<T: Serialize + DeserializeOwned + Send + Sync> MongoCrud<T> {
    /// Reuse the application's MongoDB client and collection settings.
    // verus-boundary c4a36a70b11a5c837ebd814110482900ad99370f28a70fdd6740ffe2330c475d Bind a typed collection to the MongoDB projection decoder.
    pub fn new(collection: Collection<Document>) -> Self {
        Self {
            source: MongoProjection(collection),
            data: PhantomData,
        }
    }

    /// Only commits the source. Zero creates, a positive revision compares and sets.
    /// On a driver error, read back the source before deciding whether to retry.
    // verus-boundary 9395aa2454c2aa8aa41241cbc48b655880be3193f1375952d97aa2789e09a943 Render the crud_write plan into an atomic MongoDB update and pass its acknowledgement to crud_receipt.
    pub async fn write(
        &self,
        id: &str,
        expected: i64,
        state: State<T>,
    ) -> StoreResult<WriteResult> {
        let plan = crud_write(id.as_bytes(), expected, is_deleted(&state))
            .ok_or("invalid CRUD id, operation or revision")?;
        let fields = doc! {"revision": plan.revision, "state": bson::serialize_to_bson(&state)?};
        let (filter, update) = if plan.create {
            (doc! {"_id":id}, doc! {"$setOnInsert":fields})
        } else {
            (doc! {"_id":id,"revision":expected}, doc! {"$set":fields})
        };
        let result = self
            .source
            .0
            .update_one(filter, update)
            .upsert(plan.create)
            .await?;
        Ok(crud_receipt(
            plan,
            result.upserted_id.is_some(),
            result.matched_count,
        ))
    }

    /// Read authoritative data, including a possible deletion.
    // verus-boundary d12ef1c260b9988918cadffe074510a718bf359c89f52ae27f135a8e585a0225 Forward the checked MongoDB read and unwrap the State field.
    pub async fn get(&self, id: &str, minimum: i64) -> StoreResult<QueryResult<State<T>>> {
        if !valid_crud_id(id.as_bytes()) {
            return Err("empty CRUD id".into());
        }
        Ok(match self.source.get::<Published<T>>(id, minimum).await? {
            QueryResult::Ready { revision, value } => QueryResult::Ready {
                revision,
                value: value.state,
            },
            QueryResult::Behind { revision } => QueryResult::Behind { revision },
            QueryResult::Missing => QueryResult::Missing,
        })
    }

    /// Publish the current state once it covers the requested revision.
    /// The selector must be deterministic for a given version. Returns the version offered.
    // verus-boundary 5248aaaeafe4210438fae79e50bc04f092dec476b43aaecb775d4db83255fd43 Pass the versioned ready result of the source query to the projection sink.
    pub async fn project<P: Serialize>(
        &self,
        target: &dyn ProjectionStore,
        id: &str,
        minimum: i64,
        select: &impl Fn(&T) -> P,
    ) -> StoreResult<i64> {
        let QueryResult::Ready { revision, value } = self.get(id, minimum).await? else {
            return Err("CRUD source missing or behind".into());
        };
        publish(target, id, revision, value, select).await?;
        Ok(revision)
    }

    /// Stream the source in ID order. Returns rows processed, including tombstones
    /// and no-op writes. On failure restart from the beginning. Concurrent writes
    /// may require another pass. Never infers deletion from absence.
    // verus-boundary cd52ff89ea872a980164974f74fed97b57d8415d27fc1cedfcd17c842f651247 Stream the MongoDB cursor through decode_query and await each versioned publication.
    pub async fn rebuild<P: Serialize>(
        &self,
        target: &dyn ProjectionStore,
        select: &impl Fn(&T) -> P,
    ) -> StoreResult<u64> {
        let mut rows = self.source.0.find(doc! {}).sort(doc! {"_id":1}).await?;
        let mut count = 0_u64;
        while rows.advance().await? {
            let row = rows.deserialize_current()?;
            let id = row.get_str("_id")?.to_owned();
            if !valid_crud_id(id.as_bytes()) {
                return Err("empty CRUD id".into());
            }
            let QueryResult::Ready { revision, value } =
                decode_query::<Published<T>>(&id, 0, Some(row))?
            else {
                return Err("unavailable CRUD source row".into());
            };
            publish(target, &id, revision, value.state, select).await?;
            count = count.checked_add(1).ok_or("CRUD rebuild count overflow")?;
        }
        Ok(count)
    }
}

// verus-boundary 7f87bab3690865602dd64666ecfab15d36fdbb1ffd2559fc0749a74e2006fbb3 Apply the caller's selector to live payloads and serialize the tagged state for ProjectionStore.
async fn publish<T, P: Serialize>(
    target: &dyn ProjectionStore,
    id: &str,
    revision: i64,
    value: State<T>,
    select: &impl Fn(&T) -> P,
) -> StoreResult<()> {
    let state = match value {
        State::Live(source) => State::Live(select(&source)),
        State::Deleted => State::Deleted,
    };
    target
        .put(id, revision, serde_json::to_value(Published { state })?)
        .await
}
