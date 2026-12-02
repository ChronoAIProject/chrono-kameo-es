//! Versioned, replaceable query documents. Applications supply fields and indexes.
use crate::StoreResult;
use async_trait::async_trait;
use mongodb::{
    bson::{self, doc, Document},
    Collection,
};
use serde_json::Value;

#[async_trait]
pub trait ProjectionStore: Send + Sync {
    /// One document per stream. A late worker cannot replace a newer revision.
    async fn put(&self, id: &str, revision: i64, fields: Value) -> StoreResult<()>;
}

pub struct MongoProjection(pub Collection<Document>);

#[async_trait]
impl ProjectionStore for MongoProjection {
    async fn put(&self, id: &str, revision: i64, fields: Value) -> StoreResult<()> {
        let mut row = bson::serialize_to_document(&fields)?;
        row.insert("_id", id);
        row.insert("revision", revision);
        let replace = doc! {"$replaceWith":{"$cond":[
            {"$gt":[revision,{"$ifNull":["$revision",0]}]}, {"$literal":row}, "$$ROOT"
        ]}};
        self.0
            .update_one(doc! {"_id":id}, vec![replace])
            .upsert(true)
            .await?;
        Ok(())
    }
}

#[cfg(feature = "elasticsearch")]
pub mod elastic {
    use super::*;
    use reqwest::{Client, StatusCode, Url};

    pub struct ElasticsearchProjection {
        http: Client,
        index: Url,
    }

    impl ElasticsearchProjection {
        /// Use the URL of a concrete index and a client configured with the service credentials.
        pub fn new(http: Client, index: Url) -> StoreResult<Self> {
            if !matches!(index.scheme(), "http" | "https")
                || index.host().is_none()
                || index.path().trim_matches('/').is_empty()
                || index.query().is_some()
                || index.fragment().is_some()
            {
                return Err("expected an Elasticsearch index URL".into());
            }
            Ok(Self { http, index })
        }
    }

    #[async_trait]
    impl ProjectionStore for ElasticsearchProjection {
        async fn put(&self, id: &str, revision: i64, mut fields: Value) -> StoreResult<()> {
            let row = fields.as_object_mut().ok_or("expected a query document")?;
            row.insert("revision".into(), revision.into());
            let mut url = self.index.clone();
            url.path_segments_mut()
                .map_err(|_| "invalid index URL")?
                .pop_if_empty()
                .extend(["_doc", id]);
            let response = self
                .http
                .put(url)
                .query(&[
                    ("version", revision.to_string()),
                    ("version_type", "external".into()),
                ])
                .json(&fields)
                .send()
                .await?;
            let status = response.status();
            if status.is_success() {
                return Ok(());
            }
            if status == StatusCode::CONFLICT {
                let detail: Value = response.json().await?;
                if detail["error"]["type"] == "version_conflict_engine_exception" {
                    return Ok(());
                }
                return Err("Elasticsearch rejected projection update".into());
            }
            response.error_for_status()?;
            Err(format!("Elasticsearch projection update returned HTTP {status}").into())
        }
    }
}
