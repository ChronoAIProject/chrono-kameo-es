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
    // verus-boundary 3ca7755a1d6e3b4ae4f2c6b64727d87d4deb9d89539eec38c1782190b1d583ea Serializes application JSON to BSON and sends the guarded MongoDB projection update.
    async fn put(&self, id: &str, revision: i64, fields: Value) -> StoreResult<()> {
        let mut row = bson::serialize_to_document(&fields)?;
        row.insert("_id", id);
        row.insert("revision", revision);
        let newer = crate::mongo::revision_update_condition(
            revision,
            doc! {"$ifNull":["$revision",0]}.into(),
        );
        let replace = doc! {"$replaceWith":{"$cond":[
            newer, {"$literal":row}, "$$ROOT"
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
    use crate::recovery_policy::storage_policy::{
        elastic_index, elastic_receipt, elastic_response, elastic_version_conflict,
        external_version_query, ElasticResponse,
    };
    use reqwest::{Client, Url};

    pub struct ElasticsearchProjection {
        http: Client,
        index: Url,
    }

    impl ElasticsearchProjection {
        /// Use the URL of a concrete index and a client configured with the service credentials.
        // verus-boundary 5ed7213fec678140e902955ba31f05905952c9ebb2c03a5f5a698d4374f3f19b Extracts URL components for elastic_index and retains the authenticated HTTP client.
        pub fn new(http: Client, index: Url) -> StoreResult<Self> {
            if !elastic_index(
                index.scheme(),
                index.host().is_some(),
                !index.path().trim_matches('/').is_empty(),
                index.query().is_some(),
                index.fragment().is_some(),
            ) {
                return Err("expected an Elasticsearch index URL".into());
            }
            Ok(Self { http, index })
        }
    }

    #[async_trait]
    impl ProjectionStore for ElasticsearchProjection {
        // verus-boundary de419c2c17d582ead0f2ff06e295f8179c55b143a60693d173da022c05d2b18e Executes the external_version_query request and decodes JSON for elastic_response, elastic_receipt and elastic_version_conflict.
        async fn put(&self, id: &str, revision: i64, mut fields: Value) -> StoreResult<()> {
            let row = fields.as_object_mut().ok_or("expected a query document")?;
            row.insert("revision".into(), revision.into());
            let mut url = self.index.clone();
            url.path_segments_mut()
                .map_err(|_| "invalid index URL")?
                .pop_if_empty()
                .extend(["_doc", id]);
            url.query_pairs_mut()
                .extend_pairs(external_version_query(&revision.to_string()));
            let response = self.http.put(url.clone()).json(&fields).send().await?;
            let status = response.status();
            match elastic_response(response.url() == &url, status.as_u16()) {
                ElasticResponse::Redirect => {
                    Err("Elasticsearch projection update followed a redirect".into())
                }
                ElasticResponse::Receipt => {
                    let receipt: Value = response.json().await?;
                    if elastic_receipt(
                        id,
                        receipt["_id"].as_str(),
                        receipt["_version"].as_i64(),
                        revision,
                        receipt["result"].as_str(),
                    ) {
                        Ok(())
                    } else {
                        Err(
                            "Elasticsearch did not confirm the requested document and version"
                                .into(),
                        )
                    }
                }
                ElasticResponse::Conflict => {
                    let detail: Value = response.json().await?;
                    if elastic_version_conflict(detail["error"]["type"].as_str()) {
                        Ok(())
                    } else {
                        Err("Elasticsearch rejected projection update".into())
                    }
                }
                ElasticResponse::HttpError => {
                    response.error_for_status()?;
                    Err(format!("Elasticsearch projection update returned HTTP {status}").into())
                }
            }
        }
    }
}
