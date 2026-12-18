//! Versioned, replaceable query documents. Applications supply fields and indexes.
pub use crate::recovery_policy::storage_policy::QueryResult;
use crate::recovery_policy::{command_policy, storage_policy};
use crate::StoreResult;
use async_trait::async_trait;
use mongodb::{
    bson::{self, doc, Document},
    Collection,
};
use serde::de::DeserializeOwned;
use serde_json::Value;

#[async_trait]
pub trait ProjectionStore: Send + Sync {
    /// One document per stream. A late worker cannot replace a newer revision.
    async fn put(&self, id: &str, revision: i64, fields: Value) -> StoreResult<()>;
}

pub struct MongoProjection(pub Collection<Document>);

impl MongoProjection {
    /// Read once by ID. A minimum of zero accepts any positive stored revision.
    /// Only application fields are decoded into `T`. Invalid documents return
    /// an error even when their revision is below the requested minimum.
    // verus-boundary 304433cc027d634634b1688e215fd688794aba3dfdf703f624a6702389922421 Reads a MongoDB document by ID after valid_minimum accepts the requested revision.
    pub async fn get<T: DeserializeOwned>(
        &self,
        id: &str,
        min_revision: i64,
    ) -> StoreResult<QueryResult<T>> {
        if !storage_policy::valid_minimum(min_revision) {
            return Err("minimum projection revision cannot be negative".into());
        }
        let row = self.0.find_one(doc! {"_id": id}).await?;
        decode_query(id, min_revision, row)
    }
}

// verus-boundary 9dd6f76beb8072c6e17df350b30a5c1c98f77f46a896f135f652783b64db07b9 Extracts BSON metadata, checks projection_id and advances, and passes the Serde outcome to query_result.
pub(crate) fn decode_query<T: DeserializeOwned>(
    id: &str,
    min_revision: i64,
    row: Option<Document>,
) -> StoreResult<QueryResult<T>> {
    let decoded = if let Some(mut row) = row {
        if !storage_policy::projection_id(row.get_str("_id")?, id) {
            return Err("projection ID does not match the requested ID".into());
        }
        let revision = row.get_i64("revision")?;
        if !command_policy::advances(0, revision) {
            return Err("stored projection revision must be positive".into());
        }
        row.remove("_id");
        row.remove("revision");
        Some((revision, bson::deserialize_from_document(row)))
    } else {
        None
    };
    Ok(storage_policy::query_result(min_revision, decoded)?)
}

#[async_trait]
impl ProjectionStore for MongoProjection {
    // verus-boundary 90f7d6b286a2b5bfdc5ffb0fc0197bf4082f2017c1230c6225a2d2e27b85d165 Execute the revision predicate and BSON type guard in the same atomic MongoDB replacement.
    async fn put(&self, id: &str, revision: i64, fields: Value) -> StoreResult<()> {
        let mut row = bson::serialize_to_document(&fields)?;
        row.insert("_id", id);
        row.insert("revision", revision);
        let newer = crate::mongo::revision_update_condition(
            revision,
            doc! {"$ifNull":["$revision",0]}.into(),
        );
        // No default: a corrupt version must fail the update, never mask a deletion.
        let valid = doc! {"$or":[
            {"$eq":[{"$type":"$revision"},"missing"]},
            {"$and":[{"$eq":[{"$type":"$revision"},"long"]},{"$gt":["$revision",0]}]}
        ]};
        let replace = doc! {"$replaceWith":{"$switch":{"branches":[
            {"case":valid,"then":{"$cond":[newer, {"$literal":row}, "$$ROOT"]}}
        ]}}};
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

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq, serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Summary {
        shipped: bool,
    }

    #[test]
    fn query_distinguishes_missing_behind_and_ready() -> StoreResult<()> {
        let row = doc! {"_id": "order", "revision": 3_i64, "shipped": true};
        assert_eq!(
            decode_query::<Summary>("order", 0, None)?,
            QueryResult::Missing
        );
        assert_eq!(
            decode_query::<Summary>("order", 4, Some(row.clone()))?,
            QueryResult::Behind { revision: 3 }
        );
        for minimum in [0, 2, 3] {
            assert_eq!(
                decode_query("order", minimum, Some(row.clone()))?,
                QueryResult::Ready {
                    revision: 3,
                    value: Summary { shipped: true },
                }
            );
        }
        Ok(())
    }

    #[test]
    fn corrupt_documents_are_errors_even_when_behind() {
        for row in [
            doc! {"_id": "other", "revision": 1_i64, "shipped": true},
            doc! {"_id": "order", "shipped": true},
            doc! {"_id": "order", "revision": "1", "shipped": true},
            doc! {"_id": "order", "revision": -1_i64, "shipped": true},
            doc! {"_id": "order", "revision": 0_i64, "shipped": true},
            doc! {"_id": "order", "revision": 1_i64, "shipped": "yes"},
        ] {
            assert!(decode_query::<Summary>("order", 2, Some(row)).is_err());
        }
    }
}
