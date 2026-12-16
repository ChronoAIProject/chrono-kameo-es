//! Versioned, replaceable query documents. Applications supply fields and indexes.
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

/// A single read of a versioned projection.
#[derive(Debug, PartialEq, Eq)]
pub enum QueryResult<T> {
    Missing,
    Behind { revision: i64 },
    Ready { revision: i64, value: T },
}

impl MongoProjection {
    /// Read once by ID. A minimum of zero accepts any positive stored revision.
    /// Only application fields are decoded into `T`. Invalid documents return
    /// an error even when their revision is below the requested minimum.
    pub async fn get<T: DeserializeOwned>(
        &self,
        id: &str,
        min_revision: i64,
    ) -> StoreResult<QueryResult<T>> {
        if min_revision < 0 {
            return Err("minimum projection revision cannot be negative".into());
        }
        let row = self.0.find_one(doc! {"_id": id}).await?;
        decode_query(id, min_revision, row)
    }
}

fn decode_query<T: DeserializeOwned>(
    id: &str,
    min_revision: i64,
    row: Option<Document>,
) -> StoreResult<QueryResult<T>> {
    let Some(mut row) = row else {
        return Ok(QueryResult::Missing);
    };
    if row.get_str("_id")? != id {
        return Err("projection ID does not match the requested ID".into());
    }
    let revision = row.get_i64("revision")?;
    if revision <= 0 {
        return Err("stored projection revision must be positive".into());
    }
    row.remove("_id");
    row.remove("revision");
    let value = bson::deserialize_from_document(row)?;
    if revision < min_revision {
        Ok(QueryResult::Behind { revision })
    } else {
        Ok(QueryResult::Ready { revision, value })
    }
}

#[async_trait]
impl ProjectionStore for MongoProjection {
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
        elastic_receipt, elastic_response, external_version_query, ElasticResponse,
    };
    use reqwest::{Client, Url};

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
                        receipt["_id"].as_str() == Some(id),
                        receipt["_version"].as_i64(),
                        revision,
                        matches!(receipt["result"].as_str(), Some("created" | "updated")),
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
                    if detail["error"]["type"] == "version_conflict_engine_exception" {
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
