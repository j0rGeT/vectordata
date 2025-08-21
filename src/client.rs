use crate::{error::*, types::*};
use std::time::Duration;
use tonic::transport::Channel;

pub mod vectordb {
    tonic::include_proto!("vectordb");
}

use vectordb::{
    vector_service_client::VectorServiceClient,
    *,
};

pub struct VectorClient {
    client: VectorServiceClient<Channel>,
}

impl VectorClient {
    pub async fn connect(endpoint: &str) -> Result<Self> {
        let channel = Channel::from_shared(endpoint.to_string())
            .map_err(|e| VectorDbError::Config(format!("Invalid endpoint: {}", e)))?
            .timeout(Duration::from_secs(30))
            .connect()
            .await
            .map_err(|e| VectorDbError::Network(tonic::Status::unavailable(e.to_string())))?;

        let client = VectorServiceClient::new(channel)
            .max_decoding_message_size(64 * 1024 * 1024)
            .max_encoding_message_size(64 * 1024 * 1024);

        Ok(Self { client })
    }

    pub async fn insert(&mut self, data: VectorData) -> Result<bool> {
        let request = tonic::Request::new(InsertRequest {
            data: Some(convert_vector_data_to_proto(data)),
        });

        let response = self.client.insert(request).await?.into_inner();
        
        if response.success {
            Ok(true)
        } else {
            Err(VectorDbError::Storage(std::io::Error::new(
                std::io::ErrorKind::Other,
                response.error.unwrap_or_default(),
            )))
        }
    }

    pub async fn batch_insert(&mut self, vectors: Vec<VectorData>) -> Result<u32> {
        let proto_vectors: Vec<vectordb::VectorData> = vectors
            .into_iter()
            .map(convert_vector_data_to_proto)
            .collect();

        let request = tonic::Request::new(BatchInsertRequest {
            vectors: proto_vectors,
        });

        let response = self.client.batch_insert(request).await?.into_inner();
        
        if response.success {
            Ok(response.inserted_count)
        } else {
            Err(VectorDbError::Storage(std::io::Error::new(
                std::io::ErrorKind::Other,
                response.error.unwrap_or_default(),
            )))
        }
    }

    pub async fn search(&mut self, query: SearchQuery) -> Result<Vec<SearchResult>> {
        let request = tonic::Request::new(convert_search_query_to_proto(query));
        let response = self.client.search(request).await?.into_inner();

        if let Some(error) = response.error {
            return Err(VectorDbError::Storage(std::io::Error::new(
                std::io::ErrorKind::Other,
                error,
            )));
        }

        let results: Vec<SearchResult> = response
            .results
            .into_iter()
            .map(convert_proto_to_search_result)
            .collect();

        Ok(results)
    }

    pub async fn delete(&mut self, id: &VectorId) -> Result<bool> {
        let request = tonic::Request::new(DeleteRequest {
            id: id.clone(),
        });

        let response = self.client.delete(request).await?.into_inner();
        
        if response.success {
            Ok(response.found)
        } else {
            Err(VectorDbError::Storage(std::io::Error::new(
                std::io::ErrorKind::Other,
                response.error.unwrap_or_default(),
            )))
        }
    }

    pub async fn get_stats(&mut self) -> Result<IndexStats> {
        let request = tonic::Request::new(GetStatsRequest {});
        let response = self.client.get_stats(request).await?.into_inner();

        if let Some(error) = response.error {
            return Err(VectorDbError::Storage(std::io::Error::new(
                std::io::ErrorKind::Other,
                error,
            )));
        }

        let stats = response.stats.ok_or_else(|| {
            VectorDbError::Storage(std::io::Error::new(
                std::io::ErrorKind::Other,
                "No stats returned",
            ))
        })?;

        Ok(IndexStats {
            total_vectors: stats.total_vectors as usize,
            dimension: stats.dimension as usize,
            memory_usage: stats.memory_usage as usize,
            hot_vectors: stats.hot_vectors as usize,
            cold_vectors: stats.cold_vectors as usize,
        })
    }

    pub async fn health_check(&mut self) -> Result<bool> {
        let request = tonic::Request::new(HealthCheckRequest {});
        let response = self.client.health_check(request).await?.into_inner();
        Ok(response.healthy)
    }
}

fn convert_vector_data_to_proto(data: VectorData) -> vectordb::VectorData {
    vectordb::VectorData {
        id: data.id,
        vector: Some(vectordb::Vector {
            values: data.vector,
        }),
        metadata: data.metadata.map(|m| vectordb::Metadata { fields: m }),
        timestamp: data.timestamp,
    }
}

fn convert_search_query_to_proto(query: SearchQuery) -> SearchRequest {
    SearchRequest {
        query_vector: Some(vectordb::Vector {
            values: query.vector,
        }),
        k: query.k as u32,
        filter: query.filter.map(|f| vectordb::Metadata { fields: f }),
        threshold: query.threshold,
    }
}

fn convert_proto_to_search_result(proto: vectordb::SearchResult) -> SearchResult {
    SearchResult {
        id: proto.id,
        score: proto.score,
        metadata: proto.metadata.map(|m| m.fields),
    }
}