use crate::{error::*, types::*, config::*, storage::VectorStorage, index::VectorIndex, cache::CacheManager};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH, Instant};
use tokio::sync::{Semaphore, RwLock};
use tonic::{transport::Server, Request, Response, Status};
use uuid::Uuid;

pub mod vectordb {
    tonic::include_proto!("vectordb");
}

use vectordb::{
    vector_service_server::{VectorService, VectorServiceServer},
    *,
};

pub struct VectorServer {
    config: Config,
    storage: Arc<VectorStorage>,
    index: Arc<VectorIndex>,
    cache: Arc<CacheManager>,
    concurrency_limiter: Arc<Semaphore>,
    stats: Arc<RwLock<ServerStats>>,
}

#[derive(Debug, Clone, Default)]
struct ServerStats {
    requests_handled: u64,
    total_request_time: u64,
    active_connections: u64,
    errors: u64,
}

impl VectorServer {
    pub async fn new(config: Config) -> Result<Self> {
        let storage = Arc::new(VectorStorage::new(config.storage.clone()).await?);
        let index = Arc::new(VectorIndex::new(config.index.clone(), Arc::clone(&storage)));
        let cache = Arc::new(CacheManager::new(config.cache.clone()));
        
        let concurrency_limiter = Arc::new(Semaphore::new(config.performance.max_concurrent_operations));
        
        Ok(Self {
            config,
            storage,
            index,
            cache,
            concurrency_limiter,
            stats: Arc::new(RwLock::new(ServerStats::default())),
        })
    }

    pub async fn start(&self, host: &str, port: u16) -> Result<()> {
        let addr = format!("{}:{}", host, port).parse()
            .map_err(|e| VectorDbError::Config(format!("Invalid address: {}", e)))?;

        let service = VectorServiceServer::new(self.clone())
            .max_decoding_message_size(64 * 1024 * 1024)
            .max_encoding_message_size(64 * 1024 * 1024);

        log::info!("Vector database server starting on {}", addr);

        Server::builder()
            .add_service(service)
            .serve(addr)
            .await
            .map_err(|e| VectorDbError::Network(Status::internal(e.to_string())))?;

        Ok(())
    }

    async fn acquire_permit(&self) -> Result<tokio::sync::SemaphorePermit> {
        self.concurrency_limiter
            .acquire()
            .await
            .map_err(|e| VectorDbError::Concurrency(e.to_string()))
    }

    async fn update_stats<F, R>(&self, operation: F) -> Result<R>
    where
        F: std::future::Future<Output = Result<R>>,
    {
        let start = Instant::now();
        let result = operation.await;
        let duration = start.elapsed();

        let mut stats = self.stats.write().await;
        stats.requests_handled += 1;
        stats.total_request_time += duration.as_millis() as u64;
        
        if result.is_err() {
            stats.errors += 1;
        }

        result
    }
}

impl Clone for VectorServer {
    fn clone(&self) -> Self {
        Self {
            config: self.config.clone(),
            storage: Arc::clone(&self.storage),
            index: Arc::clone(&self.index),
            cache: Arc::clone(&self.cache),
            concurrency_limiter: Arc::clone(&self.concurrency_limiter),
            stats: Arc::clone(&self.stats),
        }
    }
}

#[tonic::async_trait]
impl VectorService for VectorServer {
    async fn insert(&self, request: Request<InsertRequest>) -> std::result::Result<Response<InsertResponse>, Status> {
        let _permit = self.acquire_permit().await.map_err(|e| Status::resource_exhausted(e.to_string()))?;
        
        let result = self.update_stats(async {
            let req = request.into_inner();
            let data = convert_proto_to_vector_data(req.data.ok_or(VectorDbError::Config("Missing vector data".to_string()))?)?;
            
            if let Some(cached) = self.cache.get_vector(&data.id).await {
                return Ok(InsertResponse {
                    success: true,
                    error: None,
                });
            }

            self.index.insert(data.clone()).await?;
            self.cache.put_vector(data).await;
            
            Ok(InsertResponse {
                success: true,
                error: None,
            })
        }).await;

        match result {
            Ok(response) => Ok(Response::new(response)),
            Err(e) => Ok(Response::new(InsertResponse {
                success: false,
                error: Some(e.to_string()),
            })),
        }
    }

    async fn batch_insert(&self, request: Request<BatchInsertRequest>) -> std::result::Result<Response<BatchInsertResponse>, Status> {
        let _permit = self.acquire_permit().await.map_err(|e| Status::resource_exhausted(e.to_string()))?;
        
        let result = self.update_stats(async {
            let req = request.into_inner();
            let mut vectors = Vec::new();
            
            for proto_data in req.vectors {
                let data = convert_proto_to_vector_data(proto_data)?;
                vectors.push(data);
            }
            
            let count = vectors.len();
            self.index.batch_insert(vectors.clone()).await?;
            
            for data in vectors {
                self.cache.put_vector(data).await;
            }
            
            Ok(BatchInsertResponse {
                success: true,
                error: None,
                inserted_count: count as u32,
            })
        }).await;

        match result {
            Ok(response) => Ok(Response::new(response)),
            Err(e) => Ok(Response::new(BatchInsertResponse {
                success: false,
                error: Some(e.to_string()),
                inserted_count: 0,
            })),
        }
    }

    async fn search(&self, request: Request<SearchRequest>) -> std::result::Result<Response<SearchResponse>, Status> {
        let _permit = self.acquire_permit().await.map_err(|e| Status::resource_exhausted(e.to_string()))?;
        
        let start_time = Instant::now();
        
        let result = self.update_stats(async {
            let req = request.into_inner();
            let query = convert_proto_to_search_query(req)?;
            
            if let Some(cached_results) = self.cache.get_query_result(&query).await {
                return Ok(SearchResponse {
                    results: cached_results.into_iter().map(convert_search_result_to_proto).collect(),
                    error: None,
                    search_time_ms: start_time.elapsed().as_millis() as u64,
                });
            }

            let results = self.index.search(&query).await?;
            
            self.cache.put_query_result(&query, results.clone()).await;
            
            Ok(SearchResponse {
                results: results.into_iter().map(convert_search_result_to_proto).collect(),
                error: None,
                search_time_ms: start_time.elapsed().as_millis() as u64,
            })
        }).await;

        match result {
            Ok(response) => Ok(Response::new(response)),
            Err(e) => Ok(Response::new(SearchResponse {
                results: vec![],
                error: Some(e.to_string()),
                search_time_ms: start_time.elapsed().as_millis() as u64,
            })),
        }
    }

    async fn delete(&self, request: Request<DeleteRequest>) -> std::result::Result<Response<DeleteResponse>, Status> {
        let _permit = self.acquire_permit().await.map_err(|e| Status::resource_exhausted(e.to_string()))?;
        
        let result = self.update_stats(async {
            let req = request.into_inner();
            let found = self.index.delete(&req.id).await?;
            self.cache.invalidate_vector(&req.id).await;
            
            Ok(DeleteResponse {
                found,
                success: true,
                error: None,
            })
        }).await;

        match result {
            Ok(response) => Ok(Response::new(response)),
            Err(e) => Ok(Response::new(DeleteResponse {
                found: false,
                success: false,
                error: Some(e.to_string()),
            })),
        }
    }

    async fn get_stats(&self, _request: Request<GetStatsRequest>) -> std::result::Result<Response<GetStatsResponse>, Status> {
        let result = self.update_stats(async {
            let stats = self.index.get_stats().await;
            
            Ok(GetStatsResponse {
                stats: Some(vectordb::IndexStats {
                    total_vectors: stats.total_vectors as u64,
                    dimension: stats.dimension as u32,
                    memory_usage: stats.memory_usage as u64,
                    hot_vectors: stats.hot_vectors as u64,
                    cold_vectors: stats.cold_vectors as u64,
                }),
                error: None,
            })
        }).await;

        match result {
            Ok(response) => Ok(Response::new(response)),
            Err(e) => Ok(Response::new(GetStatsResponse {
                stats: None,
                error: Some(e.to_string()),
            })),
        }
    }

    async fn health_check(&self, _request: Request<HealthCheckRequest>) -> std::result::Result<Response<HealthCheckResponse>, Status> {
        Ok(Response::new(HealthCheckResponse {
            healthy: true,
            status: "OK".to_string(),
        }))
    }
}

fn convert_proto_to_vector_data(proto: vectordb::VectorData) -> Result<VectorData> {
    let timestamp = if proto.timestamp == 0 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
    } else {
        proto.timestamp
    };

    let metadata = proto.metadata.map(|m| m.fields);

    Ok(VectorData {
        id: proto.id,
        vector: proto.vector.ok_or(VectorDbError::Config("Missing vector".to_string()))?.values,
        metadata,
        timestamp,
    })
}

fn convert_proto_to_search_query(proto: SearchRequest) -> Result<SearchQuery> {
    let filter = proto.filter.map(|f| f.fields);
    
    Ok(SearchQuery {
        vector: proto.query_vector.ok_or(VectorDbError::Config("Missing query vector".to_string()))?.values,
        k: proto.k as usize,
        filter,
        threshold: proto.threshold,
    })
}

fn convert_search_result_to_proto(result: SearchResult) -> vectordb::SearchResult {
    vectordb::SearchResult {
        id: result.id,
        score: result.score,
        metadata: result.metadata.map(|m| vectordb::Metadata { fields: m }),
    }
}