use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub server: ServerConfig,
    pub storage: StorageConfig,
    pub index: IndexConfig,
    pub cluster: ClusterConfig,
    pub cache: CacheConfig,
    pub performance: PerformanceConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    pub host: String,
    pub port: u16,
    pub max_concurrent_connections: usize,
    pub request_timeout: Duration,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageConfig {
    pub data_dir: String,
    pub hot_storage_size_mb: usize,
    pub warm_storage_size_mb: usize,
    pub compression_enabled: bool,
    pub backup_enabled: bool,
    pub backup_interval: Duration,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexConfig {
    pub index_type: String,
    pub dimension: usize,
    pub ef_construction: usize,
    pub m: usize,
    pub max_m: usize,
    pub max_m0: usize,
    pub ml: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterConfig {
    pub node_id: String,
    pub etcd_endpoints: Vec<String>,
    pub heartbeat_interval: Duration,
    pub replication_factor: usize,
    pub shard_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CacheConfig {
    pub enabled: bool,
    pub size_mb: usize,
    pub ttl: Duration,
    pub eviction_policy: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PerformanceConfig {
    pub max_concurrent_operations: usize,
    pub batch_size: usize,
    pub prefetch_enabled: bool,
    pub async_write_enabled: bool,
    pub compression_level: u8,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            server: ServerConfig {
                host: "0.0.0.0".to_string(),
                port: 8080,
                max_concurrent_connections: 1000,
                request_timeout: Duration::from_secs(30),
            },
            storage: StorageConfig {
                data_dir: "./data".to_string(),
                hot_storage_size_mb: 1024,
                warm_storage_size_mb: 4096,
                compression_enabled: true,
                backup_enabled: true,
                backup_interval: Duration::from_secs(3600),
            },
            index: IndexConfig {
                index_type: "hnsw".to_string(),
                dimension: 512,
                ef_construction: 200,
                m: 16,
                max_m: 16,
                max_m0: 32,
                ml: 1.0 / (2.0_f64.ln()),
            },
            cluster: ClusterConfig {
                node_id: uuid::Uuid::new_v4().to_string(),
                etcd_endpoints: vec!["http://localhost:2379".to_string()],
                heartbeat_interval: Duration::from_secs(10),
                replication_factor: 3,
                shard_count: 16,
            },
            cache: CacheConfig {
                enabled: true,
                size_mb: 512,
                ttl: Duration::from_secs(3600),
                eviction_policy: "lru".to_string(),
            },
            performance: PerformanceConfig {
                max_concurrent_operations: 50,
                batch_size: 100,
                prefetch_enabled: true,
                async_write_enabled: true,
                compression_level: 6,
            },
        }
    }
}