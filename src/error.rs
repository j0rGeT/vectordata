use thiserror::Error;

pub type Result<T> = std::result::Result<T, VectorDbError>;

#[derive(Error, Debug)]
pub enum VectorDbError {
    #[error("Vector not found: {id}")]
    VectorNotFound { id: String },
    
    #[error("Invalid vector dimension: expected {expected}, got {actual}")]
    InvalidDimension { expected: usize, actual: usize },
    
    #[error("Storage error: {0}")]
    Storage(#[from] std::io::Error),
    
    #[error("Serialization error: {0}")]
    Serialization(#[from] bincode::Error),
    
    #[error("Index error: {0}")]
    Index(String),
    
    #[error("Cluster error: {0}")]
    Cluster(String),
    
    #[error("Cache error: {0}")]
    Cache(String),
    
    #[error("Concurrent operation failed: {0}")]
    Concurrency(String),
    
    #[error("Network error: {0}")]
    Network(#[from] tonic::Status),
    
    #[error("Configuration error: {0}")]
    Config(String),
}