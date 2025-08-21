use std::collections::HashMap;
use std::sync::Arc;
use std::time::SystemTime;
use tokio;
use vectordata::{Config, VectorData, VectorStorage, VectorIndex, SearchQuery, CacheManager};

fn generate_test_vector(id: &str, dimension: usize) -> VectorData {
    VectorData {
        id: id.to_string(),
        vector: (0..dimension).map(|i| (i as f32) / (dimension as f32)).collect(),
        metadata: Some({
            let mut meta = HashMap::new();
            meta.insert("test".to_string(), "true".to_string());
            meta.insert("id".to_string(), id.to_string());
            meta
        }),
        timestamp: SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_secs(),
    }
}

#[tokio::test]
async fn test_storage_basic_operations() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::default();
    let storage = VectorStorage::new(config.storage).await?;
    
    let vector = generate_test_vector("test_1", 512);
    
    storage.insert(vector.clone()).await?;
    
    let retrieved = storage.get(&vector.id).await?;
    assert!(retrieved.is_some());
    assert_eq!(retrieved.unwrap().id, vector.id);
    
    let deleted = storage.delete(&vector.id).await?;
    assert!(deleted);
    
    let not_found = storage.get(&vector.id).await?;
    assert!(not_found.is_none());
    
    Ok(())
}

#[tokio::test]
async fn test_hot_cold_separation() -> Result<(), Box<dyn std::error::Error>> {
    let mut config = Config::default();
    config.storage.hot_storage_size_mb = 1;
    
    let storage = VectorStorage::new(config.storage).await?;
    
    let mut vectors = Vec::new();
    for i in 0..100 {
        let vector = generate_test_vector(&format!("vector_{}", i), 512);
        vectors.push(vector.clone());
        storage.insert(vector).await?;
    }
    
    let stats = storage.get_stats().await;
    assert!(stats.total_vectors == 100);
    
    for vector in &vectors[0..10] {
        let retrieved = storage.get(&vector.id).await?;
        assert!(retrieved.is_some());
    }
    
    Ok(())
}

#[tokio::test]
async fn test_batch_operations() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::default();
    let storage = VectorStorage::new(config.storage).await?;
    
    let vectors: Vec<VectorData> = (0..50)
        .map(|i| generate_test_vector(&format!("batch_{}", i), 512))
        .collect();
    
    storage.batch_insert(vectors.clone()).await?;
    
    for vector in &vectors {
        let retrieved = storage.get(&vector.id).await?;
        assert!(retrieved.is_some());
        assert_eq!(retrieved.unwrap().id, vector.id);
    }
    
    Ok(())
}

#[tokio::test]
async fn test_index_operations() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::default();
    let storage = Arc::new(VectorStorage::new(config.storage).await?);
    let index = VectorIndex::new(config.index, storage);
    
    let vectors: Vec<VectorData> = (0..20)
        .map(|i| generate_test_vector(&format!("index_{}", i), 512))
        .collect();
    
    for vector in &vectors {
        index.insert(vector.clone()).await?;
    }
    
    let query = SearchQuery {
        vector: vectors[0].vector.clone(),
        k: 5,
        filter: None,
        threshold: None,
    };
    
    let results = index.search(&query).await?;
    assert!(!results.is_empty());
    assert!(results.len() <= 5);
    assert_eq!(results[0].id, vectors[0].id);
    
    let deleted = index.delete(&vectors[0].id).await?;
    assert!(deleted);
    
    let stats = index.get_stats().await;
    assert_eq!(stats.total_vectors, vectors.len() - 1);
    
    Ok(())
}

#[tokio::test]
async fn test_search_with_filters() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::default();
    let storage = Arc::new(VectorStorage::new(config.storage).await?);
    let index = VectorIndex::new(config.index, storage);
    
    let mut vectors = Vec::new();
    for i in 0..20 {
        let mut vector = generate_test_vector(&format!("filter_{}", i), 512);
        if let Some(ref mut meta) = vector.metadata {
            meta.insert("category".to_string(), if i % 2 == 0 { "even".to_string() } else { "odd".to_string() });
        }
        vectors.push(vector.clone());
        index.insert(vector).await?;
    }
    
    let mut filter = HashMap::new();
    filter.insert("category".to_string(), "even".to_string());
    
    let query = SearchQuery {
        vector: vectors[0].vector.clone(),
        k: 10,
        filter: Some(filter),
        threshold: None,
    };
    
    let results = index.search(&query).await?;
    assert!(!results.is_empty());
    
    for result in results {
        if let Some(metadata) = result.metadata {
            assert_eq!(metadata.get("category"), Some(&"even".to_string()));
        }
    }
    
    Ok(())
}

#[tokio::test]
async fn test_cache_operations() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::default();
    let cache = CacheManager::new(config.cache);
    
    let vector = generate_test_vector("cache_test", 512);
    
    let not_found = cache.get_vector(&vector.id).await;
    assert!(not_found.is_none());
    
    cache.put_vector(vector.clone()).await;
    
    let found = cache.get_vector(&vector.id).await;
    assert!(found.is_some());
    assert_eq!(found.unwrap().id, vector.id);
    
    cache.invalidate_vector(&vector.id).await;
    let after_invalidate = cache.get_vector(&vector.id).await;
    assert!(after_invalidate.is_none());
    
    Ok(())
}

#[tokio::test]
async fn test_query_cache() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::default();
    let cache = CacheManager::new(config.cache);
    
    let query = SearchQuery {
        vector: vec![1.0, 2.0, 3.0],
        k: 5,
        filter: None,
        threshold: None,
    };
    
    let not_found = cache.get_query_result(&query).await;
    assert!(not_found.is_none());
    
    let results = vec![
        vectordata::SearchResult {
            id: "result_1".to_string(),
            score: 0.9,
            metadata: None,
        }
    ];
    
    cache.put_query_result(&query, results.clone()).await;
    
    let found = cache.get_query_result(&query).await;
    assert!(found.is_some());
    assert_eq!(found.unwrap().len(), 1);
    
    Ok(())
}

#[tokio::test]
async fn test_concurrent_operations() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::default();
    let storage = Arc::new(VectorStorage::new(config.storage).await?);
    let index = Arc::new(VectorIndex::new(config.index, storage));
    
    let vectors: Vec<VectorData> = (0..100)
        .map(|i| generate_test_vector(&format!("concurrent_{}", i), 512))
        .collect();
    
    let mut handles = Vec::new();
    
    for vector in vectors.clone() {
        let index_clone = Arc::clone(&index);
        let handle = tokio::spawn(async move {
            index_clone.insert(vector).await.unwrap();
        });
        handles.push(handle);
    }
    
    for handle in handles {
        handle.await?;
    }
    
    let stats = index.get_stats().await;
    assert_eq!(stats.total_vectors, vectors.len());
    
    let mut search_handles = Vec::new();
    
    for i in 0..50 {
        let index_clone = Arc::clone(&index);
        let query = SearchQuery {
            vector: vectors[i % vectors.len()].vector.clone(),
            k: 5,
            filter: None,
            threshold: None,
        };
        
        let handle = tokio::spawn(async move {
            index_clone.search(&query).await.unwrap()
        });
        search_handles.push(handle);
    }
    
    for handle in search_handles {
        let results = handle.await?;
        assert!(!results.is_empty());
    }
    
    Ok(())
}