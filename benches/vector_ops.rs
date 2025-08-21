use criterion::{black_box, criterion_group, criterion_main, Criterion, BenchmarkId};
use std::collections::HashMap;
use std::time::SystemTime;
use tokio::runtime::Runtime;
use vectordata::{Config, VectorData, VectorStorage, VectorIndex, SearchQuery};

fn generate_random_vector(dimension: usize) -> Vec<f32> {
    (0..dimension).map(|_| rand::random::<f32>()).collect()
}

fn generate_test_vectors(count: usize, dimension: usize) -> Vec<VectorData> {
    (0..count)
        .map(|i| VectorData {
            id: format!("vector_{}", i),
            vector: generate_random_vector(dimension),
            metadata: Some({
                let mut meta = HashMap::new();
                meta.insert("category".to_string(), format!("cat_{}", i % 10));
                meta.insert("index".to_string(), i.to_string());
                meta
            }),
            timestamp: SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_secs(),
        })
        .collect()
}

fn bench_storage_operations(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    
    let mut group = c.benchmark_group("storage_operations");
    
    for vector_count in [100, 1000, 10000].iter() {
        let config = Config::default();
        let storage = rt.block_on(async {
            VectorStorage::new(config.storage).await.unwrap()
        });
        
        let vectors = generate_test_vectors(*vector_count, 512);
        
        group.bench_with_input(
            BenchmarkId::new("insert", vector_count),
            vector_count,
            |b, _| {
                b.to_async(&rt).iter(|| async {
                    for vector in &vectors {
                        storage.insert(black_box(vector.clone())).await.unwrap();
                    }
                })
            },
        );
        
        rt.block_on(async {
            for vector in &vectors {
                storage.insert(vector.clone()).await.unwrap();
            }
        });
        
        group.bench_with_input(
            BenchmarkId::new("get", vector_count),
            vector_count,
            |b, _| {
                b.to_async(&rt).iter(|| async {
                    for vector in &vectors {
                        storage.get(black_box(&vector.id)).await.unwrap();
                    }
                })
            },
        );
        
        group.bench_with_input(
            BenchmarkId::new("batch_insert", vector_count),
            vector_count,
            |b, _| {
                b.to_async(&rt).iter(|| async {
                    storage.batch_insert(black_box(vectors.clone())).await.unwrap();
                })
            },
        );
    }
    
    group.finish();
}

fn bench_index_operations(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    
    let mut group = c.benchmark_group("index_operations");
    
    for vector_count in [100, 1000, 5000].iter() {
        let config = Config::default();
        let storage = rt.block_on(async {
            std::sync::Arc::new(VectorStorage::new(config.storage).await.unwrap())
        });
        let index = std::sync::Arc::new(VectorIndex::new(config.index, storage));
        
        let vectors = generate_test_vectors(*vector_count, 512);
        
        rt.block_on(async {
            for vector in &vectors {
                index.insert(vector.clone()).await.unwrap();
            }
        });
        
        let query_vector = generate_random_vector(512);
        let query = SearchQuery {
            vector: query_vector,
            k: 10,
            filter: None,
            threshold: None,
        };
        
        group.bench_with_input(
            BenchmarkId::new("search", vector_count),
            vector_count,
            |b, _| {
                b.to_async(&rt).iter(|| async {
                    index.search(black_box(&query)).await.unwrap();
                })
            },
        );
        
        group.bench_with_input(
            BenchmarkId::new("insert", vector_count),
            vector_count,
            |b, _| {
                let test_vector = VectorData {
                    id: "test_insert".to_string(),
                    vector: generate_random_vector(512),
                    metadata: None,
                    timestamp: SystemTime::now()
                        .duration_since(SystemTime::UNIX_EPOCH)
                        .unwrap()
                        .as_secs(),
                };
                
                b.to_async(&rt).iter(|| async {
                    index.insert(black_box(test_vector.clone())).await.unwrap();
                    index.delete(black_box(&test_vector.id)).await.unwrap();
                })
            },
        );
    }
    
    group.finish();
}

fn bench_concurrent_operations(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    
    let mut group = c.benchmark_group("concurrent_operations");
    
    for concurrency in [1, 10, 50, 100].iter() {
        let config = Config::default();
        let storage = rt.block_on(async {
            std::sync::Arc::new(VectorStorage::new(config.storage).await.unwrap())
        });
        let index = std::sync::Arc::new(VectorIndex::new(config.index, storage));
        
        let vectors = generate_test_vectors(1000, 512);
        rt.block_on(async {
            for vector in &vectors {
                index.insert(vector.clone()).await.unwrap();
            }
        });
        
        group.bench_with_input(
            BenchmarkId::new("concurrent_search", concurrency),
            concurrency,
            |b, &concurrency| {
                b.to_async(&rt).iter(|| async {
                    let mut handles = Vec::new();
                    
                    for _ in 0..concurrency {
                        let index_clone = std::sync::Arc::clone(&index);
                        let query = SearchQuery {
                            vector: generate_random_vector(512),
                            k: 10,
                            filter: None,
                            threshold: None,
                        };
                        
                        let handle = tokio::spawn(async move {
                            index_clone.search(&query).await.unwrap()
                        });
                        handles.push(handle);
                    }
                    
                    for handle in handles {
                        handle.await.unwrap();
                    }
                })
            },
        );
    }
    
    group.finish();
}

criterion_group!(
    benches,
    bench_storage_operations,
    bench_index_operations,
    bench_concurrent_operations
);
criterion_main!(benches);