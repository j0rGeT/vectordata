use crate::{error::*, types::*, config::CacheConfig};
use dashmap::DashMap;
use lru::LruCache;
use std::hash::{Hash, Hasher};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::RwLock;

#[derive(Debug, Clone)]
struct CacheEntry<T> {
    value: T,
    created_at: Instant,
    access_count: u64,
    last_accessed: Instant,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct QueryCacheKey {
    vector_hash: u64,
    k: usize,
    filter_hash: Option<u64>,
    threshold: Option<u32>,
}

impl QueryCacheKey {
    fn new(query: &SearchQuery) -> Self {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        for &val in &query.vector {
            val.to_bits().hash(&mut hasher);
        }
        let vector_hash = hasher.finish();

        let filter_hash = query.filter.as_ref().map(|filter| {
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            let mut items: Vec<_> = filter.iter().collect();
            items.sort_by_key(|(k, _)| *k);
            for (k, v) in items {
                k.hash(&mut hasher);
                v.hash(&mut hasher);
            }
            hasher.finish()
        });

        let threshold = query.threshold.map(|t| t.to_bits());

        Self {
            vector_hash,
            k: query.k,
            filter_hash,
            threshold,
        }
    }
}

pub struct CacheManager {
    config: CacheConfig,
    vector_cache: Arc<DashMap<VectorId, CacheEntry<VectorData>>>,
    query_cache: Arc<Mutex<LruCache<QueryCacheKey, CacheEntry<Vec<SearchResult>>>>>,
    stats: Arc<RwLock<CacheStats>>,
}

#[derive(Debug, Clone, Default)]
pub struct CacheStats {
    pub vector_hits: u64,
    pub vector_misses: u64,
    pub query_hits: u64,
    pub query_misses: u64,
    pub evictions: u64,
    pub total_size: usize,
}

impl CacheManager {
    pub fn new(config: CacheConfig) -> Self {
        let query_cache_size = NonZeroUsize::new((config.size_mb * 1024 * 1024) / 4)
            .unwrap_or(NonZeroUsize::new(1).unwrap());
        
        Self {
            config,
            vector_cache: Arc::new(DashMap::new()),
            query_cache: Arc::new(Mutex::new(LruCache::new(query_cache_size))),
            stats: Arc::new(RwLock::new(CacheStats::default())),
        }
    }

    pub async fn get_vector(&self, id: &VectorId) -> Option<VectorData> {
        if !self.config.enabled {
            return None;
        }

        if let Some(entry) = self.vector_cache.get_mut(id) {
            if !self.is_expired(&entry.created_at) {
                entry.access_count += 1;
                entry.last_accessed = Instant::now();
                
                let mut stats = self.stats.write().await;
                stats.vector_hits += 1;
                
                return Some(entry.value.clone());
            } else {
                drop(entry);
                self.vector_cache.remove(id);
                
                let mut stats = self.stats.write().await;
                stats.evictions += 1;
            }
        }

        let mut stats = self.stats.write().await;
        stats.vector_misses += 1;
        None
    }

    pub async fn put_vector(&self, data: VectorData) {
        if !self.config.enabled {
            return;
        }

        let entry = CacheEntry {
            value: data.clone(),
            created_at: Instant::now(),
            access_count: 1,
            last_accessed: Instant::now(),
        };

        self.vector_cache.insert(data.id, entry);
        self.evict_if_needed().await;
    }

    pub async fn get_query_result(&self, query: &SearchQuery) -> Option<Vec<SearchResult>> {
        if !self.config.enabled {
            return None;
        }

        let key = QueryCacheKey::new(query);
        let mut cache = self.query_cache.lock().unwrap();
        
        if let Some(entry) = cache.get_mut(&key) {
            if !self.is_expired(&entry.created_at) {
                entry.access_count += 1;
                entry.last_accessed = Instant::now();
                
                tokio::spawn({
                    let stats = Arc::clone(&self.stats);
                    async move {
                        let mut stats = stats.write().await;
                        stats.query_hits += 1;
                    }
                });
                
                return Some(entry.value.clone());
            } else {
                cache.pop(&key);
                
                tokio::spawn({
                    let stats = Arc::clone(&self.stats);
                    async move {
                        let mut stats = stats.write().await;
                        stats.evictions += 1;
                    }
                });
            }
        }

        tokio::spawn({
            let stats = Arc::clone(&self.stats);
            async move {
                let mut stats = stats.write().await;
                stats.query_misses += 1;
            }
        });
        
        None
    }

    pub async fn put_query_result(&self, query: &SearchQuery, results: Vec<SearchResult>) {
        if !self.config.enabled {
            return;
        }

        let key = QueryCacheKey::new(query);
        let entry = CacheEntry {
            value: results,
            created_at: Instant::now(),
            access_count: 1,
            last_accessed: Instant::now(),
        };

        let mut cache = self.query_cache.lock().unwrap();
        cache.put(key, entry);
    }

    pub async fn invalidate_vector(&self, id: &VectorId) {
        self.vector_cache.remove(id);
        
        let mut cache = self.query_cache.lock().unwrap();
        cache.clear();
    }

    pub async fn clear(&self) {
        self.vector_cache.clear();
        
        let mut cache = self.query_cache.lock().unwrap();
        cache.clear();
        
        let mut stats = self.stats.write().await;
        *stats = CacheStats::default();
    }

    pub async fn get_stats(&self) -> CacheStats {
        let stats = self.stats.read().await.clone();
        let vector_size = self.vector_cache.len();
        let query_size = self.query_cache.lock().unwrap().len();
        
        CacheStats {
            total_size: vector_size + query_size,
            ..stats
        }
    }

    async fn evict_if_needed(&self) {
        let current_size = self.estimate_size();
        let max_size = self.config.size_mb * 1024 * 1024;
        
        if current_size > max_size {
            self.evict_lru_vectors().await;
        }
    }

    async fn evict_lru_vectors(&self) {
        let mut candidates = Vec::new();
        
        for entry in self.vector_cache.iter() {
            candidates.push((
                entry.key().clone(),
                entry.value().last_accessed,
                entry.value().access_count,
            ));
        }

        candidates.sort_by(|a, b| {
            a.1.cmp(&b.1).then(a.2.cmp(&b.2))
        });

        let evict_count = candidates.len() / 4;
        for (id, _, _) in candidates.into_iter().take(evict_count) {
            self.vector_cache.remove(&id);
        }

        let mut stats = self.stats.write().await;
        stats.evictions += evict_count as u64;
    }

    fn estimate_size(&self) -> usize {
        self.vector_cache.len() * 1024 + 
        self.query_cache.lock().unwrap().len() * 2048
    }

    fn is_expired(&self, created_at: &Instant) -> bool {
        created_at.elapsed() > self.config.ttl
    }

    pub async fn warm_up(&self, vectors: Vec<VectorData>) {
        if !self.config.enabled {
            return;
        }

        for data in vectors {
            self.put_vector(data).await;
        }
    }

    pub fn hit_rate(&self) -> (f64, f64) {
        let stats = futures::executor::block_on(self.stats.read());
        
        let vector_total = stats.vector_hits + stats.vector_misses;
        let query_total = stats.query_hits + stats.query_misses;
        
        let vector_hit_rate = if vector_total > 0 {
            stats.vector_hits as f64 / vector_total as f64
        } else {
            0.0
        };
        
        let query_hit_rate = if query_total > 0 {
            stats.query_hits as f64 / query_total as f64
        } else {
            0.0
        };
        
        (vector_hit_rate, query_hit_rate)
    }
}