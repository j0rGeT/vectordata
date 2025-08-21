use crate::{error::*, types::*, config::StorageConfig};
use dashmap::DashMap;
use memmap2::{Mmap, MmapMut, MmapOptions};
use rocksdb::{DB, Options, WriteBatch};
use serde::{Deserialize, Serialize};
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::RwLock;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct VectorEntry {
    data: VectorData,
    tier: DataTier,
    last_accessed: u64,
    access_count: u64,
}

pub struct VectorStorage {
    config: StorageConfig,
    hot_storage: Arc<DashMap<VectorId, VectorEntry>>,
    warm_db: Arc<DB>,
    cold_db: Arc<DB>,
    hot_memory_usage: Arc<RwLock<usize>>,
    tier_manager: Arc<TierManager>,
}

struct TierManager {
    config: StorageConfig,
    promotion_threshold: u64,
    demotion_threshold: u64,
}

impl TierManager {
    fn new(config: StorageConfig) -> Self {
        Self {
            config,
            promotion_threshold: 10,
            demotion_threshold: 3,
        }
    }

    fn should_promote(&self, entry: &VectorEntry) -> bool {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        
        match entry.tier {
            DataTier::Cold => {
                entry.access_count >= self.promotion_threshold
                    || (now - entry.last_accessed) < 3600
            }
            DataTier::Warm => {
                entry.access_count >= self.promotion_threshold * 2
                    || (now - entry.last_accessed) < 1800
            }
            DataTier::Hot => false,
        }
    }

    fn should_demote(&self, entry: &VectorEntry) -> bool {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        
        match entry.tier {
            DataTier::Hot => {
                entry.access_count < self.demotion_threshold
                    && (now - entry.last_accessed) > 7200
            }
            DataTier::Warm => {
                entry.access_count < self.demotion_threshold / 2
                    && (now - entry.last_accessed) > 14400
            }
            DataTier::Cold => false,
        }
    }
}

impl VectorStorage {
    pub async fn new(config: StorageConfig) -> Result<Self> {
        std::fs::create_dir_all(&config.data_dir)?;
        
        let hot_storage = Arc::new(DashMap::new());
        
        let warm_db_path = Path::new(&config.data_dir).join("warm");
        let cold_db_path = Path::new(&config.data_dir).join("cold");
        
        let mut warm_opts = Options::default();
        warm_opts.create_if_missing(true);
        warm_opts.set_compression_type(rocksdb::DBCompressionType::Lz4);
        
        let mut cold_opts = Options::default();
        cold_opts.create_if_missing(true);
        cold_opts.set_compression_type(rocksdb::DBCompressionType::Zstd);
        
        let warm_db = Arc::new(DB::open(&warm_opts, warm_db_path)?);
        let cold_db = Arc::new(DB::open(&cold_opts, cold_db_path)?);
        
        let tier_manager = Arc::new(TierManager::new(config.clone()));
        
        Ok(Self {
            config,
            hot_storage,
            warm_db,
            cold_db,
            hot_memory_usage: Arc::new(RwLock::new(0)),
            tier_manager,
        })
    }

    pub async fn insert(&self, data: VectorData) -> Result<()> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        
        let entry = VectorEntry {
            data: data.clone(),
            tier: DataTier::Hot,
            last_accessed: now,
            access_count: 1,
        };

        let serialized_size = bincode::serialized_size(&entry)? as usize;
        
        let mut hot_usage = self.hot_memory_usage.write().await;
        if *hot_usage + serialized_size > self.config.hot_storage_size_mb * 1024 * 1024 {
            drop(hot_usage);
            self.evict_from_hot().await?;
            let mut hot_usage = self.hot_memory_usage.write().await;
            *hot_usage += serialized_size;
        } else {
            *hot_usage += serialized_size;
        }
        
        self.hot_storage.insert(data.id.clone(), entry);
        Ok(())
    }

    pub async fn get(&self, id: &VectorId) -> Result<Option<VectorData>> {
        if let Some(mut entry) = self.hot_storage.get_mut(id) {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs();
            
            entry.last_accessed = now;
            entry.access_count += 1;
            return Ok(Some(entry.data.clone()));
        }

        if let Ok(Some(bytes)) = self.warm_db.get(id.as_bytes()) {
            let mut entry: VectorEntry = bincode::deserialize(&bytes)?;
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs();
            
            entry.last_accessed = now;
            entry.access_count += 1;
            
            if self.tier_manager.should_promote(&entry) {
                self.promote_to_hot(id, &mut entry).await?;
            } else {
                let serialized = bincode::serialize(&entry)?;
                self.warm_db.put(id.as_bytes(), &serialized)?;
            }
            
            return Ok(Some(entry.data));
        }

        if let Ok(Some(bytes)) = self.cold_db.get(id.as_bytes()) {
            let mut entry: VectorEntry = bincode::deserialize(&bytes)?;
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs();
            
            entry.last_accessed = now;
            entry.access_count += 1;
            
            if self.tier_manager.should_promote(&entry) {
                self.promote_to_warm(id, &mut entry).await?;
            } else {
                let serialized = bincode::serialize(&entry)?;
                self.cold_db.put(id.as_bytes(), &serialized)?;
            }
            
            return Ok(Some(entry.data));
        }

        Ok(None)
    }

    pub async fn delete(&self, id: &VectorId) -> Result<bool> {
        if self.hot_storage.remove(id).is_some() {
            return Ok(true);
        }

        if self.warm_db.get(id.as_bytes())?.is_some() {
            self.warm_db.delete(id.as_bytes())?;
            return Ok(true);
        }

        if self.cold_db.get(id.as_bytes())?.is_some() {
            self.cold_db.delete(id.as_bytes())?;
            return Ok(true);
        }

        Ok(false)
    }

    async fn evict_from_hot(&self) -> Result<()> {
        let mut candidates = Vec::new();
        
        for entry in self.hot_storage.iter() {
            if self.tier_manager.should_demote(&entry) {
                candidates.push((entry.key().clone(), entry.value().clone()));
            }
        }

        candidates.sort_by(|a, b| {
            a.1.last_accessed.cmp(&b.1.last_accessed)
                .then(a.1.access_count.cmp(&b.1.access_count))
        });

        let evict_count = (candidates.len() / 4).max(1);
        for (id, mut entry) in candidates.into_iter().take(evict_count) {
            entry.tier = DataTier::Warm;
            let serialized = bincode::serialize(&entry)?;
            self.warm_db.put(id.as_bytes(), &serialized)?;
            
            if let Some((_, removed_entry)) = self.hot_storage.remove(&id) {
                let size = bincode::serialized_size(&removed_entry)? as usize;
                let mut hot_usage = self.hot_memory_usage.write().await;
                *hot_usage = hot_usage.saturating_sub(size);
            }
        }

        Ok(())
    }

    async fn promote_to_hot(&self, id: &VectorId, entry: &mut VectorEntry) -> Result<()> {
        entry.tier = DataTier::Hot;
        
        let serialized_size = bincode::serialized_size(entry)? as usize;
        let mut hot_usage = self.hot_memory_usage.write().await;
        
        if *hot_usage + serialized_size > self.config.hot_storage_size_mb * 1024 * 1024 {
            drop(hot_usage);
            self.evict_from_hot().await?;
            let mut hot_usage = self.hot_memory_usage.write().await;
            *hot_usage += serialized_size;
        } else {
            *hot_usage += serialized_size;
        }
        
        self.hot_storage.insert(id.clone(), entry.clone());
        self.warm_db.delete(id.as_bytes())?;
        
        Ok(())
    }

    async fn promote_to_warm(&self, id: &VectorId, entry: &mut VectorEntry) -> Result<()> {
        entry.tier = DataTier::Warm;
        let serialized = bincode::serialize(entry)?;
        
        self.warm_db.put(id.as_bytes(), &serialized)?;
        self.cold_db.delete(id.as_bytes())?;
        
        Ok(())
    }

    pub async fn get_stats(&self) -> IndexStats {
        let hot_count = self.hot_storage.len();
        let hot_usage = *self.hot_memory_usage.read().await;
        
        let warm_count = self.warm_db.iterator(rocksdb::IteratorMode::Start).count();
        let cold_count = self.cold_db.iterator(rocksdb::IteratorMode::Start).count();
        
        IndexStats {
            total_vectors: hot_count + warm_count + cold_count,
            dimension: self.config.data_dir.len(),
            memory_usage: hot_usage,
            hot_vectors: hot_count,
            cold_vectors: cold_count,
        }
    }

    pub async fn batch_insert(&self, vectors: Vec<VectorData>) -> Result<()> {
        let mut batch = WriteBatch::default();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        
        for data in vectors {
            let entry = VectorEntry {
                data: data.clone(),
                tier: DataTier::Hot,
                last_accessed: now,
                access_count: 1,
            };
            
            let serialized = bincode::serialize(&entry)?;
            let size = serialized.len();
            
            let mut hot_usage = self.hot_memory_usage.write().await;
            if *hot_usage + size > self.config.hot_storage_size_mb * 1024 * 1024 {
                batch.put(data.id.as_bytes(), &serialized);
            } else {
                *hot_usage += size;
                drop(hot_usage);
                self.hot_storage.insert(data.id, entry);
            }
        }
        
        if !batch.is_empty() {
            self.warm_db.write(batch)?;
        }
        
        Ok(())
    }
}