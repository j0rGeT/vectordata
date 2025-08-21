use crate::{error::*, types::*, config::ClusterConfig};
use dashmap::DashMap;
use etcd_rs::{Client as EtcdClient, EventType, WatchOptions};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::RwLock;
use tokio::time::{interval, sleep};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardInfo {
    pub id: u32,
    pub primary_node: Uuid,
    pub replica_nodes: Vec<Uuid>,
    pub range_start: u64,
    pub range_end: u64,
    pub status: ShardStatus,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ShardStatus {
    Active,
    Migrating,
    Offline,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterState {
    pub nodes: HashMap<Uuid, NodeInfo>,
    pub shards: HashMap<u32, ShardInfo>,
    pub version: u64,
    pub leader: Option<Uuid>,
}

pub struct ClusterManager {
    config: ClusterConfig,
    node_id: Uuid,
    etcd_client: EtcdClient,
    cluster_state: Arc<RwLock<ClusterState>>,
    is_leader: Arc<AtomicBool>,
    heartbeat_task: Arc<AtomicBool>,
    shard_router: Arc<DashMap<VectorId, u32>>,
}

impl ClusterManager {
    pub async fn new(config: ClusterConfig) -> Result<Self> {
        let node_id = Uuid::parse_str(&config.node_id)
            .map_err(|e| VectorDbError::Config(format!("Invalid node ID: {}", e)))?;

        let etcd_client = EtcdClient::connect(config.etcd_endpoints.clone(), None)
            .await
            .map_err(|e| VectorDbError::Cluster(format!("Failed to connect to etcd: {}", e)))?;

        let cluster_state = Arc::new(RwLock::new(ClusterState {
            nodes: HashMap::new(),
            shards: HashMap::new(),
            version: 0,
            leader: None,
        }));

        Ok(Self {
            config,
            node_id,
            etcd_client,
            cluster_state,
            is_leader: Arc::new(AtomicBool::new(false)),
            heartbeat_task: Arc::new(AtomicBool::new(false)),
            shard_router: Arc::new(DashMap::new()),
        })
    }

    pub async fn start(&self) -> Result<()> {
        self.register_node().await?;
        self.start_heartbeat().await?;
        self.start_cluster_watch().await?;
        self.initialize_sharding().await?;
        
        log::info!("Cluster manager started for node {}", self.node_id);
        Ok(())
    }

    async fn register_node(&self) -> Result<()> {
        let node_info = NodeInfo {
            id: self.node_id,
            address: "localhost".to_string(),
            port: 8080,
            status: NodeStatus::Active,
            load: 0.0,
            memory_usage: 0,
        };

        let key = format!("/vectordb/nodes/{}", self.node_id);
        let value = serde_json::to_string(&node_info)
            .map_err(|e| VectorDbError::Cluster(format!("Failed to serialize node info: {}", e)))?;

        self.etcd_client
            .put(key, value, None)
            .await
            .map_err(|e| VectorDbError::Cluster(format!("Failed to register node: {}", e)))?;

        Ok(())
    }

    async fn start_heartbeat(&self) -> Result<()> {
        if self.heartbeat_task.swap(true, Ordering::Relaxed) {
            return Ok(());
        }

        let etcd_client = self.etcd_client.clone();
        let node_id = self.node_id;
        let heartbeat_interval = self.config.heartbeat_interval;

        tokio::spawn(async move {
            let mut interval = interval(heartbeat_interval);
            
            loop {
                interval.tick().await;
                
                let timestamp = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_secs();

                let key = format!("/vectordb/heartbeat/{}", node_id);
                let value = timestamp.to_string();

                if let Err(e) = etcd_client.put(key, value, None).await {
                    log::error!("Failed to send heartbeat: {}", e);
                }
            }
        });

        Ok(())
    }

    async fn start_cluster_watch(&self) -> Result<()> {
        let etcd_client = self.etcd_client.clone();
        let cluster_state = Arc::clone(&self.cluster_state);
        let is_leader = Arc::clone(&self.is_leader);

        tokio::spawn(async move {
            let watch_opts = WatchOptions::new().with_prefix("/vectordb/");
            
            if let Ok(mut watcher) = etcd_client.watch("/vectordb/", Some(watch_opts)).await {
                while let Some(event) = watcher.next().await {
                    if let Ok(watch_event) = event {
                        for event in watch_event.events() {
                            match event.event_type() {
                                EventType::Put => {
                                    if let Ok(key) = std::str::from_utf8(event.kv().key()) {
                                        Self::handle_cluster_event(key, event.kv().value(), &cluster_state, &is_leader).await;
                                    }
                                }
                                EventType::Delete => {
                                    if let Ok(key) = std::str::from_utf8(event.kv().key()) {
                                        Self::handle_node_removal(key, &cluster_state).await;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        });

        Ok(())
    }

    async fn handle_cluster_event(
        key: &str,
        value: &[u8],
        cluster_state: &Arc<RwLock<ClusterState>>,
        is_leader: &Arc<AtomicBool>,
    ) {
        if key.starts_with("/vectordb/nodes/") {
            if let Ok(value_str) = std::str::from_utf8(value) {
                if let Ok(node_info) = serde_json::from_str::<NodeInfo>(value_str) {
                    let mut state = cluster_state.write().await;
                    state.nodes.insert(node_info.id, node_info);
                    state.version += 1;
                }
            }
        } else if key.starts_with("/vectordb/leader") {
            if let Ok(leader_id) = std::str::from_utf8(value) {
                if let Ok(leader_uuid) = Uuid::parse_str(leader_id) {
                    let mut state = cluster_state.write().await;
                    state.leader = Some(leader_uuid);
                    state.version += 1;
                }
            }
        }
    }

    async fn handle_node_removal(key: &str, cluster_state: &Arc<RwLock<ClusterState>>) {
        if key.starts_with("/vectordb/nodes/") {
            if let Some(node_id_str) = key.strip_prefix("/vectordb/nodes/") {
                if let Ok(node_id) = Uuid::parse_str(node_id_str) {
                    let mut state = cluster_state.write().await;
                    state.nodes.remove(&node_id);
                    state.version += 1;
                }
            }
        }
    }

    async fn initialize_sharding(&self) -> Result<()> {
        let shard_count = self.config.shard_count;
        let range_size = u64::MAX / shard_count as u64;

        let mut state = self.cluster_state.write().await;
        
        for i in 0..shard_count {
            let shard_info = ShardInfo {
                id: i,
                primary_node: self.node_id,
                replica_nodes: vec![],
                range_start: i as u64 * range_size,
                range_end: if i == shard_count - 1 {
                    u64::MAX
                } else {
                    (i + 1) as u64 * range_size - 1
                },
                status: ShardStatus::Active,
            };
            
            state.shards.insert(i, shard_info);
        }

        Ok(())
    }

    pub fn get_shard_for_vector(&self, vector_id: &VectorId) -> u32 {
        if let Some(shard_id) = self.shard_router.get(vector_id) {
            return *shard_id;
        }

        let hash = self.hash_vector_id(vector_id);
        let shard_id = (hash % self.config.shard_count as u64) as u32;
        
        self.shard_router.insert(vector_id.clone(), shard_id);
        shard_id
    }

    fn hash_vector_id(&self, vector_id: &VectorId) -> u64 {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};
        
        let mut hasher = DefaultHasher::new();
        vector_id.hash(&mut hasher);
        hasher.finish()
    }

    pub async fn is_responsible_for_shard(&self, shard_id: u32) -> bool {
        let state = self.cluster_state.read().await;
        if let Some(shard) = state.shards.get(&shard_id) {
            shard.primary_node == self.node_id || shard.replica_nodes.contains(&self.node_id)
        } else {
            false
        }
    }

    pub async fn get_primary_node_for_shard(&self, shard_id: u32) -> Option<Uuid> {
        let state = self.cluster_state.read().await;
        state.shards.get(&shard_id).map(|shard| shard.primary_node)
    }

    pub async fn get_replica_nodes_for_shard(&self, shard_id: u32) -> Vec<Uuid> {
        let state = self.cluster_state.read().await;
        state.shards.get(&shard_id)
            .map(|shard| shard.replica_nodes.clone())
            .unwrap_or_default()
    }

    pub async fn add_replica(&self, shard_id: u32, node_id: Uuid) -> Result<()> {
        let mut state = self.cluster_state.write().await;
        if let Some(shard) = state.shards.get_mut(&shard_id) {
            if !shard.replica_nodes.contains(&node_id) && shard.replica_nodes.len() < self.config.replication_factor - 1 {
                shard.replica_nodes.push(node_id);
                state.version += 1;
                
                let key = format!("/vectordb/shards/{}", shard_id);
                let value = serde_json::to_string(shard)
                    .map_err(|e| VectorDbError::Cluster(format!("Failed to serialize shard: {}", e)))?;
                
                self.etcd_client
                    .put(key, value, None)
                    .await
                    .map_err(|e| VectorDbError::Cluster(format!("Failed to update shard: {}", e)))?;
            }
        }
        Ok(())
    }

    pub async fn migrate_shard(&self, shard_id: u32, target_node: Uuid) -> Result<()> {
        let mut state = self.cluster_state.write().await;
        if let Some(shard) = state.shards.get_mut(&shard_id) {
            shard.status = ShardStatus::Migrating;
            state.version += 1;
        }
        
        tokio::spawn(async move {
            sleep(Duration::from_secs(5)).await;
        });

        let mut state = self.cluster_state.write().await;
        if let Some(shard) = state.shards.get_mut(&shard_id) {
            shard.primary_node = target_node;
            shard.status = ShardStatus::Active;
            state.version += 1;
        }

        Ok(())
    }

    pub async fn get_cluster_stats(&self) -> ClusterStats {
        let state = self.cluster_state.read().await;
        ClusterStats {
            total_nodes: state.nodes.len(),
            active_nodes: state.nodes.values().filter(|n| n.status == NodeStatus::Active).count(),
            total_shards: state.shards.len(),
            active_shards: state.shards.values().filter(|s| s.status == ShardStatus::Active).count(),
            cluster_version: state.version,
            is_leader: self.is_leader.load(Ordering::Relaxed),
        }
    }

    pub async fn elect_leader(&self) -> Result<()> {
        let lease_key = "/vectordb/leader";
        let lease_value = self.node_id.to_string();
        
        if let Ok(_) = self.etcd_client.put(lease_key, lease_value, None).await {
            self.is_leader.store(true, Ordering::Relaxed);
            log::info!("Node {} elected as leader", self.node_id);
        }

        Ok(())
    }

    pub async fn rebalance_shards(&self) -> Result<()> {
        if !self.is_leader.load(Ordering::Relaxed) {
            return Ok(());
        }

        let state = self.cluster_state.read().await;
        let active_nodes: Vec<_> = state.nodes.values()
            .filter(|n| n.status == NodeStatus::Active)
            .collect();

        if active_nodes.len() < 2 {
            return Ok(());
        }

        let target_shards_per_node = state.shards.len() / active_nodes.len();
        let mut node_loads: HashMap<Uuid, usize> = HashMap::new();

        for shard in state.shards.values() {
            *node_loads.entry(shard.primary_node).or_insert(0) += 1;
        }

        for (&node_id, &load) in &node_loads {
            if load > target_shards_per_node + 1 {
                for shard in state.shards.values() {
                    if shard.primary_node == node_id {
                        if let Some(target_node) = active_nodes.iter()
                            .find(|n| node_loads.get(&n.id).unwrap_or(&0) < &target_shards_per_node)
                            .map(|n| n.id) {
                            
                            drop(state);
                            self.migrate_shard(shard.id, target_node).await?;
                            break;
                        }
                    }
                }
            }
        }

        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct ClusterStats {
    pub total_nodes: usize,
    pub active_nodes: usize,
    pub total_shards: usize,
    pub active_shards: usize,
    pub cluster_version: u64,
    pub is_leader: bool,
}