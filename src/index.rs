use crate::{error::*, types::*, config::IndexConfig, storage::VectorStorage};
use dashmap::DashMap;
use rayon::prelude::*;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
use std::cmp::Reverse;
use tokio::sync::RwLock;

#[derive(Debug, Clone)]
struct HnswNode {
    id: VectorId,
    vector: Vector,
    level: usize,
    connections: Vec<Vec<VectorId>>,
}

#[derive(Debug, Clone, PartialEq)]
struct SearchCandidate {
    id: VectorId,
    distance: f32,
}

impl Eq for SearchCandidate {}

impl Ord for SearchCandidate {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.distance.partial_cmp(&other.distance).unwrap_or(std::cmp::Ordering::Equal)
    }
}

impl PartialOrd for SearchCandidate {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

pub struct VectorIndex {
    config: IndexConfig,
    storage: Arc<VectorStorage>,
    nodes: Arc<DashMap<VectorId, HnswNode>>,
    entry_point: Arc<RwLock<Option<VectorId>>>,
    node_count: Arc<AtomicUsize>,
    level_multiplier: f64,
}

impl VectorIndex {
    pub fn new(config: IndexConfig, storage: Arc<VectorStorage>) -> Self {
        Self {
            level_multiplier: config.ml,
            config,
            storage,
            nodes: Arc::new(DashMap::new()),
            entry_point: Arc::new(RwLock::new(None)),
            node_count: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub async fn insert(&self, data: VectorData) -> Result<()> {
        if data.vector.len() != self.config.dimension {
            return Err(VectorDbError::InvalidDimension {
                expected: self.config.dimension,
                actual: data.vector.len(),
            });
        }

        self.storage.insert(data.clone()).await?;

        let level = self.generate_random_level();
        let node = HnswNode {
            id: data.id.clone(),
            vector: data.vector.clone(),
            level,
            connections: vec![Vec::new(); level + 1],
        };

        let entry_point = self.entry_point.read().await.clone();
        
        if entry_point.is_none() {
            *self.entry_point.write().await = Some(data.id.clone());
            self.nodes.insert(data.id, node);
            self.node_count.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }

        let mut current_closest = vec![SearchCandidate {
            id: entry_point.unwrap(),
            distance: 0.0,
        }];

        for lc in (level + 1..=self.get_max_level()).rev() {
            current_closest = self.search_layer(&data.vector, &current_closest, 1, lc).await;
        }

        for lc in (0..=level).rev() {
            let candidates = self.search_layer(&data.vector, &current_closest, self.config.ef_construction, lc).await;
            
            let m = if lc == 0 { self.config.max_m0 } else { self.config.max_m };
            let selected = self.select_neighbors_heuristic(&data.vector, candidates, m);
            
            for neighbor in &selected {
                if let Some(mut neighbor_node) = self.nodes.get_mut(&neighbor.id) {
                    neighbor_node.connections[lc].push(data.id.clone());
                    
                    if neighbor_node.connections[lc].len() > m {
                        let neighbor_vector = neighbor_node.vector.clone();
                        let pruned = self.select_neighbors_for_pruning(&neighbor_vector, &neighbor_node.connections[lc], m);
                        neighbor_node.connections[lc] = pruned.into_iter().map(|c| c.id).collect();
                    }
                }
            }
            
            if let Some(mut node) = self.nodes.get_mut(&data.id) {
                node.connections[lc] = selected.into_iter().map(|c| c.id).collect();
            }
            
            current_closest = self.search_layer(&data.vector, &current_closest, 1, lc).await;
        }

        self.nodes.insert(data.id.clone(), node);
        self.node_count.fetch_add(1, Ordering::Relaxed);

        if level > self.get_max_level() {
            *self.entry_point.write().await = Some(data.id);
        }

        Ok(())
    }

    pub async fn search(&self, query: &SearchQuery) -> Result<Vec<SearchResult>> {
        if query.vector.len() != self.config.dimension {
            return Err(VectorDbError::InvalidDimension {
                expected: self.config.dimension,
                actual: query.vector.len(),
            });
        }

        let entry_point = self.entry_point.read().await.clone();
        if entry_point.is_none() {
            return Ok(Vec::new());
        }

        let mut current_closest = vec![SearchCandidate {
            id: entry_point.unwrap(),
            distance: 0.0,
        }];

        for lc in (1..=self.get_max_level()).rev() {
            current_closest = self.search_layer(&query.vector, &current_closest, 1, lc).await;
        }

        let candidates = self.search_layer(&query.vector, &current_closest, query.k.max(self.config.ef_construction), 0).await;
        
        let mut results = Vec::new();
        for candidate in candidates.into_iter().take(query.k) {
            if let Some(threshold) = query.threshold {
                if candidate.distance > threshold {
                    continue;
                }
            }

            if let Ok(Some(vector_data)) = self.storage.get(&candidate.id).await {
                if let Some(filter) = &query.filter {
                    if let Some(metadata) = &vector_data.metadata {
                        let mut matches = true;
                        for (key, value) in filter {
                            if metadata.get(key) != Some(value) {
                                matches = false;
                                break;
                            }
                        }
                        if !matches {
                            continue;
                        }
                    } else {
                        continue;
                    }
                }

                results.push(SearchResult {
                    id: candidate.id,
                    score: 1.0 - candidate.distance,
                    metadata: vector_data.metadata,
                });
            }
        }

        Ok(results)
    }

    pub async fn delete(&self, id: &VectorId) -> Result<bool> {
        if let Some((_, node)) = self.nodes.remove(id) {
            self.storage.delete(id).await?;
            
            for level in 0..=node.level {
                for neighbor_id in &node.connections[level] {
                    if let Some(mut neighbor) = self.nodes.get_mut(neighbor_id) {
                        neighbor.connections[level].retain(|x| x != id);
                    }
                }
            }
            
            let entry_point = self.entry_point.read().await.clone();
            if entry_point.as_ref() == Some(id) {
                let new_entry = self.nodes.iter().next().map(|entry| entry.key().clone());
                *self.entry_point.write().await = new_entry;
            }
            
            self.node_count.fetch_sub(1, Ordering::Relaxed);
            Ok(true)
        } else {
            Ok(self.storage.delete(id).await?)
        }
    }

    async fn search_layer(&self, query: &Vector, entry_points: &[SearchCandidate], num_closest: usize, level: usize) -> Vec<SearchCandidate> {
        let mut visited = HashSet::new();
        let mut candidates = BinaryHeap::new();
        let mut w = BinaryHeap::new();

        for ep in entry_points {
            if let Some(node) = self.nodes.get(&ep.id) {
                let distance = 1.0 - cosine_similarity(query, &node.vector);
                let candidate = SearchCandidate {
                    id: ep.id.clone(),
                    distance,
                };
                candidates.push(Reverse(candidate.clone()));
                w.push(candidate.clone());
                visited.insert(ep.id.clone());
            }
        }

        while let Some(Reverse(current)) = candidates.pop() {
            if w.len() >= num_closest {
                if let Some(furthest) = w.peek() {
                    if current.distance > furthest.distance {
                        break;
                    }
                }
            }

            if let Some(current_node) = self.nodes.get(&current.id) {
                if level < current_node.connections.len() {
                    for neighbor_id in &current_node.connections[level] {
                        if !visited.contains(neighbor_id) {
                            visited.insert(neighbor_id.clone());
                            
                            if let Some(neighbor_node) = self.nodes.get(neighbor_id) {
                                let distance = 1.0 - cosine_similarity(query, &neighbor_node.vector);
                                let neighbor_candidate = SearchCandidate {
                                    id: neighbor_id.clone(),
                                    distance,
                                };

                                if w.len() < num_closest {
                                    candidates.push(Reverse(neighbor_candidate.clone()));
                                    w.push(neighbor_candidate);
                                } else if let Some(furthest) = w.peek() {
                                    if neighbor_candidate.distance < furthest.distance {
                                        candidates.push(Reverse(neighbor_candidate.clone()));
                                        w.pop();
                                        w.push(neighbor_candidate);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        w.into_sorted_vec()
    }

    fn select_neighbors_heuristic(&self, query: &Vector, candidates: Vec<SearchCandidate>, m: usize) -> Vec<SearchCandidate> {
        if candidates.len() <= m {
            return candidates;
        }

        let mut selected = Vec::new();
        let mut remaining = candidates;
        remaining.sort_by(|a, b| a.distance.partial_cmp(&b.distance).unwrap());

        while selected.len() < m && !remaining.is_empty() {
            let mut best_idx = 0;
            let mut best_score = f32::INFINITY;

            for (i, candidate) in remaining.iter().enumerate() {
                if let Some(node) = self.nodes.get(&candidate.id) {
                    let mut max_selected_similarity = 0.0;
                    
                    for selected_candidate in &selected {
                        if let Some(selected_node) = self.nodes.get(&selected_candidate.id) {
                            let similarity = cosine_similarity(&node.vector, &selected_node.vector);
                            max_selected_similarity = max_selected_similarity.max(similarity);
                        }
                    }

                    let score = candidate.distance + max_selected_similarity;
                    if score < best_score {
                        best_score = score;
                        best_idx = i;
                    }
                }
            }

            selected.push(remaining.remove(best_idx));
        }

        selected
    }

    fn select_neighbors_for_pruning(&self, query: &Vector, neighbors: &[VectorId], m: usize) -> Vec<SearchCandidate> {
        let candidates: Vec<SearchCandidate> = neighbors
            .iter()
            .filter_map(|id| {
                self.nodes.get(id).map(|node| SearchCandidate {
                    id: id.clone(),
                    distance: 1.0 - cosine_similarity(query, &node.vector),
                })
            })
            .collect();

        self.select_neighbors_heuristic(query, candidates, m)
    }

    fn generate_random_level(&self) -> usize {
        let mut level = 0;
        let mut rng = rand::random::<f64>();
        while rng < self.level_multiplier && level < 16 {
            level += 1;
            rng = rand::random::<f64>();
        }
        level
    }

    fn get_max_level(&self) -> usize {
        self.nodes
            .iter()
            .map(|entry| entry.value().level)
            .max()
            .unwrap_or(0)
    }

    pub async fn get_stats(&self) -> IndexStats {
        let storage_stats = self.storage.get_stats().await;
        IndexStats {
            total_vectors: self.node_count.load(Ordering::Relaxed),
            dimension: self.config.dimension,
            memory_usage: storage_stats.memory_usage,
            hot_vectors: storage_stats.hot_vectors,
            cold_vectors: storage_stats.cold_vectors,
        }
    }

    pub async fn batch_insert(&self, vectors: Vec<VectorData>) -> Result<()> {
        self.storage.batch_insert(vectors.clone()).await?;
        
        let chunk_size = 100;
        let chunks: Vec<_> = vectors.chunks(chunk_size).collect();
        
        for chunk in chunks {
            let futures = chunk.iter().map(|data| self.insert_into_index(data.clone()));
            futures::future::try_join_all(futures).await?;
        }
        
        Ok(())
    }

    async fn insert_into_index(&self, data: VectorData) -> Result<()> {
        if data.vector.len() != self.config.dimension {
            return Err(VectorDbError::InvalidDimension {
                expected: self.config.dimension,
                actual: data.vector.len(),
            });
        }

        let level = self.generate_random_level();
        let node = HnswNode {
            id: data.id.clone(),
            vector: data.vector.clone(),
            level,
            connections: vec![Vec::new(); level + 1],
        };

        self.nodes.insert(data.id.clone(), node);
        self.node_count.fetch_add(1, Ordering::Relaxed);
        
        Ok(())
    }
}