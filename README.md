# VectorData - High-Performance Vector Database

A high-performance, distributed vector database written in Rust with advanced features including hot-cold data separation, concurrent processing, and cluster management.

## Features

- **High Concurrency**: Supports 50+ concurrent operations using async/await and tokio
- **Distributed Architecture**: Built-in cluster management with etcd for coordination
- **Hot-Cold Data Separation**: Automatic tiering system for optimal memory usage
- **Performance Optimized**: HNSW indexing with intelligent caching
- **gRPC API**: High-performance protocol buffer-based communication
- **Persistent Storage**: RocksDB-based storage with compression

## Architecture

### Core Components

1. **Storage Layer** (`src/storage.rs`)
   - Hot storage in memory (DashMap)
   - Warm storage (RocksDB with LZ4 compression)
   - Cold storage (RocksDB with Zstd compression)
   - Automatic tier promotion/demotion based on access patterns

2. **Index Layer** (`src/index.rs`)
   - HNSW (Hierarchical Navigable Small World) algorithm
   - Configurable parameters for precision vs performance
   - Batch operations for high throughput

3. **Cache Layer** (`src/cache.rs`)
   - LRU cache for vectors and query results
   - Configurable TTL and size limits
   - Hit rate monitoring

4. **Cluster Management** (`src/cluster.rs`)
   - etcd-based node discovery and coordination
   - Automatic sharding and rebalancing
   - Leader election and failover

5. **Server Layer** (`src/server.rs`)
   - gRPC server with concurrent request handling
   - Semaphore-based concurrency limiting
   - Request/response conversion

## Quick Start

### Prerequisites

- Rust 1.70+ 
- etcd (for clustering)

### Building

```bash
cargo build --release
```

### Running the Server

```bash
# Start with default configuration
./target/release/vectordata-server

# Start with custom configuration
./target/release/vectordata-server --config config.toml --host 0.0.0.0 --port 8080
```

### Using the Client

```bash
# Insert a vector
./target/release/vectordata-client insert \
  --id "vec1" \
  --vector '[0.1, 0.2, 0.3, 0.4]' \
  --metadata '{"category": "test"}'

# Search for similar vectors
./target/release/vectordata-client search \
  --vector '[0.1, 0.2, 0.3, 0.4]' \
  --k 10 \
  --filter '{"category": "test"}'

# Get database statistics
./target/release/vectordata-client stats

# Run benchmark
./target/release/vectordata-client benchmark --count 10000 --dimension 512
```

## Configuration

Create a `config.toml` file:

```toml
[server]
host = "0.0.0.0"
port = 8080
max_concurrent_connections = 1000
request_timeout = "30s"

[storage]
data_dir = "./data"
hot_storage_size_mb = 1024
warm_storage_size_mb = 4096
compression_enabled = true
backup_enabled = true
backup_interval = "1h"

[index]
index_type = "hnsw"
dimension = 512
ef_construction = 200
m = 16
max_m = 16
max_m0 = 32
ml = 1.44

[cluster]
node_id = "node-1"
etcd_endpoints = ["http://localhost:2379"]
heartbeat_interval = "10s"
replication_factor = 3
shard_count = 16

[cache]
enabled = true
size_mb = 512
ttl = "1h"
eviction_policy = "lru"

[performance]
max_concurrent_operations = 50
batch_size = 100
prefetch_enabled = true
async_write_enabled = true
compression_level = 6
```

## Performance Features

### Concurrency
- Uses tokio async runtime for non-blocking operations
- Semaphore-based request limiting (configurable)
- Concurrent batch operations
- Lock-free data structures (DashMap)

### Memory Management
- Three-tier storage system (Hot/Warm/Cold)
- Automatic promotion/demotion based on access patterns
- LRU eviction policies
- Memory usage monitoring

### Indexing
- HNSW algorithm for approximate nearest neighbor search
- Configurable precision vs performance trade-offs
- Batch insertion optimization
- Distance function optimizations (cosine similarity, euclidean distance)

### Caching
- Vector cache for frequently accessed data
- Query result cache with intelligent invalidation
- Configurable TTL and size limits
- Hit rate monitoring and statistics

## Testing

Run the test suite:

```bash
# Unit and integration tests
cargo test

# Benchmarks
cargo bench

# Test with specific concurrency
cargo test test_concurrent_operations
```

## Benchmarks

The included benchmarks test:
- Storage operations (insert, get, batch operations)
- Index operations (search, insert performance)
- Concurrent operations (1, 10, 50, 100 concurrent clients)

Example benchmark results:
```
storage_operations/insert/1000    time: [45.2 ms 46.1 ms 47.0 ms]
storage_operations/get/1000       time: [12.3 ms 12.8 ms 13.2 ms]
index_operations/search/5000      time: [2.1 ms 2.3 ms 2.5 ms]
concurrent_operations/50          time: [98.4 ms 102.1 ms 106.2 ms]
```

## API Reference

### gRPC Service Definition

```protobuf
service VectorService {
    rpc Insert(InsertRequest) returns (InsertResponse);
    rpc BatchInsert(BatchInsertRequest) returns (BatchInsertResponse);
    rpc Search(SearchRequest) returns (SearchResponse);
    rpc Delete(DeleteRequest) returns (DeleteResponse);
    rpc GetStats(GetStatsRequest) returns (GetStatsResponse);
    rpc HealthCheck(HealthCheckRequest) returns (HealthCheckResponse);
}
```

### Data Types

- **Vector**: `Vec<f32>` - Dense vector representation
- **VectorData**: Complete vector with ID, metadata, and timestamp
- **SearchQuery**: Search parameters including k, filters, and thresholds
- **SearchResult**: Search result with ID, score, and metadata

## Deployment

### Single Node
```bash
./vectordata-server --config config.toml
```

### Cluster Setup
1. Start etcd cluster
2. Configure each node with unique `node_id`
3. Start nodes with same `etcd_endpoints` configuration
4. Nodes will automatically discover each other and form a cluster

### Docker
```dockerfile
FROM rust:1.70 as builder
WORKDIR /app
COPY . .
RUN cargo build --release

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=builder /app/target/release/vectordata-server /usr/local/bin/
EXPOSE 8080
CMD ["vectordata-server"]
```

## Monitoring

The database provides comprehensive statistics:
- Vector count by tier (hot/warm/cold)
- Memory usage and cache hit rates
- Request latency and throughput
- Cluster health and node status

## Contributing

1. Fork the repository
2. Create a feature branch
3. Add tests for new functionality
4. Run `cargo test` and `cargo bench`
5. Submit a pull request

## License

MIT License - see LICENSE file for details.

## Performance Tuning

### For High Throughput
- Increase `max_concurrent_operations`
- Enable `async_write_enabled`
- Increase `batch_size`
- Tune `hot_storage_size_mb` based on working set

### For Low Latency
- Increase cache sizes
- Reduce `ef_construction` for faster indexing
- Enable `prefetch_enabled`
- Use SSD storage for warm/cold tiers

### For Memory Efficiency
- Reduce `hot_storage_size_mb`
- Enable compression
- Tune eviction policies
- Monitor tier distribution# vectordata
