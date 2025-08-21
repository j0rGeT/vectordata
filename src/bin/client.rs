use clap::{Parser, Subcommand};
use serde_json;
use std::collections::HashMap;
use std::time::SystemTime;
use vectordata::{VectorClient, VectorData, SearchQuery};

#[derive(Parser, Debug)]
#[command(name = "vectordata-client")]
#[command(about = "Vector Database Client")]
struct Args {
    #[arg(short, long, default_value = "http://localhost:8080")]
    endpoint: String,
    
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    Insert {
        #[arg(short, long)]
        id: String,
        #[arg(short, long)]
        vector: String,
        #[arg(short, long)]
        metadata: Option<String>,
    },
    Search {
        #[arg(short, long)]
        vector: String,
        #[arg(short, long, default_value = "10")]
        k: usize,
        #[arg(short, long)]
        filter: Option<String>,
        #[arg(short, long)]
        threshold: Option<f32>,
    },
    Delete {
        #[arg(short, long)]
        id: String,
    },
    Stats,
    Health,
    Benchmark {
        #[arg(short, long, default_value = "1000")]
        count: usize,
        #[arg(short, long, default_value = "512")]
        dimension: usize,
    },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::init();
    
    let args = Args::parse();
    let mut client = VectorClient::connect(&args.endpoint).await?;

    match args.command {
        Commands::Insert { id, vector, metadata } => {
            let vector_values: Vec<f32> = serde_json::from_str(&vector)?;
            let metadata_map = if let Some(meta) = metadata {
                Some(serde_json::from_str(&meta)?)
            } else {
                None
            };

            let data = VectorData {
                id,
                vector: vector_values,
                metadata: metadata_map,
                timestamp: SystemTime::now()
                    .duration_since(SystemTime::UNIX_EPOCH)?
                    .as_secs(),
            };

            let success = client.insert(data).await?;
            println!("Insert successful: {}", success);
        }
        
        Commands::Search { vector, k, filter, threshold } => {
            let vector_values: Vec<f32> = serde_json::from_str(&vector)?;
            let filter_map = if let Some(f) = filter {
                Some(serde_json::from_str(&f)?)
            } else {
                None
            };

            let query = SearchQuery {
                vector: vector_values,
                k,
                filter: filter_map,
                threshold,
            };

            let results = client.search(query).await?;
            println!("Search results:");
            for result in results {
                println!("  ID: {}, Score: {:.4}", result.id, result.score);
                if let Some(metadata) = result.metadata {
                    println!("    Metadata: {:?}", metadata);
                }
            }
        }
        
        Commands::Delete { id } => {
            let found = client.delete(&id).await?;
            println!("Delete successful, found: {}", found);
        }
        
        Commands::Stats => {
            let stats = client.get_stats().await?;
            println!("Database Statistics:");
            println!("  Total vectors: {}", stats.total_vectors);
            println!("  Dimension: {}", stats.dimension);
            println!("  Memory usage: {} bytes", stats.memory_usage);
            println!("  Hot vectors: {}", stats.hot_vectors);
            println!("  Cold vectors: {}", stats.cold_vectors);
        }
        
        Commands::Health => {
            let healthy = client.health_check().await?;
            println!("Server health: {}", if healthy { "OK" } else { "UNHEALTHY" });
        }
        
        Commands::Benchmark { count, dimension } => {
            println!("Running benchmark with {} vectors of dimension {}", count, dimension);
            
            let start = std::time::Instant::now();
            
            let mut vectors = Vec::new();
            for i in 0..count {
                let vector: Vec<f32> = (0..dimension)
                    .map(|_| rand::random::<f32>())
                    .collect();
                
                vectors.push(VectorData {
                    id: format!("benchmark_{}", i),
                    vector,
                    metadata: Some({
                        let mut meta = HashMap::new();
                        meta.insert("benchmark".to_string(), "true".to_string());
                        meta.insert("index".to_string(), i.to_string());
                        meta
                    }),
                    timestamp: SystemTime::now()
                        .duration_since(SystemTime::UNIX_EPOCH)?
                        .as_secs(),
                });
            }
            
            let insert_count = client.batch_insert(vectors).await?;
            let insert_time = start.elapsed();
            
            println!("Inserted {} vectors in {:?}", insert_count, insert_time);
            println!("Insert rate: {:.2} vectors/sec", insert_count as f64 / insert_time.as_secs_f64());
            
            let search_start = std::time::Instant::now();
            let search_vector: Vec<f32> = (0..dimension)
                .map(|_| rand::random::<f32>())
                .collect();
            
            let query = SearchQuery {
                vector: search_vector,
                k: 10,
                filter: None,
                threshold: None,
            };
            
            let _results = client.search(query).await?;
            let search_time = search_start.elapsed();
            
            println!("Search completed in {:?}", search_time);
        }
    }

    Ok(())
}