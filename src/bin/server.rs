use clap::Parser;
use env_logger;
use std::path::Path;
use tokio;
use vectordata::{Config, VectorServer};

#[derive(Parser, Debug)]
#[command(name = "vectordata-server")]
#[command(about = "Vector Database Server")]
struct Args {
    #[arg(short, long, default_value = "config.toml")]
    config: String,
    
    #[arg(short, long, default_value = "0.0.0.0")]
    host: String,
    
    #[arg(short, long, default_value = "8080")]
    port: u16,
    
    #[arg(short, long)]
    verbose: bool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    
    if args.verbose {
        env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("debug")).init();
    } else {
        env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    }

    let config = if Path::new(&args.config).exists() {
        let config_str = std::fs::read_to_string(&args.config)?;
        toml::from_str(&config_str)?
    } else {
        log::info!("Config file not found, using default configuration");
        Config::default()
    };

    log::info!("Starting Vector Database Server...");
    log::info!("Configuration: {:?}", config);

    let server = VectorServer::new(config).await?;
    
    log::info!("Server starting on {}:{}", args.host, args.port);
    server.start(&args.host, args.port).await?;

    Ok(())
}