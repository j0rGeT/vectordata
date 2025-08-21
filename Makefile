# VectorData Makefile

.PHONY: build test bench clean install run dev setup

# Default target
all: build

# Build the project
build:
	cargo build --release

# Build in development mode
dev:
	cargo build

# Run tests
test:
	cargo test

# Run benchmarks
bench:
	cargo bench

# Clean build artifacts
clean:
	cargo clean

# Install dependencies and setup development environment
setup:
	rustup update
	cargo check

# Run the server with default configuration
run: build
	./target/release/vectordata-server

# Run the server in development mode
run-dev: dev
	./target/debug/vectordata-server --verbose

# Run the client benchmark
benchmark: build
	./target/release/vectordata-client benchmark --count 1000 --dimension 512

# Check code formatting and linting
check:
	cargo fmt --check
	cargo clippy -- -D warnings

# Format code
fmt:
	cargo fmt

# Quick development cycle: format, build, test
quick: fmt dev test

# Create data directory
create-dirs:
	mkdir -p data

# Start etcd for clustering (requires etcd to be installed)
start-etcd:
	etcd --listen-client-urls http://0.0.0.0:2379 --advertise-client-urls http://0.0.0.0:2379

# Docker build
docker-build:
	docker build -t vectordata .

# Docker run
docker-run:
	docker run -p 8080:8080 vectordata

# Show help
help:
	@echo "VectorData - High-Performance Vector Database"
	@echo ""
	@echo "Available targets:"
	@echo "  build      - Build release version"
	@echo "  dev        - Build development version"
	@echo "  test       - Run all tests"
	@echo "  bench      - Run benchmarks"
	@echo "  clean      - Clean build artifacts"
	@echo "  setup      - Setup development environment"
	@echo "  run        - Run server (release mode)"
	@echo "  run-dev    - Run server (debug mode)"
	@echo "  benchmark  - Run client benchmark"
	@echo "  check      - Check formatting and linting"
	@echo "  fmt        - Format code"
	@echo "  quick      - Quick development cycle"
	@echo "  create-dirs- Create necessary directories"
	@echo "  start-etcd - Start etcd for clustering"
	@echo "  help       - Show this help"