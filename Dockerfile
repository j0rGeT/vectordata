# Multi-stage Dockerfile for VectorData

# Build stage
FROM rust:1.75-bookworm as builder

# Install system dependencies
RUN apt-get update && apt-get install -y \
    cmake \
    pkg-config \
    libssl-dev \
    libclang-dev \
    && rm -rf /var/lib/apt/lists/*

# Set working directory
WORKDIR /app

# Copy manifest files
COPY Cargo.toml Cargo.lock ./
COPY proto/ ./proto/
COPY build.rs ./

# Create dummy source to cache dependencies
RUN mkdir src && echo "fn main() {}" > src/main.rs
RUN cargo build --release
RUN rm -rf src

# Copy actual source code
COPY src/ ./src/
COPY benches/ ./benches/
COPY tests/ ./tests/

# Build the actual application
RUN touch src/main.rs
RUN cargo build --release

# Runtime stage
FROM debian:bookworm-slim

# Install runtime dependencies
RUN apt-get update && apt-get install -y \
    ca-certificates \
    libssl3 \
    && rm -rf /var/lib/apt/lists/*

# Create non-root user
RUN useradd -r -s /bin/false vectordata

# Create data directory
RUN mkdir -p /data && chown vectordata:vectordata /data

# Copy binaries from builder stage
COPY --from=builder /app/target/release/vectordata-server /usr/local/bin/
COPY --from=builder /app/target/release/vectordata-client /usr/local/bin/

# Copy configuration
COPY config.toml /etc/vectordata/config.toml

# Set ownership
RUN chown -R vectordata:vectordata /etc/vectordata

# Switch to non-root user
USER vectordata

# Expose port
EXPOSE 8080

# Health check
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD vectordata-client health || exit 1

# Set default command
CMD ["vectordata-server", "--config", "/etc/vectordata/config.toml"]