# KLines Engine service Dockerfile
FROM rustlang/rust:nightly-slim AS builder

# Install system dependencies
RUN apt-get update && apt-get install -y \
    pkg-config \
    libssl-dev \
    libpq-dev \
    ca-certificates \
    build-essential \
    cmake \
    git \
    protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy workspace Cargo.toml first for better caching
COPY Cargo.toml Cargo.lock ./

# Copy all workspace members for dependency resolution
COPY core/ ./core/
COPY api/ ./api/
COPY wss/ ./wss/
COPY db-processor/ ./db-processor/
COPY klines-engine/ ./klines-engine/
COPY store/ ./store/

# Build the KLines engine service
RUN cargo build --release --bin klines-engine

# Runtime stage - use same base as builder for GLIBC compatibility
FROM rustlang/rust:nightly-slim

# Install runtime dependencies
RUN apt-get update && apt-get install -y \
    ca-certificates \
    libssl3 \
    libpq5 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy the built binary
COPY --from=builder /app/target/release/klines-engine /usr/local/bin/klines-engine

# Set environment variables
ENV RUST_LOG=info

CMD ["klines-engine"]