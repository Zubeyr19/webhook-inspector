# ---- Build stage ----
FROM rust:1-slim AS builder
WORKDIR /app

# Cache dependencies first.
COPY Cargo.toml Cargo.lock ./
RUN mkdir src && echo "fn main() {}" > src/main.rs && \
    cargo build --release && rm -rf src

# Build the real binary.
COPY src ./src
COPY static ./static
RUN touch src/main.rs && cargo build --release

# ---- Runtime stage ----
FROM debian:bookworm-slim
WORKDIR /app

# ca-certificates is needed for outbound HTTPS replay requests.
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && \
    rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/target/release/webhook-inspector /usr/local/bin/webhook-inspector

ENV PORT=8080
ENV INBOX_CAPACITY=100
EXPOSE 8080

CMD ["webhook-inspector"]
