FROM rust:1.82-slim-bookworm AS builder
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=builder /app/target/release/meeting /app/meeting
EXPOSE 8080 8081
CMD ["/app/meeting", "--ws-addr", "0.0.0.0:8080", "--http-addr", "0.0.0.0:8081"]
