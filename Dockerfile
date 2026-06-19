FROM rust:1.82-slim-bookworm AS builder
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=builder /app/target/release/webrtc-server /app/webrtc-server
ENV WS_ADDR=0.0.0.0:8080
ENV HTTP_ADDR=0.0.0.0:8081
EXPOSE 8080 8081
CMD ["/app/webrtc-server"]
