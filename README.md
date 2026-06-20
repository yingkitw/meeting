# WebRTC Signaling Server

A lightweight WebRTC signaling server written in Rust. It handles SDP offer/answer exchange and ICE candidate forwarding between peers via WebSocket.

## Quick Start

```bash
# Build
cargo build --release

# Run with defaults
RUST_LOG=info cargo run -- --ws-addr 0.0.0.0:8080 --http-addr 0.0.0.0:8081

# Run with TLS
RUST_LOG=info cargo run -- --tls-cert cert.pem --tls-key key.pem --wss-addr 0.0.0.0:8443

# See all options
cargo run -- --help
```

The server listens on `ws://0.0.0.0:8080` and `http://0.0.0.0:8081` by default.

## Usage

Connect via WebSocket and send JSON messages:

- **Join a room**: `{"type":"join","room":"room-id"}`
- **Join with password**: `{"type":"join","room":"room-id","password":"secret"}`
- **Send an offer**: `{"type":"offer","sdp":"v=0...","target":"peer-id"}`
- **Send an answer**: `{"type":"answer","sdp":"v=0...","target":"peer-id"}`
- **Send ICE candidate**: `{"type":"ice","candidate":"candidate:...","target":"peer-id"}`
- **Broadcast to room**: `{"type":"broadcast","message":"hello"}`
- **Leave a room**: `{"type":"leave"}`

## HTTP Endpoints

- `GET /health` - Health check (`{"status":"ok"}`)
- `GET /metrics` - Runtime metrics JSON (peers, rooms, messages, rate-limited count)
- `GET /metrics/prometheus` - Prometheus text format metrics
- `GET /config` - TURN/STUN server configuration
- `GET /admin/rooms` - List all rooms with peer counts
- `GET /admin/rooms/{room}` - Room details (peers, locked, lobby, waiting, metadata)
- `POST /admin/rooms/{room}/metadata` - Set room metadata
- `DELETE /admin/rooms/{room}/metadata` - Clear room metadata
- `POST /admin/kick/{peer-id}` - Disconnect a peer

## CLI Options

| Flag | Default | Description |
|------|---------|-------------|
| `--ws-addr` | `0.0.0.0:8080` | WebSocket listener address |
| `--http-addr` | `0.0.0.0:8081` | HTTP listener address |
| `--wss-addr` | `0.0.0.0:8443` | WSS listener address |
| `--tls-cert` | - | Path to TLS certificate file |
| `--tls-key` | - | Path to TLS private key file |
| `--state-file` | `room_state.json` | Room password persistence file |
| `--max-room-size` | `0` | Maximum peers per room (0 = unlimited) |
| `--ping-interval` | `0` | WebSocket ping interval in seconds (0 = disabled) |
| `--log-format` | `pretty` | Log format: `pretty` or `json` |
| `--redis-url` | - | Redis URL for clustering (e.g., `redis://localhost:6379`) |
| `--jwt-secret` | - | Secret key for JWT token authentication |
| `--webhook-url` | - | URL to POST webhook events to |
| `--enable-logging-plugin` | - | Enable built-in plugin that logs all peer/room events |
| `--turn-url` | - | TURN server URL (can be specified multiple times) |
| `--turn-username` | - | TURN server username |
| `--turn-credential` | - | TURN server credential |
| `--max-message-size` | `65536` | Maximum WebSocket message size in bytes (0 = unlimited) |
| `--max-connections-per-ip` | `0` | Maximum new connections per IP per time window (0 = unlimited) |
| `--connection-rate-window` | `60` | Connection rate limit window in seconds |
| `--room-idle-timeout` | `0` | Room idle timeout in seconds (0 = disabled) |
| `--room-idle-check-interval` | `60` | Room idle check interval in seconds |

## Features

- **Room management** - Create and join rooms with optional password protection. Passwords are stored as bcrypt hashes
- **Room size limit** - Enforce maximum peers per room via `--max-room-size`
- **Broadcast** - Send messages to all peers in a room
- **Rate limiting** - Per-peer message rate limiting (100/sec window)
- **Message size limits** - Configurable maximum WebSocket payload size via `--max-message-size` (default 64KB)
- **Connection rate limiting** - Per-IP connection rate limiting via `--max-connections-per-ip` and `--connection-rate-window` (default 60s)
- **Room idle timeout** - Automatically shut down inactive rooms after configurable idle time via `--room-idle-timeout`
- **Message history** - Late joiners receive up to 64 recent messages
- **Metrics** - Atomic counters exposed via HTTP `/metrics` and `/metrics/prometheus`
- **Admin dashboard** - HTTP endpoints to list rooms and kick peers
- **TURN/STUN config** - HTTP `/config` endpoint returns ICE servers including a default STUN server; optional TURN servers can be configured via `--turn-url`, `--turn-username`, and `--turn-credential`
- **TLS/WSS** - Optional secure WebSocket listener via rustls
- **Ping/pong keepalive** - Configurable WebSocket ping interval
- **Structured logging** - JSON log output via `--log-format json`
- **OpenTelemetry tracing** - Distributed tracing with `tracing-opentelemetry`
- **API versioning** - Protocol version checked on every message
- **Clustering** - Redis pub/sub for multi-instance message relay via `--redis-url`
- **JWT authentication** - Token-based room access via `--jwt-secret`
- **Webhook events** - HTTP callbacks for peer_joined, peer_left, room_created, room_destroyed
- **Plugin architecture** - Extensible middleware hooks for connect, disconnect, messages, join, and leave events
- **Per-peer roles** - First peer in a room becomes moderator; moderator-only actions for lock, unlock, kick, lobby, admit, deny
- **Data channel relay** - Forward arbitrary data messages between peers
- **Persistence** - Room passwords saved to `room_state.json` on shutdown and restored on startup
- **Graceful shutdown** - Ctrl+C triggers clean state persistence

## Docker

```bash
docker build -t meeting .
docker run -p 8080:8080 -p 8081:8081 meeting
```

## Architecture

See [ARCHITECTURE.md](ARCHITECTURE.md) for design details.

## Specification

See [SPEC.md](SPEC.md) for protocol specification.

## TODO

See [TODO.md](TODO.md) for planned features.
