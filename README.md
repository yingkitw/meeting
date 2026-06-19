# WebRTC Signaling Server

A lightweight WebRTC signaling server written in Rust. It handles SDP offer/answer exchange and ICE candidate forwarding between peers via WebSocket.

## Quick Start

```bash
# Build
cargo build --release

# Run
RUST_LOG=info cargo run
```

The server listens on `ws://0.0.0.0:8080` by default.

## Usage

Connect via WebSocket and send JSON messages:

- **Join a room**: `{"type":"join","room":"room-id"}`
- **Join with password**: `{"type":"join","room":"room-id","password":"secret"}`
- **Send an offer**: `{"type":"offer","sdp":"v=0...","target":"peer-id"}`
- **Send an answer**: `{"type":"answer","sdp":"v=0...","target":"peer-id"}`
- **Send ICE candidate**: `{"type":"ice","candidate":"candidate:...","target":"peer-id"}`
- **Leave a room**: `{"type":"leave"}`

## HTTP Endpoints

- `GET /health` - Health check (`{"status":"ok"}`)
- `GET /metrics` - Runtime metrics (peers, rooms, messages, rate-limited count)
- `GET /config` - TURN/STUN server configuration

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `WS_ADDR` | `0.0.0.0:8080` | WebSocket listener address |
| `HTTP_ADDR` | `0.0.0.0:8081` | HTTP listener address |
| `WSS_ADDR` | `0.0.0.0:8443` | WSS listener address (when TLS is configured) |
| `TLS_CERT` | - | Path to TLS certificate file |
| `TLS_KEY` | - | Path to TLS private key file |

## Features

- **Room management** - Create and join rooms with optional password protection
- **Rate limiting** - Per-peer message rate limiting (100/sec window)
- **Message history** - Late joiners receive up to 64 recent messages
- **Metrics** - Atomic counters exposed via HTTP `/metrics`
- **TURN/STUN config** - HTTP endpoint returning ICE server configuration
- **TLS/WSS** - Optional secure WebSocket listener via rustls
- **Persistence** - Room passwords saved to `room_state.json` on shutdown and restored on startup
- **Graceful shutdown** - Ctrl+C triggers clean state persistence

## Docker

```bash
docker build -t webrtc-server .
docker run -p 8080:8080 -p 8081:8081 webrtc-server
```

## Architecture

See [ARCHITECTURE.md](ARCHITECTURE.md) for design details.

## Specification

See [SPEC.md](SPEC.md) for protocol specification.

## TODO

See [TODO.md](TODO.md) for planned features.
