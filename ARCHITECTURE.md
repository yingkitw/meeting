# Architecture

## Components

```
┌──────────────┐      WebSocket       ┌──────────────────┐
│   Client A   │◄────────────────────►│                  │
└──────────────┘                      │   Signaling      │
                                      │   Server         │
┌──────────────┐      WebSocket       │                  │
│   Client B   │◄────────────────────►│  - RoomManager   │
└──────────────┘                      │  - PeerRegistry  │
                                      └──────────────────┘
```

## Modules

- `main` — Entry point. CLI parsing, initialization, and graceful shutdown.
- `signaling` — WebSocket accept loop, per-connection read/write loop, message dispatch.
- `room` — RoomManager. Tracks which peers are in which rooms. Thread-safe via `tokio::sync::RwLock`.
- `message` — Serde types for all JSON messages and protocol version constant.
- `error` — Structured error types and conversion helpers.
- `auth` — Room password protection and JWT token validation.
- `metrics` — Atomic counters for peers, rooms, and messages.
- `rate_limiter` — Token-bucket rate limiter per peer (100 msg/sec).
- `tls` — TLS certificate loading for WSS support.
- `cluster` — Redis pub/sub publisher and subscriber for multi-instance clustering.
- `webhook` — HTTP client for sending peer/room lifecycle events.
- `session restore` — Delayed peer cleanup with grace-period reconnection. When `--session-grace-period` is enabled, disconnected peers are kept in their room for a configurable duration. Reconnecting with a valid `session_token` swaps the WebSocket handle seamlessly.
- `breakout rooms` — Sub-rooms within a main room. `RoomManager` tracks parent relationships so peers can move into breakout rooms (`breakout {name}`) and return to the parent (`return`).

## Concurrency Model
- One `tokio::task` per WebSocket connection.
- Shared state (`RoomManager`) is an `Arc` protected by async-aware locks.
- Messages are sent via per-peer `tokio::sync::mpsc::UnboundedSender` channels to avoid blocking the read loop.

## Data Flow
1. Client opens WebSocket.
2. Server assigns a `PeerId` and stores the outgoing channel in `PeerRegistry`.
3. Client sends `join` (optionally with `password` or `token`).
4. `Auth` validates credentials. `RoomManager` adds the peer to the room and broadcasts `peer-joined`.
5. Webhook fires `room_created` (if new) and `peer_joined`.
6. Client sends `offer`/`answer`/`ice`/`data-channel`.
7. Server resolves the target peer from `RoomManager`, forwards via the stored channel, and publishes to Redis cluster if configured.
8. Client sends `breakout {name}` to create a sub-room; `RoomManager` records the parent relationship and moves the peer.
9. Client sends `return` to move back to the parent room.
10. Client disconnects or sends `leave`.
11. If `--session-grace-period` is enabled and the peer was in a room, a delayed cleanup task is spawned. If the peer reconnects with a valid token within the grace period, the new WebSocket handle replaces the old one and `peer-reconnected` is broadcast instead of `peer-left`.
12. Otherwise, server removes the peer from the room, broadcasts `peer-left`, and fires webhook `peer_left` / `room_destroyed`.

## Key Design Decisions
- **No media processing**: This is a pure signaling server. Media never touches the server.
- **In-memory rooms**: Rooms and peer mappings are held in `HashMap`s for performance.
- **Room password persistence**: Passwords are saved to a JSON file on shutdown and restored on startup.
- **Unbounded channels**: Chosen for simplicity; the read loop should not block on slow consumers.
- **Optional clustering**: Redis pub/sub is opt-in via `--redis-url`. When disabled, the server runs as a single instance with no external dependencies.
- **Optional observability**: OpenTelemetry tracing, Prometheus metrics, and webhooks are all opt-in.
