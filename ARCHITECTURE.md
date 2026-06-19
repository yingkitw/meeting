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

- `main` — Entry point. Binds the TCP listener and spawns the accept loop.
- `signaling` — WebSocket accept loop, per-connection read/write loop, message dispatch.
- `room` — RoomManager. Tracks which peers are in which rooms. Thread-safe via `tokio::sync::RwLock`.
- `message` — Serde types for all JSON messages.
- `error` — Structured error types and conversion helpers.

## Concurrency Model
- One `tokio::task` per WebSocket connection.
- Shared state (`RoomManager`) is an `Arc` protected by async-aware locks.
- Messages are sent via per-peer `tokio::sync::mpsc::UnboundedSender` channels to avoid blocking the read loop.

## Data Flow
1. Client opens WebSocket.
2. Server assigns a `PeerId` and stores the outgoing channel in `PeerRegistry`.
3. Client sends `join`.
4. `RoomManager` adds the peer to the room and broadcasts `peer-joined`.
5. Client sends `offer`/`answer`/`ice`.
6. Server resolves the target peer from `RoomManager` and forwards via the stored channel.
7. Client disconnects or sends `leave`.
8. Server removes the peer from the room and broadcasts `peer-left`.

## Key Design Decisions
- **No media processing**: This is a pure signaling server. Media never touches the server.
- **In-memory rooms**: Rooms are held in a `HashMap` for simplicity. Persistence is a future TODO item.
- **Unbounded channels**: Chosen for simplicity; the read loop should not block on slow consumers.
