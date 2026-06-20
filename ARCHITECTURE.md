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
- `plugin` — Middleware architecture for extensibility. A `Plugin` trait exposes hooks for `on_connect`, `on_disconnect`, `on_client_message`, `on_peer_join`, and `on_peer_leave`. A `PluginRegistry` invokes plugins sequentially. Plugins can short-circuit message processing by returning an error from `on_client_message`. Built-in `LoggingPlugin` included.
- `session restore` — Delayed peer cleanup with grace-period reconnection. When `--session-grace-period` is enabled, disconnected peers are kept in their room for a configurable duration. Reconnecting with a valid `session_token` swaps the WebSocket handle seamlessly.
- `breakout rooms` — Sub-rooms within a main room. `RoomManager` tracks parent relationships so peers can move into breakout rooms (`breakout {name}`) and return to the parent (`return`).
- `e2ee key exchange` — Peers can broadcast encryption keys (`e2ee-key {key}`) to all room participants. Keys are buffered in room history so late joiners receive them, and published to the cluster if configured.
- `selective subscriptions` — Per-peer subscription sets control which senders' `broadcast` and `e2ee-key` messages are forwarded. Auto-subscribed on `join` for backward compatibility; peers can `subscribe`/`unsubscribe` to opt in/out. Targeted messages (offer/answer/ice/data-channel) are unaffected.
- `VAD signaling` — Peers report voice activity via `speaking {active}`. The server relays these events to subscribed room peers, enabling client-side "who's speaking" indicators without media processing on the server.
- `screen share signaling` — Peers report screen sharing state via `screen-share {active}`. The server relays these events to subscribed room peers, enabling layout changes and UI indicators without media processing on the server.
- `simulcast layer negotiation` — Peers send targeted `layers {target, layers}` messages to request specific simulcast layers from a publisher (e.g., `["low", "mid", "high"]`). The server forwards these like offer/answer, enabling SVC layer negotiation in selective forwarding scenarios without media processing on the server.
- `bandwidth signaling` — Peers send targeted `bandwidth {target, bitrate}` messages to report estimated available bandwidth (bps) to publishers. The server forwards these like offer/answer, enabling client-side adaptive bitrate without server-side media processing.
- `presence signaling` — Peers broadcast `presence {display_name, role, avatar}` to share participant metadata with subscribed room peers, enabling rich UI (display names, moderator badges, avatars) without server-side media processing.
- `room metadata` — Arbitrary JSON strings can be attached to rooms via HTTP admin endpoints (`POST /admin/rooms/{room}/metadata` and `DELETE /admin/rooms/{room}/metadata`). Metadata is returned in `GET /admin/rooms/{room}` and automatically cleaned up when the room becomes empty.
- `room lock/unlock` — Moderators can send `lock`/`unlock` to control whether new peers may join. Non-moderators receive an error. Lock state is tracked per-room in `RoomManager` and automatically cleared when a room becomes empty. Joining a locked room returns an error.
- `room password hashing` — Room passwords are hashed with bcrypt before storage. The `RoomAuth` module provides `set_password` (hashes plaintext), `restore_password` (stores pre-hashed values for state restore), and `is_authorized` (verifies with bcrypt). Password hashes are persisted to `room_state.json` on shutdown and restored on startup.
- `room idle timeout` — Rooms with no activity (join, leave, or message storage) for longer than the configured threshold are automatically shut down by a background task. All peers in the room receive an `error` with `room closed: idle timeout`. Activity timestamps are tracked per-room in `RoomManager` and updated on `join`, `leave`, and `store_message`. Configurable via `--room-idle-timeout` and `--room-idle-check-interval`.
- `peer roles / moderator permissions` — The first peer to join a room is automatically assigned the `moderator` role; all subsequent joiners are `participant`s. The server enforces moderator-only restrictions on `lock`, `unlock`, `kick`, `lobby`, `admit`, and `deny`. Non-moderators attempting these actions receive an `error` with `moderator only`. The `joined` and `peer-joined` server messages include a `role` field so clients can display moderator badges.
- `moderator kick` — Moderators can send `kick {peer_id}` to remove another peer from the room. The kicked peer receives a `kick` message followed by a WebSocket close. Remaining room members receive a `kicked` event. The kicked peer can rejoin with a new connection.
- `waiting room / lobby` — Moderators can enable lobby mode via `lobby {enabled}`. When lobby mode is active, new joiners are placed in a waiting queue instead of joining immediately. Room members receive `waiting {peer_id}` notifications and moderators can `admit` or `deny` waiting peers. Admitted peers receive `joined` with history replay; denied peers receive a `denied` message. Waiting peers are cleaned up on disconnect or `leave`.
- `message size limits` — Configurable maximum WebSocket payload size enforced on every incoming text message. Oversized messages receive an `error` with `message too large` and the connection is gracefully closed. Default limit is 64KB, configurable via `--max-message-size` (0 = unlimited).
- `connection rate limiting` — Per-IP connection rate limiting enforced at the TCP accept level before the WebSocket handshake. Connections from an IP that exceed the configured threshold within the time window are silently dropped. Configurable via `--max-connections-per-ip` and `--connection-rate-window` (default 60s window).
- `raise hand / reaction signaling` — Peers report hand raise/lower status via `raise-hand {active}` and send emoji reactions via `reaction {emoji}`. The server relays these events to subscribed room peers, enabling "who wants to speak" indicators and real-time reactions without server-side media processing.

## Concurrency Model
- One `tokio::task` per WebSocket connection.
- Shared state (`RoomManager`) is an `Arc` protected by async-aware locks.
- Messages are sent via per-peer `tokio::sync::mpsc::UnboundedSender` channels to avoid blocking the read loop.

## Data Flow
1. Client opens WebSocket.
2. Server assigns a `PeerId` and stores the outgoing channel in `PeerRegistry`.
3. Plugin `on_connect` hook fires for all registered plugins.
4. Client sends `join` (optionally with `password` or `token`).
5. Plugin `on_client_message` hook fires. If any plugin returns an error, the message is rejected and an error is sent back to the client.
6. `Auth` validates credentials. `RoomManager` adds the peer to the room, assigns the `moderator` role if they are the first peer or `participant` otherwise, and broadcasts `peer-joined` with the role.
7. Plugin `on_peer_join` hook fires for the room.
8. Webhook fires `room_created` (if new) and `peer_joined`.
9. Client sends `offer`/`answer`/`ice`/`data-channel`/`e2ee-key`.
10. Plugin `on_client_message` hook fires for each message.
11. Server resolves the target peer from `RoomManager`, forwards via the stored channel, and publishes to Redis cluster if configured. `e2ee-key` is broadcast to subscribed room peers and buffered in history.
12. Client sends `speaking {active}` to report voice activity; the server relays it to subscribed room peers for UI indicators.
13. Client sends `screen-share {active}` to report screen sharing state; the server relays it to subscribed room peers for layout changes.
14. Client sends `layers {target, layers}` to request specific simulcast layers from a publisher; the server forwards it to the target peer.
15. Client sends `bandwidth {target, bitrate}` to report bandwidth constraints; the server forwards it to the target peer for adaptive bitrate decisions.
16. Client sends `presence {display_name, role, avatar}` to broadcast participant metadata; the server relays it to subscribed room peers.
17. Client sends `lock`/`unlock` to control whether new peers may join the current room. Moderator permission is enforced. Existing room members receive `locked`/`unlocked` events.
18. Client sends `kick {peer_id}` to remove a peer from the current room. Moderator permission is enforced. The kicked peer receives a `kick` message and their connection is closed. Remaining room members receive a `kicked` event. Plugin `on_peer_leave` fires for the kicked peer.
19. Client sends `lobby {enabled}` to toggle lobby mode for the current room. Moderator permission is enforced. When enabled, new joiners are queued as waiting peers. Room members receive `waiting` notifications and moderators can `admit` or `deny` them.
20. Client sends `raise-hand {active}` to report hand raise/lower status; the server relays it to subscribed room peers for "who wants to speak" UI indicators.
21. Client sends `reaction {emoji}` to send an emoji reaction; the server relays it to subscribed room peers for real-time reactions.
22. Client sends `subscribe`/`unsubscribe` to control which peers' broadcast, e2ee-key, speaking, screen-share, presence, raise-hand, and reaction messages they receive.
23. Client sends `breakout {name}` to create a sub-room; `RoomManager` records the parent relationship and moves the peer. Plugin `on_peer_leave` fires for the old room and `on_peer_join` for the breakout room.
24. Client sends `return` to move back to the parent room. Plugin `on_peer_leave` fires for the breakout room and `on_peer_join` for the parent room.
25. Client disconnects or sends `leave`.
26. Plugin `on_peer_leave` fires when a peer leaves a room (explicit `leave`, `kick`, `breakout`, `return`, or disconnect cleanup).
27. If `--session-grace-period` is enabled and the peer was in a room, a delayed cleanup task is spawned. If the peer reconnects with a valid token within the grace period, the new WebSocket handle replaces the old one and `peer-reconnected` is broadcast instead of `peer-left`.
28. Otherwise, server removes the peer from the room, broadcasts `peer-left`, and fires webhook `peer_left` / `room_destroyed`. Lock state, lobby state, room metadata, and peer roles are cleared if the room becomes empty.
29. Plugin `on_disconnect` hook fires when the WebSocket connection closes.

## Key Design Decisions
- **No media processing**: This is a pure signaling server. Media never touches the server.
- **In-memory rooms**: Rooms and peer mappings are held in `HashMap`s for performance.
- **Room password persistence**: Passwords are saved to a JSON file on shutdown and restored on startup.
- **Unbounded channels**: Chosen for simplicity; the read loop should not block on slow consumers.
- **Optional clustering**: Redis pub/sub is opt-in via `--redis-url`. When disabled, the server runs as a single instance with no external dependencies.
- **Optional observability**: OpenTelemetry tracing, Prometheus metrics, and webhooks are all opt-in.
