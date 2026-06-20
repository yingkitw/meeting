# Specification

## Overview
The signaling server enables WebRTC peer connections by relaying session descriptions and ICE candidates between peers in shared rooms.

## Transport
- WebSocket on port 8080 (configurable)
- Messages are JSON-encoded text frames

## Message Types

### Client → Server

All client messages may include an optional `version` field (default: `1`).

| Type    | Fields                                             | Description                    |
|---------|----------------------------------------------------|--------------------------------|
| `join`  | `room: string`, `password: string?`, `token: string?`, `version?: number` | Join or create a room |
| `offer` | `sdp: string`, `target: string`                    | Send an SDP offer to a peer    |
| `answer`| `sdp: string`, `target: string`                    | Send an SDP answer to a peer   |
| `ice`   | `candidate: string`, `target: string`             | Forward an ICE candidate       |
| `broadcast` | `message: string`                              | Broadcast to all room peers    |
| `data-channel` | `target: string`, `data: string`            | Forward data to a peer         |
| `reconnect` | `peer_id: string`, `session_token: string` | Restore a disconnected session |
| `breakout` | `name: string`                                    | Create/join a breakout sub-room |
| `return` | —                                                  | Return from breakout to parent room |
| `e2ee-key` | `key: string`                                     | Broadcast an E2EE key to room peers |
| `subscribe` | `peer_id: string`                               | Subscribe to a peer's broadcasts/keys |
| `unsubscribe` | `peer_id: string`                             | Unsubscribe from a peer's broadcasts/keys |
| `speaking` | `active: boolean`                                | Report voice activity status to room |
| `screen-share` | `active: boolean`                            | Report screen sharing start/stop to room |
| `layers` | `target: string`, `layers: [string]`              | Request simulcast layers from a peer |
| `bandwidth` | `target: string`, `bitrate: number`            | Report bandwidth / request bitrate from a peer |
| `presence` | `display_name: string?`, `role: string?`, `avatar: string?` | Update participant metadata in room |
| `lock` | —                                                    | Lock the current room (prevent new joins) |
| `unlock` | —                                                  | Unlock the current room (allow new joins) |
| `kick` | `peer_id: string`                                  | Remove a peer from the current room |
| `lobby` | `enabled: boolean`                                | Enable/disable lobby mode for the current room |
| `admit` | `peer_id: string`                                   | Admit a waiting peer into the room |
| `deny` | `peer_id: string`                                    | Deny a waiting peer from joining the room |
| `raise-hand` | `active: boolean`                          | Raise or lower hand in the room |
| `reaction` | `emoji: string`                              | Send an emoji reaction to the room |
| `leave` | —                                                  | Leave the current room         |

### Server → Client

All server messages include a `version: number` field (current: `1`).

| Type      | Fields                              | Description                    |
|-----------|-------------------------------------|--------------------------------|
| `welcome` | `peer_id: string`, `session_token: string` | Connection welcome (when reconnection is enabled) |
| `joined`  | `peer_id: string`, `room: string`, `peers: [string]`, `role: string?` | Room join confirmation |
| `history` | `messages: [string]`                | Replay of recent room messages |
| `peer-joined` | `peer_id: string`, `role: string?` | Another peer joined the room   |
| `peer-left`   | `peer_id: string`               | Another peer left the room     |
| `peer-reconnected` | `peer_id: string`          | A peer reconnected after a brief disconnect |
| `reconnected` | `peer_id: string`, `room: string`, `peers: [string]` | Session restore confirmation |
| `offer`   | `sdp: string`, `peer_id: string`  | Incoming offer from a peer     |
| `answer`  | `sdp: string`, `peer_id: string`  | Incoming answer from a peer    |
| `ice`     | `candidate: string`, `peer_id: string` | Incoming ICE candidate    |
| `broadcast` | `peer_id: string`, `message: string` | Incoming broadcast       |
| `data-channel` | `peer_id: string`, `data: string` | Incoming data message   |
| `e2ee-key` | `peer_id: string`, `key: string`  | Incoming E2EE key from a peer  |
| `speaking` | `peer_id: string`, `active: boolean` | Peer voice activity status    |
| `screen-share` | `peer_id: string`, `active: boolean` | Peer screen sharing status  |
| `layers` | `peer_id: string`, `layers: [string]` | Peer simulcast layer request |
| `bandwidth` | `peer_id: string`, `bitrate: number` | Peer bandwidth report/request |
| `presence` | `peer_id: string`, `display_name: string?`, `role: string?`, `avatar: string?` | Peer metadata update |
| `locked` | `room: string`                     | Room has been locked by a peer |
| `unlocked` | `room: string`                   | Room has been unlocked by a peer |
| `kicked` | `peer_id: string`, `reason: string` | A peer has been kicked from the room |
| `waiting` | `peer_id: string`                  | A peer is waiting to join the room (lobby mode) |
| `denied` | `reason: string`                    | A peer's join request was denied |
| `raise-hand` | `peer_id: string`, `active: boolean` | Peer raised or lowered hand |
| `reaction` | `peer_id: string`, `emoji: string` | Peer sent an emoji reaction |
| `error`   | `message: string`                 | Server-side error              |

## Room Semantics
- Rooms are created on first `join` and destroyed when empty
- A peer can only be in one room at a time
- Messages with `target` are forwarded only to that peer
- `peer-joined` / `peer-left` are broadcast to all other peers in the room
- The first peer to join a room may optionally set a `password`; subsequent joins must provide the same password
- When `--jwt-secret` is set, `join` requires a valid `token` signed with HS256 and containing the matching `room` claim
- Recent messages (offers, answers, ICE, broadcast, data-channel, e2ee-key) are buffered per room (up to 64) and replayed as `history` to late joiners
- A configurable `max-room-size` can reject joins when the room is full
- When `--session-grace-period` is set, a disconnected peer's session is kept alive for the configured duration. If the peer reconnects with the same `peer_id` and `session_token` within that window, their session is restored seamlessly without broadcasting `peer-left` / `peer-joined`
- `breakout { name }` creates a sub-room named `{current_room}#{name}`, records the parent relationship, and moves the peer there. Parent room peers receive `peer-left`; breakout room peers (if any) receive `peer-joined`
- `return` moves a peer from a breakout room back to its parent room. Breakout peers receive `peer-left`; parent room peers receive `peer-joined`
- Breakout rooms are destroyed when empty, just like regular rooms
- On `join`, new peers are automatically subscribed to all existing room peers (and vice versa), preserving backward-compatible broadcast behavior
- `subscribe { peer_id }` / `unsubscribe { peer_id }` allow peers to opt in/out of receiving `broadcast` and `e2ee-key` messages from specific peers
- Targeted messages (`offer`, `answer`, `ice`, `data-channel`) are always forwarded regardless of subscription state
- `speaking { active }` reports voice activity status and is broadcast to subscribed room peers (useful for "who's speaking" UI indicators)
- `screen-share { active }` reports screen sharing start/stop and is broadcast to subscribed room peers (useful for layout changes and UI indicators)
- `layers { target, layers }` is a targeted message sent by a subscriber to a publisher to request specific simulcast layers (e.g., `["low", "mid", "high"]`), enabling SVC layer negotiation in selective forwarding scenarios
- `bandwidth { target, bitrate }` is a targeted message for adaptive bitrate signaling. Subscribers report estimated available bandwidth (bps) to publishers, enabling clients to adjust encoding quality without server-side media processing
- `presence { display_name, role, avatar }` broadcasts participant metadata (display name, role, avatar URL) to subscribed room peers, enabling rich UI without server-side media processing
- `lock` locks the current room, preventing new peers from joining until `unlock` is sent. Existing room members receive a `locked` event. Lock state is automatically cleared when the room becomes empty
- `unlock` unlocks the current room, allowing new joins again. Existing room members receive an `unlocked` event
- `kick { peer_id }` removes a peer from the current room. The kicked peer receives a `kick` message with a reason, followed by a WebSocket close. Remaining room members receive a `kicked` event. Kicked peers can rejoin the room with a new connection
- `lobby { enabled }` toggles lobby mode for the current room. When enabled, new joiners are placed in a waiting queue instead of joining immediately
- `admit { peer_id }` moves a waiting peer into the room. The admitted peer receives `joined` and existing members receive `peer-joined`. Message history is replayed to the admitted peer
- `deny { peer_id }` removes a waiting peer from the queue. The denied peer receives a `denied` message with a reason
- When lobby mode is active, new joiners receive a `waiting` message (as acknowledgment) and room members receive `waiting { peer_id }` notifications
- `raise-hand { active }` reports hand raise/lower status and is broadcast to subscribed room peers (useful for "who wants to speak" UI indicators)
- `reaction { emoji }` sends an emoji reaction and is broadcast to subscribed room peers (useful for real-time reactions without chat)
- **Moderator role**: The first peer to join a room is automatically assigned the `moderator` role. All subsequent joiners are `participant`s
- Moderator-only actions: `lock`, `unlock`, `kick`, `lobby`, `admit`, `deny`. Non-moderators attempting these actions receive an `error` with `moderator only`
- When a peer leaves or disconnects, their subscription entries are cleaned up

## Error Handling
- Malformed JSON or unknown types return an `error` message
- Missing fields return an `error` message
- Sending to a nonexistent peer returns an `error` message
- Joining a password-protected room with an incorrect or missing password returns `unauthorized`. Room passwords are stored as bcrypt hashes, not plaintext
- Exceeding the per-peer rate limit (100 messages/sec) returns `rate limited`
- Joining a room that has reached its size limit returns `room full`
- Joining a locked room returns `room is locked`
- Sending a message exceeding `max_message_size` returns `message too large` and the connection is closed
- Exceeding the per-IP connection rate limit causes the TCP connection to be dropped before the WebSocket handshake
- Rooms idle for longer than `--room-idle-timeout` are automatically shut down and all peers receive `room closed: idle timeout`
- Kicking a peer who is not in the same room returns `peer not found in room`
- Admitting or denying a peer who is not waiting returns `peer not waiting`

## HTTP Endpoints

| Method | Path                     | Response                              | Description                    |
|--------|--------------------------|---------------------------------------|--------------------------------|
| `GET`  | `/health`                | `{"status":"ok"}`                    | Health check                   |
| `GET`  | `/metrics`               | `{"peers_connected":N,...}`          | Runtime counters (JSON)        |
| `GET`  | `/metrics/prometheus`    | Prometheus text format                | Runtime counters (Prometheus)  |
| `GET`  | `/config`                | `{"ice_servers":[...]}`              | ICE server list (STUN + optional TURN) |
| `GET`  | `/admin/rooms`           | `[["room-id",["peer-id",...]],...]` | List all rooms with peers      |
| `GET`  | `/admin/rooms/{room}`    | `{"room":"...","peers":[...],"size":N,"locked":bool,"lobby":bool,"waiting":[...],"metadata":...}` | Room details including metadata |
| `POST` | `/admin/rooms/{room}/metadata` | `ok`                            | Set room metadata (arbitrary JSON string) |
| `DELETE` | `/admin/rooms/{room}/metadata` | `ok`                          | Clear room metadata            |
| `POST` | `/admin/kick/{peer-id}`  | `ok`                                  | Disconnect a peer              |

## API Versioning
- The current protocol version is `1`
- Client messages may omit `version`; it defaults to `1`
- Server messages always include `version: 1`
- A `version` mismatch returns an `error` message with `protocol version mismatch`

## Clustering
- Enabled by passing `--redis-url` (e.g., `redis://localhost:6379`)
- All room messages (offer, answer, ice, broadcast, data-channel) are published to Redis channel `meeting:room:{room_id}`
- Each instance subscribes to `meeting:room:*` and forwards received messages to local peers
- Enables horizontal scaling across multiple server instances

## Webhooks
- Enabled by passing `--webhook-url`
- Events are sent as HTTP POST with JSON body: `{ "event": "...", "payload": {...} }`
- Events: `peer_joined`, `peer_left`, `room_created`, `room_destroyed`

## Plugins

The server supports a plugin / middleware architecture for extensibility. A `Plugin` trait exposes lifecycle hooks that are invoked at key points:

| Hook | Trigger | Behavior |
|------|---------|----------|
| `on_connect` | After a peer's WebSocket is accepted | Fire for every registered plugin |
| `on_disconnect` | After a peer's WebSocket closes | Fire for every registered plugin |
| `on_client_message` | Before processing any client message | Fire sequentially; if any plugin returns an error, the message is rejected and an `error` is sent to the client |
| `on_server_message` | Before sending any server message | Fire for every registered plugin |
| `on_peer_join` | After a peer successfully joins a room | Fire for every registered plugin |
| `on_peer_leave` | After a peer leaves a room (explicit leave, kick, breakout, return, or disconnect cleanup) | Fire for every registered plugin |

Plugins are registered via `PluginRegistry::add` and installed on the server via `SignalingServer::set_plugin_registry`. The built-in `LoggingPlugin` logs all events at the `info` level and can be enabled via `--enable-logging-plugin`.

## IDs
- Peer IDs are UUID v4 strings assigned on connection
- Room IDs are arbitrary strings provided by the client
