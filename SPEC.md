# Specification

## Overview
The signaling server enables WebRTC peer connections by relaying session descriptions and ICE candidates between peers in shared rooms.

## Transport
- WebSocket on port 8080 (configurable)
- Messages are JSON-encoded text frames

## Message Types

### Client → Server

| Type    | Fields                              | Description                    |
|---------|-------------------------------------|--------------------------------|
| `join`  | `room: string`                      | Join or create a room          |
| `offer` | `sdp: string`, `target: string`     | Send an SDP offer to a peer    |
| `answer`| `sdp: string`, `target: string`     | Send an SDP answer to a peer   |
| `ice`   | `candidate: string`, `target: string` | Forward an ICE candidate   |
| `leave` | —                                   | Leave the current room         |

### Server → Client

| Type      | Fields                              | Description                    |
|-----------|-------------------------------------|--------------------------------|
| `peer-joined` | `peer_id: string`               | Another peer joined the room   |
| `peer-left`   | `peer_id: string`               | Another peer left the room     |
| `offer`   | `sdp: string`, `peer_id: string`  | Incoming offer from a peer     |
| `answer`  | `sdp: string`, `peer_id: string`  | Incoming answer from a peer    |
| `ice`     | `candidate: string`, `peer_id: string` | Incoming ICE candidate    |
| `error`   | `message: string`                 | Server-side error              |
| `joined`  | `peer_id: string`, `room: string`, `peers: [string]` | Room join confirmation |

## Room Semantics
- Rooms are created on first `join` and destroyed when empty
- A peer can only be in one room at a time
- Messages with `target` are forwarded only to that peer
- `peer-joined` / `peer-left` are broadcast to all other peers in the room

## Error Handling
- Malformed JSON or unknown types return an `error` message
- Missing fields return an `error` message
- Sending to a nonexistent peer returns an `error` message

## IDs
- Peer IDs are UUID v4 strings assigned on connection
- Room IDs are arbitrary strings provided by the client
