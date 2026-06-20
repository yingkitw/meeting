# TODO

## Done
- [x] Project scaffolding (Cargo, README, SPEC, ARCHITECTURE, Dockerfile)
- [x] Basic WebSocket signaling server
- [x] Room management with peer tracking
- [x] SDP offer/answer exchange
- [x] ICE candidate forwarding
- [x] Connection state tracking (join/leave)
- [x] Error handling with structured types
- [x] HTTP health check endpoint
- [x] Metrics (peer count, message rate, room count)
- [x] Authentication for room access
- [x] TURN/STUN server configuration endpoint
- [x] Message history for late joiners
- [x] Rate limiting per peer
- [x] Integration tests with real WebSocket clients
- [x] Docker image build
- [x] TLS/WSS support
- [x] Room persistence across restarts
- [x] Admin dashboard (list rooms, kick peers, view metrics)
- [x] Room size limit and peer count enforcement
- [x] Broadcast message type (server → all room peers)
- [x] WebSocket ping/pong keepalive with configurable interval
- [x] Structured logging (JSON format option)
- [x] Prometheus metrics export format
- [x] API versioning for message protocol
- [x] OpenTelemetry tracing integration
- [x] Clustering support (Redis pub/sub for multi-instance)
- [x] JWT token-based authentication
- [x] Webhook events (peer joined/left, room created/destroyed)
- [x] Data channel relay message type
- [x] Automatic reconnection / resiliency with session restore
- [x] Breakout rooms (sub-rooms within a main room)
- [x] End-to-end encryption (E2EE) key exchange for insertable streams
- [x] Selective subscriptions / selective forwarding (subscribers pick which peers to receive from)
- [x] Voice activity detection (VAD) signaling (speaking events)
- [x] Screen sharing signaling (start/stop events)
- [x] Simulcast / SVC layer negotiation signaling
- [x] Adaptive bitrate and bandwidth estimation signaling
- [x] Participant metadata / presence signaling (display name, role, avatar)
- [x] Room lock / unlock signaling (prevent new joins mid-session)
- [x] Moderator kick via WebSocket message (room-level, not just admin HTTP)
- [x] Waiting room / lobby with admit/deny flow
- [x] Raised hand / reaction signaling (emoji reactions, hand raised)
- [x] Audit / optimization pass (deduplicate signaling logic, fix clippy warnings, remove dead code)
- [x] Plugin / middleware architecture for extensibility
- [x] Room metadata HTTP API (set/get room title, description, settings via admin endpoints)
- [x] Per-peer permissions / roles within rooms (moderator vs participant, can-kick, can-lock, etc.)
- [x] TURN server configuration and integration in /config endpoint
- [x] WebSocket message size limits (DoS prevention — limit max payload size per message)
- [x] Connection rate limiting per IP (prevent rapid connection abuse)
- [x] Room password hashing (bcrypt, not plaintext)
- [x] Room idle timeout / TTL (auto-destroy rooms after configurable idle time)

## In Progress

## Pending

## Ideas / Brainstorming
- [ ] Media recording / egress (save WebRTC streams to file)
- [ ] SIP gateway integration for PSTN / phone calls
- [ ] RTSP / RTP ingest for camera streaming
- [ ] WHIP / WHEP support (HTTP-based WebRTC ingestion)
- [ ] End-to-end encryption (E2EE) with DTLS-SRTP key management
- [ ] Load balancing and region-based cascading
- [ ] SDKs for Web, iOS, Android, React Native, Unity, Flutter
- [ ] Server-to-server direct cascading (WebSocket/HTTP forwarding between instances without Redis)
- [ ] WebSocket permessage-deflate compression (blocked: tokio-tungstenite PR #251 open for 3+ years without merge)
