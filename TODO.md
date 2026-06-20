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

## In Progress

## Pending

## Ideas / Brainstorming
- [ ] Selective subscriptions / selective forwarding (subscribers pick which tracks to receive)
- [ ] Simulcast / SVC (Scalable Video Coding) support
- [ ] Adaptive bitrate and bandwidth estimation
- [ ] Media recording / egress (save WebRTC streams to file)
- [ ] SIP gateway integration for PSTN / phone calls
- [ ] RTSP / RTP ingest for camera streaming
- [ ] WHIP / WHEP support (HTTP-based WebRTC ingestion)
- [ ] End-to-end encryption (E2EE) with DTLS-SRTP key management
- [ ] Breakout rooms (sub-rooms within a main room)
- [ ] Screen sharing with codec optimization
- [ ] Noise suppression / voice activity detection (VAD)
- [ ] Load balancing and region-based cascading
- [ ] Plugin / middleware architecture for extensibility
- [ ] SDKs for Web, iOS, Android, React Native, Unity, Flutter
