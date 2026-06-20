use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};
use futures_util::{SinkExt, StreamExt};

fn http_json_response(body: &str) -> String {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
        body.len(), body
    )
}

fn http_text_response(content_type: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: {}\r\nContent-Length: {}\r\n\r\n{}",
        content_type, body.len(), body
    )
}

async fn start_test_server() -> (tokio::task::JoinHandle<()>, u16, u16) {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_port = ws_listener.local_addr().unwrap().port();

    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_port = http_listener.local_addr().unwrap().port();

    let server = std::sync::Arc::new(meeting::signaling::SignalingServer::new());
    let server_ws = server.clone();
    let server_http = server.clone();

    let handle = tokio::spawn(async move {
        let ws_task = tokio::spawn(async move {
            loop {
                match timeout(Duration::from_millis(500), ws_listener.accept()).await {
                    Ok(Ok((stream, _))) => {
                        let s = server_ws.clone();
                        tokio::spawn(async move {
                            s.handle_connection(stream).await;
                        });
                    }
                    _ => continue,
                }
            }
        });

        let http_task = tokio::spawn(async move {
            while let Ok((mut stream, _)) = http_listener.accept().await {
                let mut buf = [0u8; 2048];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let request_line = req.lines().next().unwrap_or("");
                let path = request_line.split_whitespace().nth(1).unwrap_or("");
                let response: String = if request_line.starts_with("GET /health") {
                    http_json_response(r#"{"status":"ok"}"#)
                } else if request_line.starts_with("GET /metrics") {
                    let body = serde_json::to_string(&server_http.metrics().snapshot()).unwrap_or_default();
                    http_json_response(&body)
                } else if request_line.starts_with("GET /config") {
                    let body = serde_json::json!({
                        "ice_servers": server_http.get_ice_servers(),
                    });
                    http_json_response(&body.to_string())
                } else if request_line.starts_with("GET /metrics/prometheus") {
                    http_text_response("text/plain; charset=utf-8", &server_http.metrics().to_prometheus())
                } else if request_line.starts_with("GET /admin/rooms/") && !path.contains("/metadata") {
                    let parts: Vec<&str> = path.split('/').collect();
                    let room_id = parts.get(3).copied().unwrap_or("");
                    if !room_id.is_empty() {
                        let body = serde_json::json!({
                            "room": room_id,
                            "peers": server_http.room_peers(&room_id.to_string()).await,
                            "size": server_http.room_size(&room_id.to_string()).await,
                            "locked": server_http.is_room_locked(&room_id.to_string()).await,
                            "lobby": server_http.room_lobby_enabled(&room_id.to_string()).await,
                            "waiting": server_http.waiting_peers(&room_id.to_string()).await,
                            "metadata": server_http.get_room_metadata(&room_id.to_string()).await,
                        });
                        http_json_response(&body.to_string())
                    } else {
                        "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n".to_string()
                    }
                } else if request_line.starts_with("GET /admin/rooms") {
                    let body = serde_json::to_string(&server_http.all_rooms().await).unwrap_or_else(|_| "[]".to_string());
                    http_json_response(&body)
                } else if request_line.starts_with("POST /admin/kick/") {
                    let parts: Vec<&str> = path.split('/').collect();
                    let peer_id = parts.get(3).copied().unwrap_or("");
                    if !peer_id.is_empty() {
                        server_http.kick_peer(&peer_id.to_string()).await;
                        http_text_response("text/plain", "ok")
                    } else {
                        "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n".to_string()
                    }
                } else if request_line.starts_with("POST /admin/rooms/") && path.contains("/metadata") {
                    let parts: Vec<&str> = path.split('/').collect();
                    let room_id = parts.get(3).copied().unwrap_or("");
                    if !room_id.is_empty() {
                        let body_start = req.find("\r\n\r\n").unwrap_or(0);
                        let body = if body_start > 0 { &req[body_start + 4..] } else { "" };
                        server_http.set_room_metadata(&room_id.to_string(), body.to_string()).await;
                        http_text_response("text/plain", "ok")
                    } else {
                        "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n".to_string()
                    }
                } else if request_line.starts_with("DELETE /admin/rooms/") && path.contains("/metadata") {
                    let parts: Vec<&str> = path.split('/').collect();
                    let room_id = parts.get(3).copied().unwrap_or("");
                    if !room_id.is_empty() {
                        server_http.clear_room_metadata(&room_id.to_string()).await;
                        http_text_response("text/plain", "ok")
                    } else {
                        "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n".to_string()
                    }
                } else {
                    "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_string()
                };
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });

        tokio::try_join!(ws_task, http_task).ok();
    });

    tokio::time::sleep(Duration::from_millis(100)).await;
    (handle, ws_port, http_port)
}

async fn ws_connect(port: u16) -> WebSocketStream<MaybeTlsStream<TcpStream>> {
    let url = format!("ws://127.0.0.1:{}", port);
    let (ws, _) = connect_async(&url).await.unwrap();
    ws
}

fn parse_json(text: &str) -> serde_json::Value {
    serde_json::from_str(text).expect("valid JSON")
}

async fn recv_msg(ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>) -> serde_json::Value {
    let msg = timeout(Duration::from_secs(10), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    parse_json(msg.to_text().unwrap())
}

// ============================================================================
// HTTP Endpoint Tests
// ============================================================================

#[tokio::test]
async fn test_health_endpoint() {
    let (_handle, _ws_port, http_port) = start_test_server().await;

    let mut stream = TcpStream::connect(format!("127.0.0.1:{}", http_port))
        .await
        .unwrap();
    let request = "GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n";
    stream.write_all(request.as_bytes()).await.unwrap();

    let mut buf = vec![0u8; 256];
    let n = stream.read(&mut buf).await.unwrap();
    let response = String::from_utf8_lossy(&buf[..n]);
    assert!(response.contains("200 OK"));
    assert!(response.contains("ok"));
}

#[tokio::test]
async fn test_config_endpoint() {
    let (_handle, _ws_port, http_port) = start_test_server().await;

    let mut stream = TcpStream::connect(format!("127.0.0.1:{}", http_port))
        .await
        .unwrap();
    let request = "GET /config HTTP/1.1\r\nHost: localhost\r\n\r\n";
    stream.write_all(request.as_bytes()).await.unwrap();

    let mut buf = vec![0u8; 256];
    let n = stream.read(&mut buf).await.unwrap();
    let response = String::from_utf8_lossy(&buf[..n]);
    assert!(response.contains("200 OK"));
    assert!(response.contains("stun"));
}

#[tokio::test]
async fn test_metrics_endpoint() {
    let (_handle, _ws_port, http_port) = start_test_server().await;

    let mut stream = TcpStream::connect(format!("127.0.0.1:{}", http_port))
        .await
        .unwrap();
    let request = "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n";
    stream.write_all(request.as_bytes()).await.unwrap();

    let mut buf = vec![0u8; 256];
    let n = stream.read(&mut buf).await.unwrap();
    let response = String::from_utf8_lossy(&buf[..n]);
    assert!(response.contains("200 OK"));
}

// ============================================================================
// Room Join / Leave Tests
// ============================================================================

#[tokio::test]
async fn test_join_receives_joined_event() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer = ws_connect(ws_port).await;

    peer.send(Message::Text(r#"{"type":"join","room":"room1"}"#.into())).await.unwrap();
    let msg = recv_msg(&mut peer).await;
    assert_eq!(msg["type"], "joined");
    assert_eq!(msg["room"], "room1");
    assert!(msg["peers"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn test_peer_joined_broadcast() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"room2"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_a).await; // joined

    peer_b.send(Message::Text(r#"{"type":"join","room":"room2"}"#.into())).await.unwrap();
    let b_joined = recv_msg(&mut peer_b).await;
    assert_eq!(b_joined["type"], "joined");
    assert_eq!(b_joined["peers"].as_array().unwrap().len(), 1);

    let a_peer_joined = recv_msg(&mut peer_a).await;
    assert_eq!(a_peer_joined["type"], "peer-joined");
    assert_eq!(a_peer_joined["peer_id"], b_joined["peer_id"]);
}

#[tokio::test]
async fn test_leave_broadcasts_peer_left() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"room3"}"#.into())).await.unwrap();
    let _a_joined = recv_msg(&mut peer_a).await;

    peer_b.send(Message::Text(r#"{"type":"join","room":"room3"}"#.into())).await.unwrap();
    let b_joined = recv_msg(&mut peer_b).await;
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    peer_b.send(Message::Text(r#"{"type":"leave"}"#.into())).await.unwrap();
    let left = recv_msg(&mut peer_a).await;
    assert_eq!(left["type"], "peer-left");
    assert_eq!(left["peer_id"], b_joined["peer_id"]);
}

// ============================================================================
// Room Isolation Tests
// ============================================================================

#[tokio::test]
async fn test_room_isolation() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"room-a"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_a).await;

    peer_b.send(Message::Text(r#"{"type":"join","room":"room-b"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_b).await;

    // peer_a should NOT receive peer-joined since peer_b is in a different room
    let result = timeout(Duration::from_millis(300), peer_a.next()).await;
    assert!(result.is_err(), "peer_a should not receive any message from room-b");
}

// ============================================================================
// Message Forwarding Tests
// ============================================================================

#[tokio::test]
async fn test_offer_forwarded_to_target() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"fwd-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_b.send(Message::Text(r#"{"type":"join","room":"fwd-room"}"#.into())).await.unwrap();
    let b_joined = recv_msg(&mut peer_b).await;
    let peer_b_id = b_joined["peer_id"].as_str().unwrap().to_string();
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    peer_a.send(Message::Text(
        format!(r#"{{"type":"offer","sdp":"v=0","target":"{}"}}"#, peer_b_id).into()
    )).await.unwrap();

    let offer = recv_msg(&mut peer_b).await;
    assert_eq!(offer["type"], "offer");
    assert_eq!(offer["sdp"], "v=0");
    assert_eq!(offer["peer_id"], peer_a_id);
}

#[tokio::test]
async fn test_answer_forwarded_to_target() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"ans-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;

    peer_b.send(Message::Text(r#"{"type":"join","room":"ans-room"}"#.into())).await.unwrap();
    let b_joined = recv_msg(&mut peer_b).await;
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    tokio::time::sleep(Duration::from_millis(50)).await;

    let peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();
    peer_b.send(Message::Text(
        format!(r#"{{"type":"answer","sdp":"v=0","target":"{}"}}"#, peer_a_id).into()
    )).await.unwrap();

    let answer = recv_msg(&mut peer_a).await;
    assert_eq!(answer["type"], "answer");
    assert_eq!(answer["peer_id"], b_joined["peer_id"]);
}

#[tokio::test]
async fn test_ice_forwarded_to_target() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"ice-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;

    peer_b.send(Message::Text(r#"{"type":"join","room":"ice-room"}"#.into())).await.unwrap();
    let b_joined = recv_msg(&mut peer_b).await;
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    tokio::time::sleep(Duration::from_millis(50)).await;

    let peer_b_id = b_joined["peer_id"].as_str().unwrap().to_string();
    peer_a.send(Message::Text(
        format!(r#"{{"type":"ice","candidate":"c1","target":"{}"}}"#, peer_b_id).into()
    )).await.unwrap();

    let ice = recv_msg(&mut peer_b).await;
    assert_eq!(ice["type"], "ice");
    assert_eq!(ice["candidate"], "c1");
    assert_eq!(ice["peer_id"], a_joined["peer_id"]);
}

#[tokio::test]
async fn test_offer_to_unknown_peer_returns_error() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer = ws_connect(ws_port).await;

    peer.send(Message::Text(r#"{"type":"join","room":"err-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer).await;

    peer.send(Message::Text(r#"{"type":"offer","sdp":"v=0","target":"nonexistent"}"#.into())).await.unwrap();
    let err = recv_msg(&mut peer).await;
    assert_eq!(err["type"], "error");
}

// ============================================================================
// Authentication Tests
// ============================================================================

#[tokio::test]
async fn test_password_room_creation_and_rejection() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"secret","password":"secret123"}"#.into())).await.unwrap();
    let msg = recv_msg(&mut peer_a).await;
    assert_eq!(msg["type"], "joined");

    peer_b.send(Message::Text(r#"{"type":"join","room":"secret"}"#.into())).await.unwrap();
    let err = recv_msg(&mut peer_b).await;
    assert_eq!(err["type"], "error");
    assert!(err["message"].as_str().unwrap().contains("unauthorized"));
}

#[tokio::test]
async fn test_password_room_authorized_join() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"secret2","password":"pass"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_a).await;

    peer_b.send(Message::Text(r#"{"type":"join","room":"secret2","password":"pass"}"#.into())).await.unwrap();
    let msg = recv_msg(&mut peer_b).await;
    assert_eq!(msg["type"], "joined");
}

// ============================================================================
// Message History Tests
// ============================================================================

#[tokio::test]
async fn test_message_history_replayed_to_late_joiner() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"hist-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;

    let peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();
    // Send an offer that gets stored as history
    peer_a.send(Message::Text(
        format!(r#"{{"type":"offer","sdp":"hist-sdp","target":"{}"}}"#, peer_a_id).into()
    )).await.unwrap();
    let _ = recv_msg(&mut peer_a).await; // receive own forwarded offer

    tokio::time::sleep(Duration::from_millis(50)).await;

    // New peer joins and should receive history
    let mut peer_b = ws_connect(ws_port).await;
    peer_b.send(Message::Text(r#"{"type":"join","room":"hist-room"}"#.into())).await.unwrap();
    let b_joined = recv_msg(&mut peer_b).await;
    assert_eq!(b_joined["type"], "joined");

    let history = recv_msg(&mut peer_b).await;
    assert_eq!(history["type"], "history");
    let messages = history["messages"].as_array().unwrap();
    assert!(!messages.is_empty());
    let first = parse_json(messages[0].as_str().unwrap());
    assert_eq!(first["type"], "offer");
    assert_eq!(first["sdp"], "hist-sdp");
}

// ============================================================================
// Rate Limiting Tests
// ============================================================================

#[tokio::test]
async fn test_rate_limiting_triggers_error() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer = ws_connect(ws_port).await;

    peer.send(Message::Text(r#"{"type":"join","room":"rate-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer).await;

    // Send 150 messages in rapid succession to exceed the 100/sec limit
    for i in 0..150 {
        let msg = format!(r#"{{"type":"offer","sdp":"{}","target":"nobody"}}"#, i);
        let _ = peer.send(Message::Text(msg.into())).await;
    }

    // Collect responses; at least one should be a rate limit error
    let mut found_rate_limit = false;
    for _ in 0..150 {
        match timeout(Duration::from_millis(100), peer.next()).await {
            Ok(Some(Ok(msg))) => {
                if let Ok(json) = serde_json::from_str::<serde_json::Value>(msg.to_text().unwrap_or("")) {
                    if json["message"].as_str().unwrap_or("").contains("rate limited") {
                        found_rate_limit = true;
                        break;
                    }
                }
            }
            _ => break,
        }
    }
    assert!(found_rate_limit, "expected at least one rate limit error");
}

// ============================================================================
// Error Handling Tests
// ============================================================================

#[tokio::test]
async fn test_malformed_json_returns_error() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer = ws_connect(ws_port).await;

    peer.send(Message::Text(r#"this is not json"#.into())).await.unwrap();
    let err = recv_msg(&mut peer).await;
    assert_eq!(err["type"], "error");
}

#[tokio::test]
async fn test_unknown_message_type_returns_error() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer = ws_connect(ws_port).await;

    peer.send(Message::Text(r#"{"type":"unknown"}"#.into())).await.unwrap();
    let err = recv_msg(&mut peer).await;
    assert_eq!(err["type"], "error");
}

#[tokio::test]
async fn test_message_size_limit_rejects_oversized_messages() {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_port = ws_listener.local_addr().unwrap().port();

    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let _http_port = http_listener.local_addr().unwrap().port();

    let server = std::sync::Arc::new(meeting::signaling::SignalingServer::new());
    server.set_max_message_size(50);
    let server_ws = server.clone();
    let server_http = server.clone();

    let _handle = tokio::spawn(async move {
        let ws_task = tokio::spawn(async move {
            loop {
                match timeout(Duration::from_millis(500), ws_listener.accept()).await {
                    Ok(Ok((stream, _))) => {
                        let s = server_ws.clone();
                        tokio::spawn(async move {
                            s.handle_connection(stream).await;
                        });
                    }
                    _ => continue,
                }
            }
        });
        let http_task = tokio::spawn(async move {
            while let Ok((mut stream, _)) = http_listener.accept().await {
                let mut buf = [0u8; 2048];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let request_line = req.lines().next().unwrap_or("");
                let _path = request_line.split_whitespace().nth(1).unwrap_or("");
                let response: String = if request_line.starts_with("GET /health") {
                    http_json_response(r#"{"status":"ok"}"#)
                } else if request_line.starts_with("GET /metrics") {
                    let body = serde_json::to_string(&server_http.metrics().snapshot()).unwrap_or_default();
                    http_json_response(&body)
                } else if request_line.starts_with("GET /config") {
                    let body = serde_json::json!({
                        "ice_servers": server_http.get_ice_servers(),
                    });
                    http_json_response(&body.to_string())
                } else {
                    "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_string()
                };
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });
        let _ = tokio::join!(ws_task, http_task);
    });

    // Wait for server to start
    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut peer = ws_connect(ws_port).await;
    // Small message should succeed
    peer.send(Message::Text(r#"{"type":"join","room":"size-room"}"#.into())).await.unwrap();
    let joined = recv_msg(&mut peer).await;
    assert_eq!(joined["type"], "joined");

    // Large message (> 50 bytes) should be rejected
    let large_msg = r#"{"type":"broadcast","message":"this is a very long message that exceeds fifty bytes"}"#;
    assert!(large_msg.len() > 50);
    peer.send(Message::Text(large_msg.into())).await.unwrap();
    let err = recv_msg(&mut peer).await;
    assert_eq!(err["type"], "error");
    assert!(err["message"].as_str().unwrap().contains("message too large"));
}

#[tokio::test]
async fn test_connection_rate_limit_rejects_excess_connections_per_ip() {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_port = ws_listener.local_addr().unwrap().port();

    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let _http_port = http_listener.local_addr().unwrap().port();

    let server = std::sync::Arc::new(meeting::signaling::SignalingServer::new());
    server.set_connection_rate_limiter(meeting::rate_limiter::ConnectionRateLimiter::new(60, 2));
    let server_ws = server.clone();
    let server_http = server.clone();

    let _handle = tokio::spawn(async move {
        let ws_task = tokio::spawn(async move {
            loop {
                match timeout(Duration::from_millis(500), ws_listener.accept()).await {
                    Ok(Ok((stream, peer_addr))) => {
                        let ip = peer_addr.ip().to_string();
                        if !server_ws.connection_rate_limiter().allow(&ip).await {
                            drop(stream);
                            continue;
                        }
                        let s = server_ws.clone();
                        tokio::spawn(async move {
                            s.handle_connection(stream).await;
                        });
                    }
                    _ => continue,
                }
            }
        });
        let http_task = tokio::spawn(async move {
            while let Ok((mut stream, _)) = http_listener.accept().await {
                let mut buf = [0u8; 2048];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let request_line = req.lines().next().unwrap_or("");
                let _path = request_line.split_whitespace().nth(1).unwrap_or("");
                let response: String = if request_line.starts_with("GET /health") {
                    http_json_response(r#"{"status":"ok"}"#)
                } else if request_line.starts_with("GET /metrics") {
                    let body = serde_json::to_string(&server_http.metrics().snapshot()).unwrap_or_default();
                    http_json_response(&body)
                } else if request_line.starts_with("GET /config") {
                    let body = serde_json::json!({
                        "ice_servers": server_http.get_ice_servers(),
                    });
                    http_json_response(&body.to_string())
                } else {
                    "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_string()
                };
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });
        let _ = tokio::join!(ws_task, http_task);
    });

    // Wait for server to start
    tokio::time::sleep(Duration::from_millis(100)).await;

    // First two connections should succeed
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"rate-ip-room"}"#.into())).await.unwrap();
    let joined_a = recv_msg(&mut peer_a).await;
    assert_eq!(joined_a["type"], "joined");

    peer_b.send(Message::Text(r#"{"type":"join","room":"rate-ip-room"}"#.into())).await.unwrap();
    let joined_b = recv_msg(&mut peer_b).await;
    assert_eq!(joined_b["type"], "joined");

    // Third connection from same IP should be rejected (TCP dropped before WebSocket handshake)
    let url = format!("ws://127.0.0.1:{}", ws_port);
    let result = connect_async(&url).await;
    assert!(result.is_err(), "third connection from same IP should be rate-limited");
}

#[tokio::test]
async fn test_room_idle_timeout_shuts_down_idle_room() {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_port = ws_listener.local_addr().unwrap().port();

    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let _http_port = http_listener.local_addr().unwrap().port();

    let server = std::sync::Arc::new(meeting::signaling::SignalingServer::new());
    server.set_room_idle_timeout(1); // 1 second idle timeout
    let server_ws = server.clone();
    let server_http = server.clone();

    let _handle = tokio::spawn(async move {
        let ws_task = tokio::spawn(async move {
            loop {
                match timeout(Duration::from_millis(500), ws_listener.accept()).await {
                    Ok(Ok((stream, _))) => {
                        let s = server_ws.clone();
                        tokio::spawn(async move {
                            s.handle_connection(stream).await;
                        });
                    }
                    _ => continue,
                }
            }
        });
        let http_task = tokio::spawn(async move {
            while let Ok((mut stream, _)) = http_listener.accept().await {
                let mut buf = [0u8; 2048];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let request_line = req.lines().next().unwrap_or("");
                let _path = request_line.split_whitespace().nth(1).unwrap_or("");
                let response: String = if request_line.starts_with("GET /health") {
                    http_json_response(r#"{"status":"ok"}"#)
                } else if request_line.starts_with("GET /metrics") {
                    let body = serde_json::to_string(&server_http.metrics().snapshot()).unwrap_or_default();
                    http_json_response(&body)
                } else if request_line.starts_with("GET /config") {
                    let body = serde_json::json!({
                        "ice_servers": server_http.get_ice_servers(),
                    });
                    http_json_response(&body.to_string())
                } else {
                    "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_string()
                };
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });

        // Idle cleanup task
        let server_idle = server.clone();
        let idle_task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(1));
            loop {
                ticker.tick().await;
                let idle_rooms = server_idle.cleanup_idle_rooms(1).await;
                for room in idle_rooms {
                    server_idle.shutdown_room(&room).await;
                }
            }
        });

        let _ = tokio::join!(ws_task, http_task, idle_task);
    });

    // Wait for server to start
    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut peer = ws_connect(ws_port).await;
    peer.send(Message::Text(r#"{"type":"join","room":"idle-room"}"#.into())).await.unwrap();
    let joined = recv_msg(&mut peer).await;
    assert_eq!(joined["type"], "joined");

    // Wait for idle timeout (1s timeout + 1s check interval + margin)
    tokio::time::sleep(Duration::from_secs(3)).await;

    // Peer should receive room closed error
    let err = recv_msg(&mut peer).await;
    assert_eq!(err["type"], "error");
    assert!(err["message"].as_str().unwrap().contains("room closed"));
}

// ============================================================================
// Disconnect / Cleanup Tests
// ============================================================================

#[tokio::test]
async fn test_disconnect_broadcasts_peer_left() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"dc-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_a).await;

    peer_b.send(Message::Text(r#"{"type":"join","room":"dc-room"}"#.into())).await.unwrap();
    let b_joined = recv_msg(&mut peer_b).await;
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    // Drop peer_b (disconnect without explicit leave)
    drop(peer_b);

    let left = recv_msg(&mut peer_a).await;
    assert_eq!(left["type"], "peer-left");
    assert_eq!(left["peer_id"], b_joined["peer_id"]);
}

// ============================================================================
// Combined Flow Test
// ============================================================================

#[tokio::test]
async fn test_full_signaling_flow() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    // A joins
    peer_a.send(Message::Text(r#"{"type":"join","room":"flow-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    // B joins
    peer_b.send(Message::Text(r#"{"type":"join","room":"flow-room"}"#.into())).await.unwrap();
    let b_joined = recv_msg(&mut peer_b).await;
    let peer_b_id = b_joined["peer_id"].as_str().unwrap().to_string();

    // A gets peer-joined for B
    let pj = recv_msg(&mut peer_a).await;
    assert_eq!(pj["type"], "peer-joined");
    assert_eq!(pj["peer_id"], peer_b_id);

    // A sends offer to B
    peer_a.send(Message::Text(
        format!(r#"{{"type":"offer","sdp":"offer-sdp","target":"{}"}}"#, peer_b_id).into()
    )).await.unwrap();
    let offer = recv_msg(&mut peer_b).await;
    assert_eq!(offer["type"], "offer");
    assert_eq!(offer["sdp"], "offer-sdp");
    assert_eq!(offer["peer_id"], peer_a_id);

    // B sends answer to A
    peer_b.send(Message::Text(
        format!(r#"{{"type":"answer","sdp":"answer-sdp","target":"{}"}}"#, peer_a_id).into()
    )).await.unwrap();
    let answer = recv_msg(&mut peer_a).await;
    assert_eq!(answer["type"], "answer");
    assert_eq!(answer["sdp"], "answer-sdp");
    assert_eq!(answer["peer_id"], peer_b_id);

    // A sends ICE to B
    peer_a.send(Message::Text(
        format!(r#"{{"type":"ice","candidate":"ice-a","target":"{}"}}"#, peer_b_id).into()
    )).await.unwrap();
    let ice = recv_msg(&mut peer_b).await;
    assert_eq!(ice["type"], "ice");
    assert_eq!(ice["candidate"], "ice-a");
    assert_eq!(ice["peer_id"], peer_a_id);

    // B leaves
    peer_b.send(Message::Text(r#"{"type":"leave"}"#.into())).await.unwrap();
    let left = recv_msg(&mut peer_a).await;
    assert_eq!(left["type"], "peer-left");
    assert_eq!(left["peer_id"], peer_b_id);
}

// ============================================================================
// Broadcast Tests
// ============================================================================

#[tokio::test]
async fn test_broadcast_forwarded_to_room_peers() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"bc-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_b.send(Message::Text(r#"{"type":"join","room":"bc-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_b).await;
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    peer_a.send(Message::Text(r#"{"type":"broadcast","message":"hello all"}"#.into())).await.unwrap();

    let bc = recv_msg(&mut peer_b).await;
    assert_eq!(bc["type"], "broadcast");
    assert_eq!(bc["message"], "hello all");
    assert_eq!(bc["peer_id"], peer_a_id);
}

// ============================================================================
// Room Size Limit Tests
// ============================================================================

#[tokio::test]
async fn test_room_size_limit_rejects_excess_peers() {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_port = ws_listener.local_addr().unwrap().port();

    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let _http_port = http_listener.local_addr().unwrap().port();

    let server = std::sync::Arc::new(meeting::signaling::SignalingServer::new());
    server.set_max_room_size(2);
    server.set_max_message_size(65536);

    let handle = tokio::spawn(async move {
        let ws_task = tokio::spawn(async move {
            loop {
                match timeout(Duration::from_millis(500), ws_listener.accept()).await {
                    Ok(Ok((stream, _))) => {
                        let s = server.clone();
                        tokio::spawn(async move {
                            s.handle_connection(stream).await;
                        });
                    }
                    _ => continue,
                }
            }
        });

        let http_task = tokio::spawn(async move {
            loop {
                match timeout(Duration::from_millis(500), http_listener.accept()).await {
                    Ok(Ok((mut stream, _))) => {
                        let mut buf = [0u8; 1024];
                        let n = stream.read(&mut buf).await.unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let path = req.lines().next().unwrap_or("");
                        let response: String = if path.starts_with("GET /health") {
                            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".to_string()
                        } else {
                            "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_string()
                        };
                        let _ = stream.write_all(response.as_bytes()).await;
                    }
                    _ => continue,
                }
            }
        });

        tokio::try_join!(ws_task, http_task).ok();
    });

    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;
    let mut peer_c = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"limit-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_a).await;

    peer_b.send(Message::Text(r#"{"type":"join","room":"limit-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_b).await;
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    peer_c.send(Message::Text(r#"{"type":"join","room":"limit-room"}"#.into())).await.unwrap();
    let err = recv_msg(&mut peer_c).await;
    assert_eq!(err["type"], "error");
    assert!(err["message"].as_str().unwrap().contains("room full"));

    drop(handle);
}

// ============================================================================
// API Versioning Tests
// ============================================================================

#[tokio::test]
async fn test_version_present_in_server_messages() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer = ws_connect(ws_port).await;

    peer.send(Message::Text(r#"{"type":"join","room":"ver-room"}"#.into())).await.unwrap();
    let msg = recv_msg(&mut peer).await;
    assert_eq!(msg["type"], "joined");
    assert_eq!(msg["version"], 1);
}

#[tokio::test]
async fn test_version_mismatch_rejected() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer = ws_connect(ws_port).await;

    peer.send(Message::Text(r#"{"type":"join","room":"ver-room","version":999}"#.into())).await.unwrap();
    let err = recv_msg(&mut peer).await;
    assert_eq!(err["type"], "error");
    assert!(err["message"].as_str().unwrap().contains("version mismatch"));
}

#[tokio::test]
async fn test_missing_version_defaults_to_current() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer = ws_connect(ws_port).await;

    // No version field - should default to 1 and succeed
    peer.send(Message::Text(r#"{"type":"join","room":"ver-room2"}"#.into())).await.unwrap();
    let msg = recv_msg(&mut peer).await;
    assert_eq!(msg["type"], "joined");
}

// ============================================================================
// Data Channel Relay Tests
// ============================================================================

#[tokio::test]
async fn test_data_channel_forwarded_to_target() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"dc-room"}"#.into())).await.unwrap();
    let joined = recv_msg(&mut peer_a).await;
    let peer_a_id = joined["peer_id"].as_str().unwrap().to_string();

    peer_b.send(Message::Text(r#"{"type":"join","room":"dc-room"}"#.into())).await.unwrap();
    let joined_b = recv_msg(&mut peer_b).await;
    let peer_b_id = joined_b["peer_id"].as_str().unwrap().to_string();
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    peer_a.send(Message::Text(
        format!(r#"{{"type":"data-channel","target":"{}","data":"hello"}}"#, peer_b_id).into()
    )).await.unwrap();

    let dc = recv_msg(&mut peer_b).await;
    assert_eq!(dc["type"], "data-channel");
    assert_eq!(dc["data"], "hello");
    assert_eq!(dc["peer_id"], peer_a_id);
}

// ============================================================================
// JWT Authentication Tests
// ============================================================================

#[tokio::test]
async fn test_jwt_token_rejected_without_token() {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_port = ws_listener.local_addr().unwrap().port();
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let _http_port = http_listener.local_addr().unwrap().port();

    let server = std::sync::Arc::new(meeting::signaling::SignalingServer::new());
    server.auth().set_jwt_secret("test-secret".to_string()).await;

    let s = server.clone();
    let handle = tokio::spawn(async move {
        let ws_task = tokio::spawn(async move {
            loop {
                match timeout(Duration::from_millis(500), ws_listener.accept()).await {
                    Ok(Ok((stream, _))) => {
                        let s = s.clone();
                        tokio::spawn(async move {
                            s.handle_connection(stream).await;
                        });
                    }
                    _ => continue,
                }
            }
        });
        let http_task = tokio::spawn(async move {
            loop {
                match timeout(Duration::from_millis(500), http_listener.accept()).await {
                    Ok(Ok((mut stream, _))) => {
                        let mut buf = [0u8; 1024];
                        let n = stream.read(&mut buf).await.unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let path = req.lines().next().unwrap_or("");
                        let response: String = if path.starts_with("GET /health") {
                            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".to_string()
                        } else {
                            "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_string()
                        };
                        let _ = stream.write_all(response.as_bytes()).await;
                    }
                    _ => continue,
                }
            }
        });
        let _ = tokio::join!(ws_task, http_task);
    });

    let mut peer = ws_connect(ws_port).await;
    peer.send(Message::Text(r#"{"type":"join","room":"jwt-room"}"#.into())).await.unwrap();
    let err = recv_msg(&mut peer).await;
    assert_eq!(err["type"], "error");
    assert!(err["message"].as_str().unwrap().contains("unauthorized"));

    drop(handle);
}

// ============================================================================
// Session Reconnection Tests
// ============================================================================

#[tokio::test]
async fn test_reconnect_restores_session() {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_port = ws_listener.local_addr().unwrap().port();

    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let _http_port = http_listener.local_addr().unwrap().port();

    let server = std::sync::Arc::new(meeting::signaling::SignalingServer::new());
    server.set_session_grace_period(5);

    let s = server.clone();
    let handle = tokio::spawn(async move {
        let ws_task = tokio::spawn(async move {
            loop {
                match timeout(Duration::from_millis(500), ws_listener.accept()).await {
                    Ok(Ok((stream, _))) => {
                        let s = s.clone();
                        tokio::spawn(async move {
                            s.handle_connection(stream).await;
                        });
                    }
                    _ => continue,
                }
            }
        });
        let http_task = tokio::spawn(async move {
            loop {
                match timeout(Duration::from_millis(500), http_listener.accept()).await {
                    Ok(Ok((mut stream, _))) => {
                        let mut buf = [0u8; 1024];
                        let n = stream.read(&mut buf).await.unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let path = req.lines().next().unwrap_or("");
                        let response: String = if path.starts_with("GET /health") {
                            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".to_string()
                        } else {
                            "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_string()
                        };
                        let _ = stream.write_all(response.as_bytes()).await;
                    }
                    _ => continue,
                }
            }
        });
        let _ = tokio::join!(ws_task, http_task);
    });

    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    let welcome_a = recv_msg(&mut peer_a).await;
    assert_eq!(welcome_a["type"], "welcome");
    let peer_a_id = welcome_a["peer_id"].as_str().unwrap().to_string();
    let session_token = welcome_a["session_token"].as_str().unwrap().to_string();

    let welcome_b = recv_msg(&mut peer_b).await;
    assert_eq!(welcome_b["type"], "welcome");

    peer_a.send(Message::Text(r#"{"type":"join","room":"recon-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_a).await;

    peer_b.send(Message::Text(r#"{"type":"join","room":"recon-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_b).await;
    let _ = recv_msg(&mut peer_a).await;

    drop(peer_a);

    let result = timeout(Duration::from_millis(300), peer_b.next()).await;
    assert!(result.is_err(), "peer-left should be delayed during grace period");

    let mut peer_a2 = ws_connect(ws_port).await;
    let _ = recv_msg(&mut peer_a2).await;

    peer_a2.send(Message::Text(
        format!(r#"{{"type":"reconnect","peer_id":"{}","session_token":"{}"}}"#, peer_a_id, session_token).into()
    )).await.unwrap();

    let recon = recv_msg(&mut peer_a2).await;
    assert_eq!(recon["type"], "reconnected");
    assert_eq!(recon["room"], "recon-room");
    assert_eq!(recon["peer_id"], peer_a_id);

    let pr = recv_msg(&mut peer_b).await;
    assert_eq!(pr["type"], "peer-reconnected");
    assert_eq!(pr["peer_id"], peer_a_id);

    drop(handle);
}

#[tokio::test]
async fn test_reconnect_with_invalid_token_fails() {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_port = ws_listener.local_addr().unwrap().port();

    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let _http_port = http_listener.local_addr().unwrap().port();

    let server = std::sync::Arc::new(meeting::signaling::SignalingServer::new());
    server.set_session_grace_period(5);

    let s = server.clone();
    let handle = tokio::spawn(async move {
        let ws_task = tokio::spawn(async move {
            loop {
                match timeout(Duration::from_millis(500), ws_listener.accept()).await {
                    Ok(Ok((stream, _))) => {
                        let s = s.clone();
                        tokio::spawn(async move {
                            s.handle_connection(stream).await;
                        });
                    }
                    _ => continue,
                }
            }
        });
        let http_task = tokio::spawn(async move {
            loop {
                match timeout(Duration::from_millis(500), http_listener.accept()).await {
                    Ok(Ok((mut stream, _))) => {
                        let mut buf = [0u8; 1024];
                        let n = stream.read(&mut buf).await.unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let path = req.lines().next().unwrap_or("");
                        let response: String = if path.starts_with("GET /health") {
                            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".to_string()
                        } else {
                            "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_string()
                        };
                        let _ = stream.write_all(response.as_bytes()).await;
                    }
                    _ => continue,
                }
            }
        });
        let _ = tokio::join!(ws_task, http_task);
    });

    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut peer = ws_connect(ws_port).await;
    let welcome = recv_msg(&mut peer).await;
    let peer_id = welcome["peer_id"].as_str().unwrap().to_string();

    peer.send(Message::Text(r#"{"type":"join","room":"bad-token-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer).await;

    drop(peer);

    let mut peer2 = ws_connect(ws_port).await;
    let _ = recv_msg(&mut peer2).await;

    peer2.send(Message::Text(
        format!(r#"{{"type":"reconnect","peer_id":"{}","session_token":"bad-token"}}"#, peer_id).into()
    )).await.unwrap();

    let err = recv_msg(&mut peer2).await;
    assert_eq!(err["type"], "error");
    assert!(err["message"].as_str().unwrap().contains("invalid session token"));

    drop(handle);
}

#[tokio::test]
async fn test_grace_period_expires_triggers_peer_left() {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_port = ws_listener.local_addr().unwrap().port();

    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let _http_port = http_listener.local_addr().unwrap().port();

    let server = std::sync::Arc::new(meeting::signaling::SignalingServer::new());
    server.set_session_grace_period(1);

    let s = server.clone();
    let handle = tokio::spawn(async move {
        let ws_task = tokio::spawn(async move {
            loop {
                match timeout(Duration::from_millis(500), ws_listener.accept()).await {
                    Ok(Ok((stream, _))) => {
                        let s = s.clone();
                        tokio::spawn(async move {
                            s.handle_connection(stream).await;
                        });
                    }
                    _ => continue,
                }
            }
        });
        let http_task = tokio::spawn(async move {
            loop {
                match timeout(Duration::from_millis(500), http_listener.accept()).await {
                    Ok(Ok((mut stream, _))) => {
                        let mut buf = [0u8; 1024];
                        let n = stream.read(&mut buf).await.unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let path = req.lines().next().unwrap_or("");
                        let response: String = if path.starts_with("GET /health") {
                            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".to_string()
                        } else {
                            "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_string()
                        };
                        let _ = stream.write_all(response.as_bytes()).await;
                    }
                    _ => continue,
                }
            }
        });
        let _ = tokio::join!(ws_task, http_task);
    });

    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    let _ = recv_msg(&mut peer_a).await;
    let welcome_b = recv_msg(&mut peer_b).await;
    let _peer_b_id = welcome_b["peer_id"].as_str().unwrap().to_string();

    peer_a.send(Message::Text(r#"{"type":"join","room":"expire-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_a).await;

    peer_b.send(Message::Text(r#"{"type":"join","room":"expire-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_b).await;
    let _ = recv_msg(&mut peer_a).await;

    drop(peer_a);

    tokio::time::sleep(Duration::from_secs(2)).await;

    let left = recv_msg(&mut peer_b).await;
    assert_eq!(left["type"], "peer-left");

    drop(handle);
}

// ============================================================================
// Breakout Room Tests
// ============================================================================

#[tokio::test]
async fn test_breakout_room_isolation() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"main-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_b.send(Message::Text(r#"{"type":"join","room":"main-room"}"#.into())).await.unwrap();
    let _b_joined = recv_msg(&mut peer_b).await;
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    // A creates a breakout room
    peer_a.send(Message::Text(r#"{"type":"breakout","name":"sub1"}"#.into())).await.unwrap();

    // B should see peer-left for A
    let left = recv_msg(&mut peer_b).await;
    assert_eq!(left["type"], "peer-left");
    assert_eq!(left["peer_id"], peer_a_id);

    // A should get joined confirmation for breakout
    let joined = recv_msg(&mut peer_a).await;
    assert_eq!(joined["type"], "joined");
    assert_eq!(joined["room"], "main-room#sub1");

    // A sends broadcast in breakout — B in main room should NOT receive it
    peer_a.send(Message::Text(r#"{"type":"broadcast","message":"hello breakout"}"#.into())).await.unwrap();
    let result = timeout(Duration::from_millis(300), peer_b.next()).await;
    assert!(result.is_err(), "peer_b should not receive breakout broadcast");
}

#[tokio::test]
async fn test_return_to_parent_room() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"parent-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_b.send(Message::Text(r#"{"type":"join","room":"parent-room"}"#.into())).await.unwrap();
    let b_joined = recv_msg(&mut peer_b).await;
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    // A goes to breakout
    peer_a.send(Message::Text(r#"{"type":"breakout","name":"sub"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_b).await; // peer-left
    let _ = recv_msg(&mut peer_a).await; // joined breakout

    // A returns to parent
    peer_a.send(Message::Text(r#"{"type":"return"}"#.into())).await.unwrap();

    // A should get joined confirmation for parent room with B listed
    let joined = recv_msg(&mut peer_a).await;
    assert_eq!(joined["type"], "joined");
    assert_eq!(joined["room"], "parent-room");
    let peers = joined["peers"].as_array().unwrap();
    assert_eq!(peers.len(), 1);
    assert_eq!(peers[0], b_joined["peer_id"]);

    // B should see peer-joined for A
    let pj = recv_msg(&mut peer_b).await;
    assert_eq!(pj["type"], "peer-joined");
    assert_eq!(pj["peer_id"], peer_a_id);
}

#[tokio::test]
async fn test_return_without_breakout_returns_error() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer = ws_connect(ws_port).await;

    peer.send(Message::Text(r#"{"type":"join","room":"plain-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer).await; // joined

    peer.send(Message::Text(r#"{"type":"return"}"#.into())).await.unwrap();
    let err = recv_msg(&mut peer).await;
    assert_eq!(err["type"], "error");
    assert!(err["message"].as_str().unwrap().contains("not in a breakout room"));
}

// ============================================================================
// E2EE Key Exchange Tests
// ============================================================================

#[tokio::test]
async fn test_e2ee_key_broadcast_to_room_peers() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"e2ee-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_b.send(Message::Text(r#"{"type":"join","room":"e2ee-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_b).await;
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    peer_a.send(Message::Text(r#"{"type":"e2ee-key","key":"public-key-123"}"#.into())).await.unwrap();

    let key_msg = recv_msg(&mut peer_b).await;
    assert_eq!(key_msg["type"], "e2ee-key");
    assert_eq!(key_msg["key"], "public-key-123");
    assert_eq!(key_msg["peer_id"], peer_a_id);
}

#[tokio::test]
async fn test_e2ee_key_stored_in_history_for_late_joiner() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"e2ee-hist-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_a).await;

    peer_a.send(Message::Text(r#"{"type":"e2ee-key","key":"hist-key"}"#.into())).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut peer_b = ws_connect(ws_port).await;
    peer_b.send(Message::Text(r#"{"type":"join","room":"e2ee-hist-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_b).await; // joined

    let history = recv_msg(&mut peer_b).await;
    assert_eq!(history["type"], "history");
    let messages = history["messages"].as_array().unwrap();
    assert!(!messages.is_empty());
    let first = parse_json(messages[0].as_str().unwrap());
    assert_eq!(first["type"], "e2ee-key");
    assert_eq!(first["key"], "hist-key");
}

// ============================================================================
// Selective Subscription Tests
// ============================================================================

#[tokio::test]
async fn test_unsubscribe_blocks_broadcast_from_sender() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"sub-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_b.send(Message::Text(r#"{"type":"join","room":"sub-room"}"#.into())).await.unwrap();
    let b_joined = recv_msg(&mut peer_b).await;
    let _peer_b_id = b_joined["peer_id"].as_str().unwrap().to_string();
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    // B unsubscribes from A
    peer_b.send(Message::Text(
        format!(r#"{{"type":"unsubscribe","peer_id":"{}"}}"#, peer_a_id).into()
    )).await.unwrap();

    // A broadcasts — B should NOT receive it
    peer_a.send(Message::Text(r#"{"type":"broadcast","message":"hello"}"#.into())).await.unwrap();
    let result = timeout(Duration::from_millis(300), peer_b.next()).await;
    assert!(result.is_err(), "peer_b should not receive broadcast after unsubscribing");

    // B re-subscribes to A
    peer_b.send(Message::Text(
        format!(r#"{{"type":"subscribe","peer_id":"{}"}}"#, peer_a_id).into()
    )).await.unwrap();

    // A broadcasts again — B SHOULD receive it
    peer_a.send(Message::Text(r#"{"type":"broadcast","message":"hello again"}"#.into())).await.unwrap();
    let bc = recv_msg(&mut peer_b).await;
    assert_eq!(bc["type"], "broadcast");
    assert_eq!(bc["message"], "hello again");
}

#[tokio::test]
async fn test_targeted_messages_ignore_subscriptions() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"target-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_b.send(Message::Text(r#"{"type":"join","room":"target-room"}"#.into())).await.unwrap();
    let b_joined = recv_msg(&mut peer_b).await;
    let peer_b_id = b_joined["peer_id"].as_str().unwrap().to_string();
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    // B unsubscribes from A
    peer_b.send(Message::Text(
        format!(r#"{{"type":"unsubscribe","peer_id":"{}"}}"#, peer_a_id).into()
    )).await.unwrap();

    // A sends a targeted offer to B — should still arrive regardless of subscription
    peer_a.send(Message::Text(
        format!(r#"{{"type":"offer","sdp":"v=0","target":"{}"}}"#, peer_b_id).into()
    )).await.unwrap();

    let offer = recv_msg(&mut peer_b).await;
    assert_eq!(offer["type"], "offer");
    assert_eq!(offer["sdp"], "v=0");
}

// ============================================================================
// VAD (Voice Activity Detection) Signaling Tests
// ============================================================================

#[tokio::test]
async fn test_speaking_event_broadcast_to_room_peers() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"vad-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_b.send(Message::Text(r#"{"type":"join","room":"vad-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_b).await;
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    peer_a.send(Message::Text(r#"{"type":"speaking","active":true}"#.into())).await.unwrap();

    let speaking = recv_msg(&mut peer_b).await;
    assert_eq!(speaking["type"], "speaking");
    assert_eq!(speaking["active"], true);
    assert_eq!(speaking["peer_id"], peer_a_id);
}

#[tokio::test]
async fn test_speaking_event_respects_subscriptions() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"vad-sub-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_b.send(Message::Text(r#"{"type":"join","room":"vad-sub-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_b).await;
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    // B unsubscribes from A
    peer_b.send(Message::Text(
        format!(r#"{{"type":"unsubscribe","peer_id":"{}"}}"#, peer_a_id).into()
    )).await.unwrap();

    // A reports speaking — B should NOT receive it
    peer_a.send(Message::Text(r#"{"type":"speaking","active":true}"#.into())).await.unwrap();
    let result = timeout(Duration::from_millis(300), peer_b.next()).await;
    assert!(result.is_err(), "peer_b should not receive speaking event after unsubscribing");
}

// ============================================================================
// Screen Share Signaling Tests
// ============================================================================

#[tokio::test]
async fn test_screen_share_event_broadcast_to_room_peers() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"ss-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_b.send(Message::Text(r#"{"type":"join","room":"ss-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_b).await;
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    peer_a.send(Message::Text(r#"{"type":"screen-share","active":true}"#.into())).await.unwrap();

    let ss = recv_msg(&mut peer_b).await;
    assert_eq!(ss["type"], "screen-share");
    assert_eq!(ss["active"], true);
    assert_eq!(ss["peer_id"], peer_a_id);
}

#[tokio::test]
async fn test_screen_share_stop_event_broadcast() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"ss-stop-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_b.send(Message::Text(r#"{"type":"join","room":"ss-stop-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_b).await;
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    peer_a.send(Message::Text(r#"{"type":"screen-share","active":true}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_b).await; // active:true

    peer_a.send(Message::Text(r#"{"type":"screen-share","active":false}"#.into())).await.unwrap();

    let ss = recv_msg(&mut peer_b).await;
    assert_eq!(ss["type"], "screen-share");
    assert_eq!(ss["active"], false);
    assert_eq!(ss["peer_id"], peer_a_id);
}

// ============================================================================
// Simulcast / Layer Negotiation Tests
// ============================================================================

#[tokio::test]
async fn test_layers_forwarded_to_target_peer() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"simulcast-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_b.send(Message::Text(r#"{"type":"join","room":"simulcast-room"}"#.into())).await.unwrap();
    let b_joined = recv_msg(&mut peer_b).await;
    let peer_b_id = b_joined["peer_id"].as_str().unwrap().to_string();
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    // B tells A which simulcast layers to send
    peer_b.send(Message::Text(
        format!(r#"{{"type":"layers","target":"{}","layers":["low","mid"]}}"#, peer_a_id).into()
    )).await.unwrap();

    let layers = recv_msg(&mut peer_a).await;
    assert_eq!(layers["type"], "layers");
    assert_eq!(layers["peer_id"], peer_b_id);
    let received_layers = layers["layers"].as_array().unwrap();
    assert_eq!(received_layers.len(), 2);
    assert_eq!(received_layers[0], "low");
    assert_eq!(received_layers[1], "mid");
}

#[tokio::test]
async fn test_layers_to_unknown_peer_returns_error() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"layers-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_a).await; // joined

    peer_a.send(Message::Text(
        r#"{"type":"layers","target":"nonexistent-peer","layers":["low"]}"#.into()
    )).await.unwrap();

    let err = recv_msg(&mut peer_a).await;
    assert_eq!(err["type"], "error");
}

// ============================================================================
// Bandwidth Signaling Tests
// ============================================================================

#[tokio::test]
async fn test_bandwidth_forwarded_to_target_peer() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"bw-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_b.send(Message::Text(r#"{"type":"join","room":"bw-room"}"#.into())).await.unwrap();
    let b_joined = recv_msg(&mut peer_b).await;
    let peer_b_id = b_joined["peer_id"].as_str().unwrap().to_string();
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    // B reports available bandwidth to A
    peer_b.send(Message::Text(
        format!(r#"{{"type":"bandwidth","target":"{}","bitrate":1500000}}"#, peer_a_id).into()
    )).await.unwrap();

    let bw = recv_msg(&mut peer_a).await;
    assert_eq!(bw["type"], "bandwidth");
    assert_eq!(bw["peer_id"], peer_b_id);
    assert_eq!(bw["bitrate"], 1500000);
}

#[tokio::test]
async fn test_bandwidth_to_unknown_peer_returns_error() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"bw-err-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_a).await; // joined

    peer_a.send(Message::Text(
        r#"{"type":"bandwidth","target":"ghost-peer","bitrate":500000}"#.into()
    )).await.unwrap();

    let err = recv_msg(&mut peer_a).await;
    assert_eq!(err["type"], "error");
}

// ============================================================================
// Presence Signaling Tests
// ============================================================================

#[tokio::test]
async fn test_presence_broadcast_to_room_peers() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"presence-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_b.send(Message::Text(r#"{"type":"join","room":"presence-room"}"#.into())).await.unwrap();
    let b_joined = recv_msg(&mut peer_b).await;
    let _peer_b_id = b_joined["peer_id"].as_str().unwrap().to_string();
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    // A sends presence update
    peer_a.send(Message::Text(
        r#"{"type":"presence","display_name":"Alice","role":"moderator"}"#.into()
    )).await.unwrap();

    let presence = recv_msg(&mut peer_b).await;
    assert_eq!(presence["type"], "presence");
    assert_eq!(presence["peer_id"], peer_a_id);
    assert_eq!(presence["display_name"], "Alice");
    assert_eq!(presence["role"], "moderator");
}

#[tokio::test]
async fn test_presence_respects_subscriptions() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"presence-sub-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_b.send(Message::Text(r#"{"type":"join","room":"presence-sub-room"}"#.into())).await.unwrap();
    let b_joined = recv_msg(&mut peer_b).await;
    let _peer_b_id = b_joined["peer_id"].as_str().unwrap().to_string();
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    // B unsubscribes from A
    peer_b.send(Message::Text(
        format!(r#"{{"type":"unsubscribe","peer_id":"{}"}}"#, peer_a_id).into()
    )).await.unwrap();

    // A sends presence update
    peer_a.send(Message::Text(
        r#"{"type":"presence","display_name":"Alice"}"#.into()
    )).await.unwrap();

    // B should not receive it because unsubscribed
    let result = tokio::time::timeout(tokio::time::Duration::from_secs(1), recv_msg(&mut peer_b)).await;
    assert!(result.is_err());
}

// ============================================================================
// Room Lock / Unlock Tests
// ============================================================================

#[tokio::test]
async fn test_lock_prevents_new_joins() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"lock-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let _peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_b.send(Message::Text(r#"{"type":"join","room":"lock-room"}"#.into())).await.unwrap();
    let b_joined = recv_msg(&mut peer_b).await;
    let _peer_b_id = b_joined["peer_id"].as_str().unwrap().to_string();
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    // A locks the room
    peer_a.send(Message::Text(r#"{"type":"lock"}"#.into())).await.unwrap();

    // B should receive locked notification
    let locked = recv_msg(&mut peer_b).await;
    assert_eq!(locked["type"], "locked");
    assert_eq!(locked["room"], "lock-room");

    // C tries to join the locked room
    let mut peer_c = ws_connect(ws_port).await;
    peer_c.send(Message::Text(r#"{"type":"join","room":"lock-room"}"#.into())).await.unwrap();

    let err = recv_msg(&mut peer_c).await;
    assert_eq!(err["type"], "error");
    assert!(err["message"].as_str().unwrap().contains("locked"));
}

#[tokio::test]
async fn test_unlock_allows_new_joins() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"unlock-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let _peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_b.send(Message::Text(r#"{"type":"join","room":"unlock-room"}"#.into())).await.unwrap();
    let b_joined = recv_msg(&mut peer_b).await;
    let _peer_b_id = b_joined["peer_id"].as_str().unwrap().to_string();
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    // A locks the room
    peer_a.send(Message::Text(r#"{"type":"lock"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_b).await; // locked

    // A unlocks the room
    peer_a.send(Message::Text(r#"{"type":"unlock"}"#.into())).await.unwrap();

    // B should receive unlocked notification
    let unlocked = recv_msg(&mut peer_b).await;
    assert_eq!(unlocked["type"], "unlocked");
    assert_eq!(unlocked["room"], "unlock-room");

    // C can now join
    let mut peer_c = ws_connect(ws_port).await;
    peer_c.send(Message::Text(r#"{"type":"join","room":"unlock-room"}"#.into())).await.unwrap();

    let c_joined = recv_msg(&mut peer_c).await;
    assert_eq!(c_joined["type"], "joined");
    assert_eq!(c_joined["room"], "unlock-room");
}

#[tokio::test]
async fn test_lock_cleared_when_room_empties() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"empty-lock-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_a).await; // joined

    // Lock the room
    peer_a.send(Message::Text(r#"{"type":"lock"}"#.into())).await.unwrap();

    // Leave
    peer_a.send(Message::Text(r#"{"type":"leave"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_a).await; // peer-left (self)

    // Room is now empty and lock should be cleared
    // B should be able to join
    let mut peer_b = ws_connect(ws_port).await;
    peer_b.send(Message::Text(r#"{"type":"join","room":"empty-lock-room"}"#.into())).await.unwrap();

    let b_joined = recv_msg(&mut peer_b).await;
    assert_eq!(b_joined["type"], "joined");
}

// ============================================================================
// Moderator Kick Tests
// ============================================================================

#[tokio::test]
async fn test_kick_removes_peer_from_room() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"kick-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let _peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_b.send(Message::Text(r#"{"type":"join","room":"kick-room"}"#.into())).await.unwrap();
    let b_joined = recv_msg(&mut peer_b).await;
    let peer_b_id = b_joined["peer_id"].as_str().unwrap().to_string();
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    // A kicks B
    peer_a.send(Message::Text(
        format!(r#"{{"type":"kick","peer_id":"{}"}}"#, peer_b_id).into()
    )).await.unwrap();

    // B should receive kick notification
    let kicked = recv_msg(&mut peer_b).await;
    assert_eq!(kicked["type"], "kick");

    // A should receive kicked event
    let kicked_event = recv_msg(&mut peer_a).await;
    assert_eq!(kicked_event["type"], "kicked");
    assert_eq!(kicked_event["peer_id"], peer_b_id);
}

#[tokio::test]
async fn test_kick_unknown_peer_returns_error() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"kick-err-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_a).await; // joined

    peer_a.send(Message::Text(
        r#"{"type":"kick","peer_id":"ghost-peer"}"#.into()
    )).await.unwrap();

    let err = recv_msg(&mut peer_a).await;
    assert_eq!(err["type"], "error");
    assert!(err["message"].as_str().unwrap().contains("not found"));
}

#[tokio::test]
async fn test_kicked_peer_can_rejoin() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"rejoin-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let _peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_b.send(Message::Text(r#"{"type":"join","room":"rejoin-room"}"#.into())).await.unwrap();
    let b_joined = recv_msg(&mut peer_b).await;
    let peer_b_id = b_joined["peer_id"].as_str().unwrap().to_string();
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    // A kicks B
    peer_a.send(Message::Text(
        format!(r#"{{"type":"kick","peer_id":"{}"}}"#, peer_b_id).into()
    )).await.unwrap();

    let _ = recv_msg(&mut peer_b).await; // kick
    let _ = recv_msg(&mut peer_a).await; // kicked event

    // B needs a new WebSocket connection after being kicked
    let mut peer_b = ws_connect(ws_port).await;
    peer_b.send(Message::Text(r#"{"type":"join","room":"rejoin-room"}"#.into())).await.unwrap();
    let rejoined = recv_msg(&mut peer_b).await;
    assert_eq!(rejoined["type"], "joined");
}

// ============================================================================
// Waiting Room / Lobby Tests
// ============================================================================

#[tokio::test]
async fn test_lobby_mode_queues_new_joins() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"lobby-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let _peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    // A enables lobby mode
    peer_a.send(Message::Text(r#"{"type":"lobby","enabled":true}"#.into())).await.unwrap();

    // B tries to join
    peer_b.send(Message::Text(r#"{"type":"join","room":"lobby-room"}"#.into())).await.unwrap();

    // A should receive waiting notification
    let waiting = recv_msg(&mut peer_a).await;
    assert_eq!(waiting["type"], "waiting");
    let peer_b_id = waiting["peer_id"].as_str().unwrap().to_string();

    // B should also receive waiting acknowledgment
    let b_waiting = recv_msg(&mut peer_b).await;
    assert_eq!(b_waiting["type"], "waiting");
    assert_eq!(b_waiting["peer_id"], peer_b_id);
}

#[tokio::test]
async fn test_admit_moves_waiting_peer_to_room() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"admit-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let _peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_a.send(Message::Text(r#"{"type":"lobby","enabled":true}"#.into())).await.unwrap();

    peer_b.send(Message::Text(r#"{"type":"join","room":"admit-room"}"#.into())).await.unwrap();
    let waiting = recv_msg(&mut peer_a).await;
    let peer_b_id = waiting["peer_id"].as_str().unwrap().to_string();
    let _ = recv_msg(&mut peer_b).await; // waiting ack

    // A admits B
    peer_a.send(Message::Text(
        format!(r#"{{"type":"admit","peer_id":"{}"}}"#, peer_b_id).into()
    )).await.unwrap();

    // B should receive joined
    let b_joined = recv_msg(&mut peer_b).await;
    assert_eq!(b_joined["type"], "joined");
    assert_eq!(b_joined["room"], "admit-room");

    // A should receive peer-joined
    let peer_joined = recv_msg(&mut peer_a).await;
    assert_eq!(peer_joined["type"], "peer-joined");
    assert_eq!(peer_joined["peer_id"], peer_b_id);
}

#[tokio::test]
async fn test_deny_removes_waiting_peer() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"deny-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let _peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_a.send(Message::Text(r#"{"type":"lobby","enabled":true}"#.into())).await.unwrap();

    peer_b.send(Message::Text(r#"{"type":"join","room":"deny-room"}"#.into())).await.unwrap();
    let waiting = recv_msg(&mut peer_a).await;
    let peer_b_id = waiting["peer_id"].as_str().unwrap().to_string();
    let _ = recv_msg(&mut peer_b).await; // waiting ack

    // A denies B
    peer_a.send(Message::Text(
        format!(r#"{{"type":"deny","peer_id":"{}"}}"#, peer_b_id).into()
    )).await.unwrap();

    // B should receive denied
    let denied = recv_msg(&mut peer_b).await;
    assert_eq!(denied["type"], "denied");
    assert!(denied["reason"].as_str().unwrap().contains("denied"));
}

#[tokio::test]
async fn test_waiting_peer_leave_removes_from_queue() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"leave-wait-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let _peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_a.send(Message::Text(r#"{"type":"lobby","enabled":true}"#.into())).await.unwrap();

    peer_b.send(Message::Text(r#"{"type":"join","room":"leave-wait-room"}"#.into())).await.unwrap();
    let waiting = recv_msg(&mut peer_a).await;
    let peer_b_id = waiting["peer_id"].as_str().unwrap().to_string();
    let _ = recv_msg(&mut peer_b).await; // waiting ack

    // B leaves while waiting
    peer_b.send(Message::Text(r#"{"type":"leave"}"#.into())).await.unwrap();

    // A should receive peer-left for B
    let peer_left = recv_msg(&mut peer_a).await;
    assert_eq!(peer_left["type"], "peer-left");
    assert_eq!(peer_left["peer_id"], peer_b_id);

    // A should not be able to admit B anymore
    peer_a.send(Message::Text(
        format!(r#"{{"type":"admit","peer_id":"{}"}}"#, peer_b_id).into()
    )).await.unwrap();

    let err = recv_msg(&mut peer_a).await;
    assert_eq!(err["type"], "error");
    assert!(err["message"].as_str().unwrap().contains("not waiting"));
}

// ============================================================================
// Raise Hand / Reaction Tests
// ============================================================================

#[tokio::test]
async fn test_raise_hand_broadcast_to_room_peers() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"hand-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let _peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_b.send(Message::Text(r#"{"type":"join","room":"hand-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_b).await; // joined
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    // A raises hand
    peer_a.send(Message::Text(r#"{"type":"raise-hand","active":true}"#.into())).await.unwrap();

    // B should receive raise-hand event
    let hand = recv_msg(&mut peer_b).await;
    assert_eq!(hand["type"], "raise-hand");
    assert_eq!(hand["peer_id"], _peer_a_id);
    assert_eq!(hand["active"], true);

    // A lowers hand
    peer_a.send(Message::Text(r#"{"type":"raise-hand","active":false}"#.into())).await.unwrap();

    let hand_down = recv_msg(&mut peer_b).await;
    assert_eq!(hand_down["type"], "raise-hand");
    assert_eq!(hand_down["active"], false);
}

#[tokio::test]
async fn test_reaction_broadcast_to_room_peers() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"react-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let _peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_b.send(Message::Text(r#"{"type":"join","room":"react-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_b).await; // joined
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    // A sends a reaction
    peer_a.send(Message::Text(r#"{"type":"reaction","emoji":"👍"}"#.into())).await.unwrap();

    // B should receive reaction event
    let react = recv_msg(&mut peer_b).await;
    assert_eq!(react["type"], "reaction");
    assert_eq!(react["peer_id"], _peer_a_id);
    assert_eq!(react["emoji"], "👍");
}

#[tokio::test]
async fn test_raise_hand_respects_subscriptions() {
    let (_handle, ws_port, _http_port) = start_test_server().await;
    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"hand-sub-room"}"#.into())).await.unwrap();
    let a_joined = recv_msg(&mut peer_a).await;
    let peer_a_id = a_joined["peer_id"].as_str().unwrap().to_string();

    peer_b.send(Message::Text(r#"{"type":"join","room":"hand-sub-room"}"#.into())).await.unwrap();
    let b_joined = recv_msg(&mut peer_b).await;
    let _peer_b_id = b_joined["peer_id"].as_str().unwrap().to_string();
    let _ = recv_msg(&mut peer_a).await; // peer-joined

    // B unsubscribes from A
    peer_b.send(Message::Text(
        format!(r#"{{"type":"unsubscribe","peer_id":"{}"}}"#, peer_a_id).into()
    )).await.unwrap();

    // A raises hand
    peer_a.send(Message::Text(r#"{"type":"raise-hand","active":true}"#.into())).await.unwrap();

    // Wait a short moment to ensure any message would have arrived
    tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

    // B should NOT receive raise-hand since unsubscribed
    let result = timeout(Duration::from_millis(100), peer_b.next()).await;
    assert!(result.is_err(), "peer_b should not receive raise-hand after unsubscribing");
}

// ============================================================================
// Plugin / Middleware Tests
// ============================================================================

use meeting::plugin::{Plugin, PluginRegistry};
use meeting::room::{PeerId, RoomId};
use std::sync::Arc;
use tokio::sync::Mutex;

#[derive(Default)]
struct TestPlugin {
    connect_events: Mutex<Vec<PeerId>>,
    disconnect_events: Mutex<Vec<PeerId>>,
    join_events: Mutex<Vec<(RoomId, PeerId)>>,
    leave_events: Mutex<Vec<(RoomId, PeerId)>>,
    message_events: Mutex<Vec<(PeerId, String)>>,
}

#[async_trait::async_trait]
impl Plugin for TestPlugin {
    fn name(&self) -> &'static str {
        "test"
    }

    async fn on_connect(&self, peer_id: &PeerId) {
        self.connect_events.lock().await.push(peer_id.clone());
    }

    async fn on_disconnect(&self, peer_id: &PeerId) {
        self.disconnect_events.lock().await.push(peer_id.clone());
    }

    async fn on_peer_join(&self, room: &RoomId, peer_id: &PeerId) {
        self.join_events.lock().await.push((room.clone(), peer_id.clone()));
    }

    async fn on_peer_leave(&self, room: &RoomId, peer_id: &PeerId) {
        self.leave_events.lock().await.push((room.clone(), peer_id.clone()));
    }

    async fn on_client_message(&self, peer_id: &PeerId, msg: &meeting::message::ClientMessage) -> meeting::error::Result<()> {
        let kind = match msg {
            meeting::message::ClientMessage::Broadcast { .. } => "broadcast",
            meeting::message::ClientMessage::Join { .. } => "join",
            meeting::message::ClientMessage::Leave => "leave",
            _ => "other",
        };
        self.message_events.lock().await.push((peer_id.clone(), kind.to_string()));
        Ok(())
    }
}

struct RejectPlugin;

#[async_trait::async_trait]
impl Plugin for RejectPlugin {
    fn name(&self) -> &'static str {
        "reject"
    }

    async fn on_client_message(&self, _peer_id: &PeerId, msg: &meeting::message::ClientMessage) -> meeting::error::Result<()> {
        if matches!(msg, meeting::message::ClientMessage::Broadcast { .. }) {
            return Err(meeting::error::SignalingError::SendError);
        }
        Ok(())
    }
}

#[tokio::test]
async fn test_plugin_hooks_fire_on_connect_join_leave_disconnect() {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_port = ws_listener.local_addr().unwrap().port();
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();

    let mut registry = PluginRegistry::new();
    let plugin = Arc::new(TestPlugin::default());
    registry.add(plugin.clone());

    let server = std::sync::Arc::new(meeting::signaling::SignalingServer::new());
    server.set_plugin_registry(Arc::new(registry));

    let s = server.clone();
    let _handle = tokio::spawn(async move {
        let ws_task = tokio::spawn(async move {
            loop {
                match timeout(Duration::from_millis(500), ws_listener.accept()).await {
                    Ok(Ok((stream, _))) => {
                        let s = s.clone();
                        tokio::spawn(async move {
                            s.handle_connection(stream).await;
                        });
                    }
                    _ => continue,
                }
            }
        });
        let http_task = tokio::spawn(async move {
            loop {
                match timeout(Duration::from_millis(500), http_listener.accept()).await {
                    Ok(Ok((mut stream, _))) => {
                        let mut buf = [0u8; 1024];
                        let n = stream.read(&mut buf).await.unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let path = req.lines().next().unwrap_or("");
                        let response: String = if path.starts_with("GET /health") {
                            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".to_string()
                        } else {
                            "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_string()
                        };
                        let _ = stream.write_all(response.as_bytes()).await;
                    }
                    _ => continue,
                }
            }
        });
        let _ = tokio::try_join!(ws_task, http_task);
    });

    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut peer = ws_connect(ws_port).await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Connect hook fired
    let connects = plugin.connect_events.lock().await;
    assert_eq!(connects.len(), 1);
    let peer_id = connects[0].clone();
    drop(connects);

    // Join should trigger on_peer_join
    peer.send(Message::Text(r#"{"type":"join","room":"plugin-room"}"#.into())).await.unwrap();
    let joined = recv_msg(&mut peer).await;
    assert_eq!(joined["type"], "joined");

    let joins = plugin.join_events.lock().await;
    assert_eq!(joins.len(), 1);
    assert_eq!(joins[0].0, "plugin-room");
    assert_eq!(joins[0].1, peer_id);
    drop(joins);

    // Leave should trigger on_peer_leave
    peer.send(Message::Text(r#"{"type":"leave"}"#.into())).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    let leaves = plugin.leave_events.lock().await;
    assert_eq!(leaves.len(), 1);
    assert_eq!(leaves[0].0, "plugin-room");
    assert_eq!(leaves[0].1, peer_id);
    drop(leaves);

    // Disconnect hook fired when connection closes
    drop(peer);
    tokio::time::sleep(Duration::from_millis(100)).await;

    let disconnects = plugin.disconnect_events.lock().await;
    assert_eq!(disconnects.len(), 1);
    assert_eq!(disconnects[0], peer_id);
}

#[tokio::test]
async fn test_plugin_can_short_circuit_client_message() {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_port = ws_listener.local_addr().unwrap().port();
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();

    let mut registry = PluginRegistry::new();
    registry.add(Arc::new(RejectPlugin));

    let server = std::sync::Arc::new(meeting::signaling::SignalingServer::new());
    server.set_plugin_registry(Arc::new(registry));

    let s = server.clone();
    let _handle = tokio::spawn(async move {
        let ws_task = tokio::spawn(async move {
            loop {
                match timeout(Duration::from_millis(500), ws_listener.accept()).await {
                    Ok(Ok((stream, _))) => {
                        let s = s.clone();
                        tokio::spawn(async move {
                            s.handle_connection(stream).await;
                        });
                    }
                    _ => continue,
                }
            }
        });
        let http_task = tokio::spawn(async move {
            loop {
                match timeout(Duration::from_millis(500), http_listener.accept()).await {
                    Ok(Ok((mut stream, _))) => {
                        let mut buf = [0u8; 1024];
                        let n = stream.read(&mut buf).await.unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let path = req.lines().next().unwrap_or("");
                        let response: String = if path.starts_with("GET /health") {
                            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".to_string()
                        } else {
                            "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_string()
                        };
                        let _ = stream.write_all(response.as_bytes()).await;
                    }
                    _ => continue,
                }
            }
        });
        let _ = tokio::try_join!(ws_task, http_task);
    });

    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"reject-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_a).await;
    peer_b.send(Message::Text(r#"{"type":"join","room":"reject-room"}"#.into())).await.unwrap();
    let _ = recv_msg(&mut peer_b).await;
    let _ = recv_msg(&mut peer_a).await; // peer-joined from peer_b

    // Broadcast should be rejected by plugin
    peer_a.send(Message::Text(r#"{"type":"broadcast","message":"hello"}"#.into())).await.unwrap();
    let err = recv_msg(&mut peer_a).await;
    assert_eq!(err["type"], "error");

    // peer_b should NOT receive the broadcast
    let result = timeout(Duration::from_millis(100), peer_b.next()).await;
    assert!(result.is_err(), "broadcast should have been rejected by plugin");
}

// ============================================================================
// Room Metadata Tests
// ============================================================================

#[tokio::test]
async fn test_room_metadata_crud_and_cleanup() {
    let (_handle, ws_port, http_port) = start_test_server().await;

    // Create a room by joining via WebSocket
    let mut peer = ws_connect(ws_port).await;
    peer.send(Message::Text(r#"{"type":"join","room":"meta-room"}"#.into())).await.unwrap();
    let joined = recv_msg(&mut peer).await;
    assert_eq!(joined["type"], "joined");

    // GET room details — metadata should be null initially
    let client = reqwest::Client::new();
    let resp = client.get(format!("http://127.0.0.1:{}/admin/rooms/meta-room", http_port))
        .send().await.unwrap();
    assert!(resp.status().is_success());
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["room"], "meta-room");
    assert!(body["metadata"].is_null());

    // POST metadata
    let resp = client.post(format!("http://127.0.0.1:{}/admin/rooms/meta-room/metadata", http_port))
        .body(r#"{"title":"Team Standup","description":"Daily meeting"}"#)
        .send().await.unwrap();
    assert!(resp.status().is_success());

    // GET again — metadata should be present
    let resp = client.get(format!("http://127.0.0.1:{}/admin/rooms/meta-room", http_port))
        .send().await.unwrap();
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["metadata"], r#"{"title":"Team Standup","description":"Daily meeting"}"#);

    // DELETE metadata
    let resp = client.delete(format!("http://127.0.0.1:{}/admin/rooms/meta-room/metadata", http_port))
        .send().await.unwrap();
    assert!(resp.status().is_success());

    // GET again — metadata should be gone
    let resp = client.get(format!("http://127.0.0.1:{}/admin/rooms/meta-room", http_port))
        .send().await.unwrap();
    let body: serde_json::Value = resp.json().await.unwrap();
    assert!(body["metadata"].is_null());

    // Leave room and destroy it
    peer.send(Message::Text(r#"{"type":"leave"}"#.into())).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Re-create room, metadata should not persist (rooms destroyed when empty)
    let mut peer2 = ws_connect(ws_port).await;
    peer2.send(Message::Text(r#"{"type":"join","room":"meta-room"}"#.into())).await.unwrap();
    let joined2 = recv_msg(&mut peer2).await;
    assert_eq!(joined2["type"], "joined");

    let resp = client.get(format!("http://127.0.0.1:{}/admin/rooms/meta-room", http_port))
        .send().await.unwrap();
    let body: serde_json::Value = resp.json().await.unwrap();
    assert!(body["metadata"].is_null());
}

// ============================================================================
// Moderator Permission Tests
// ============================================================================

#[tokio::test]
async fn test_first_peer_is_moderator_and_restricted_actions_are_enforced() {
    let (_handle, ws_port, _http_port) = start_test_server().await;

    let mut peer_a = ws_connect(ws_port).await;
    peer_a.send(Message::Text(r#"{"type":"join","room":"mod-room"}"#.into())).await.unwrap();
    let joined_a = recv_msg(&mut peer_a).await;
    assert_eq!(joined_a["type"], "joined");
    assert_eq!(joined_a["role"], "moderator");
    let peer_a_id = joined_a["peer_id"].as_str().unwrap().to_string();

    let mut peer_b = ws_connect(ws_port).await;
    peer_b.send(Message::Text(r#"{"type":"join","room":"mod-room"}"#.into())).await.unwrap();
    let joined_b = recv_msg(&mut peer_b).await;
    assert_eq!(joined_b["type"], "joined");
    assert_eq!(joined_b["role"], "participant");
    let peer_b_id = joined_b["peer_id"].as_str().unwrap().to_string();

    // peer_a should receive peer-joined for peer_b
    let peer_joined = recv_msg(&mut peer_a).await;
    assert_eq!(peer_joined["type"], "peer-joined");
    assert_eq!(peer_joined["role"], "participant");

    // peer_b (participant) should NOT be able to kick
    peer_b.send(Message::Text(format!(r#"{{"type":"kick","peer_id":"{}"}}"#, peer_a_id).into())).await.unwrap();
    let err = recv_msg(&mut peer_b).await;
    assert_eq!(err["type"], "error");
    assert!(err["message"].as_str().unwrap().contains("moderator only"));

    // peer_b (participant) should NOT be able to lock
    peer_b.send(Message::Text(r#"{"type":"lock"}"#.into())).await.unwrap();
    let err = recv_msg(&mut peer_b).await;
    assert_eq!(err["type"], "error");
    assert!(err["message"].as_str().unwrap().contains("moderator only"));

    // peer_b (participant) should NOT be able to enable lobby
    peer_b.send(Message::Text(r#"{"type":"lobby","enabled":true}"#.into())).await.unwrap();
    let err = recv_msg(&mut peer_b).await;
    assert_eq!(err["type"], "error");
    assert!(err["message"].as_str().unwrap().contains("moderator only"));

    // peer_a (moderator) CAN kick peer_b
    peer_a.send(Message::Text(format!(r#"{{"type":"kick","peer_id":"{}"}}"#, peer_b_id).into())).await.unwrap();
    let kicked = recv_msg(&mut peer_b).await;
    assert_eq!(kicked["type"], "kick");

    // peer_a should receive kicked event
    let kicked_event = recv_msg(&mut peer_a).await;
    assert_eq!(kicked_event["type"], "kicked");
}
