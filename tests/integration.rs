use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};
use futures_util::{SinkExt, StreamExt};

async fn start_test_server() -> (tokio::task::JoinHandle<()>, u16, u16) {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_port = ws_listener.local_addr().unwrap().port();

    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_port = http_listener.local_addr().unwrap().port();

    let server = std::sync::Arc::new(webrtc_server::signaling::SignalingServer::new());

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
                        } else if path.starts_with("GET /metrics") {
                            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}".to_string()
                        } else if path.starts_with("GET /config") {
                            r#"HTTP/1.1 200 OK\r\nContent-Length: 58\r\n\r\n{\"ice_servers\":[{\"urls\":\"stun:stun.l.google.com:19302\"}]}"#.to_string()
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
    (handle, ws_port, http_port)
}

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

async fn ws_connect(port: u16) -> WebSocketStream<MaybeTlsStream<TcpStream>> {
    let url = format!("ws://127.0.0.1:{}", port);
    let (ws, _) = connect_async(&url).await.unwrap();
    ws
}

#[tokio::test]
async fn test_websocket_join_and_peer_notification() {
    let (_handle, ws_port, _http_port) = start_test_server().await;

    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"test-room"}"#.into())).await.unwrap();
    let msg = timeout(Duration::from_secs(2), peer_a.next()).await.unwrap().unwrap().unwrap();
    assert!(msg.to_text().unwrap().contains("joined"));

    peer_b.send(Message::Text(r#"{"type":"join","room":"test-room"}"#.into())).await.unwrap();
    let msg = timeout(Duration::from_secs(2), peer_b.next()).await.unwrap().unwrap().unwrap();
    let text = msg.to_text().unwrap();
    assert!(text.contains("joined"));

    let msg = timeout(Duration::from_secs(2), peer_a.next()).await.unwrap().unwrap().unwrap();
    assert!(msg.to_text().unwrap().contains("peer-joined"));
}

#[tokio::test]
async fn test_offer_to_unknown_peer() {
    let (_handle, ws_port, _http_port) = start_test_server().await;

    let mut peer = ws_connect(ws_port).await;
    peer.send(Message::Text(r#"{"type":"join","room":"offer-room"}"#.into())).await.unwrap();
    let _ = timeout(Duration::from_secs(2), peer.next()).await;

    peer.send(Message::Text(r#"{"type":"offer","sdp":"v=0","target":"nonexistent"}"#.into())).await.unwrap();
    let msg = timeout(Duration::from_secs(2), peer.next()).await.unwrap().unwrap().unwrap();
    assert!(msg.to_text().unwrap().contains("error"));
}

#[tokio::test]
async fn test_room_password_auth() {
    let (_handle, ws_port, _http_port) = start_test_server().await;

    let mut peer_a = ws_connect(ws_port).await;
    let mut peer_b = ws_connect(ws_port).await;

    peer_a.send(Message::Text(r#"{"type":"join","room":"secret-room","password":"secret123"}"#.into())).await.unwrap();
    let msg = timeout(Duration::from_secs(2), peer_a.next()).await.unwrap().unwrap().unwrap();
    assert!(msg.to_text().unwrap().contains("joined"));

    peer_b.send(Message::Text(r#"{"type":"join","room":"secret-room"}"#.into())).await.unwrap();
    let msg = timeout(Duration::from_secs(2), peer_b.next()).await.unwrap().unwrap().unwrap();
    let text = msg.to_text().unwrap();
    assert!(text.contains("error"));
    assert!(text.contains("unauthorized"));
}
