use std::path::Path;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::signal;
use tracing::{info, warn};
use webrtc_server::signaling::SignalingServer;
use webrtc_server::tls::load_tls_config;

const STATE_FILE: &str = "room_state.json";

#[tokio::main]
async fn main() -> std::io::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let ws_addr = std::env::var("WS_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".to_string());
    let ws_listener = TcpListener::bind(&ws_addr).await?;
    info!("WebRTC signaling server listening on ws://{}", ws_addr);

    let http_addr = std::env::var("HTTP_ADDR").unwrap_or_else(|_| "0.0.0.0:8081".to_string());
    let http_listener = TcpListener::bind(&http_addr).await?;
    info!("HTTP health check listening on http://{}", http_addr);

    let server = Arc::new(SignalingServer::new());

    // Load persisted room passwords if available
    if Path::new(STATE_FILE).exists() {
        match tokio::fs::read_to_string(STATE_FILE).await {
            Ok(content) => {
                if let Ok(map) = serde_json::from_str::<std::collections::HashMap<String, String>>(&content) {
                    for (room, password) in &map {
                        server.auth().set_password(room.clone(), password.clone()).await;
                    }
                    info!("Restored {} room passwords from {}", map.len(), STATE_FILE);
                }
            }
            Err(e) => warn!("Failed to load room state: {}", e),
        }
    }

    let ws_task = {
        let server = server.clone();
        tokio::spawn(async move {
            while let Ok((stream, peer_addr)) = ws_listener.accept().await {
                info!("Incoming WebSocket connection from {}", peer_addr);
                let server = server.clone();
                tokio::spawn(async move {
                    server.handle_connection(stream).await;
                });
            }
        })
    };

    // Optional WSS listener
    let wss_task = if let (Ok(cert), Ok(key)) = (
        std::env::var("TLS_CERT"),
        std::env::var("TLS_KEY"),
    ) {
        if let Some(tls_config) = load_tls_config(&cert, &key) {
            let wss_addr = std::env::var("WSS_ADDR").unwrap_or_else(|_| "0.0.0.0:8443".to_string());
            let wss_listener = TcpListener::bind(&wss_addr).await.ok();
            if let Some(wss_listener) = wss_listener {
                info!("WSS listener on wss://{}", wss_addr);
                let server = server.clone();
                let acceptor = tokio_rustls::TlsAcceptor::from(tls_config);
                Some(tokio::spawn(async move {
                    while let Ok((stream, peer_addr)) = wss_listener.accept().await {
                        info!("Incoming WSS connection from {}", peer_addr);
                        let server = server.clone();
                        let acceptor = acceptor.clone();
                        tokio::spawn(async move {
                            match acceptor.accept(stream).await {
                                Ok(tls_stream) => server.handle_connection(tls_stream).await,
                                Err(e) => warn!("TLS handshake failed: {}", e),
                            }
                        });
                    }
                }))
            } else {
                warn!("Failed to bind WSS listener on {}", wss_addr);
                None
            }
        } else {
            warn!("Failed to load TLS config; WSS disabled");
            None
        }
    } else {
        None
    };

    let metrics = server.metrics();
    let http_task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = http_listener.accept().await {
            let mut buf = [0u8; 2048];
            let n = stream.read(&mut buf).await.unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]);
            let path = req.lines().next().unwrap_or("");
            let response: String = if path.starts_with("GET /health") {
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 15\r\n\r\n{\"status\":\"ok\"}".to_string()
            } else if path.starts_with("GET /metrics") {
                let snap = metrics.snapshot();
                let body = serde_json::to_string(&snap).unwrap_or_default();
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                )
            } else if path.starts_with("GET /config") {
                let config = serde_json::json!({
                    "ice_servers": [
                        { "urls": "stun:stun.l.google.com:19302" }
                    ]
                });
                let body = config.to_string();
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                )
            } else {
                "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_string()
            };
            let _ = stream.write_all(response.as_bytes()).await;
        }
    });

    tokio::select! {
        _ = ws_task => {},
        _ = http_task => {},
        _ = async {
            if let Some(t) = wss_task { t.await.ok(); }
        } => {},
        _ = signal::ctrl_c() => {
            info!("Shutting down gracefully...");
        }
    }

    // Persist room passwords on shutdown
    let map: std::collections::HashMap<String, String> = server.auth().all_passwords().await;
    if let Ok(json) = serde_json::to_string(&map) {
        if let Err(e) = tokio::fs::write(STATE_FILE, json).await {
            warn!("Failed to persist room state: {}", e);
        } else {
            info!("Persisted {} room passwords to {}", map.len(), STATE_FILE);
        }
    }

    Ok(())
}
