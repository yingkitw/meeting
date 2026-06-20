use clap::Parser;
use std::path::Path;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::signal;
use tracing::{info, warn};
use meeting::cluster::{run_cluster_subscriber, ClusterPublisher};
use meeting::plugin::{LoggingPlugin, PluginRegistry};
use meeting::signaling::SignalingServer;
use meeting::tls::load_tls_config;
use meeting::webhook::WebhookClient;

#[derive(Parser, Debug)]
#[command(name = "meeting")]
#[command(about = "A WebRTC signaling server")]
struct Cli {
    #[arg(long, default_value = "0.0.0.0:8080")]
    ws_addr: String,

    #[arg(long, default_value = "0.0.0.0:8081")]
    http_addr: String,

    #[arg(long)]
    wss_addr: Option<String>,

    #[arg(long)]
    tls_cert: Option<String>,

    #[arg(long)]
    tls_key: Option<String>,

    #[arg(long, default_value = "room_state.json")]
    state_file: String,

    #[arg(long, default_value = "0")]
    max_room_size: usize,

    #[arg(long, default_value = "0")]
    ping_interval: usize,

    #[arg(long, default_value = "0")]
    session_grace_period: usize,

    #[arg(long, default_value = "pretty")]
    log_format: String,

    #[arg(long)]
    redis_url: Option<String>,

    #[arg(long)]
    jwt_secret: Option<String>,

    #[arg(long)]
    webhook_url: Option<String>,

    #[arg(long, help = "Enable the built-in LoggingPlugin")]
    enable_logging_plugin: bool,

    #[arg(long, help = "TURN server URL (e.g., turn:turn.example.com:3478). Can be specified multiple times.")]
    turn_url: Vec<String>,

    #[arg(long, help = "TURN server username")]
    turn_username: Option<String>,

    #[arg(long, help = "TURN server credential")]
    turn_credential: Option<String>,

    #[arg(long, default_value = "65536", help = "Maximum WebSocket message size in bytes (0 = unlimited)")]
    max_message_size: usize,

    #[arg(long, default_value = "0", help = "Maximum new connections per IP per time window (0 = unlimited)")]
    max_connections_per_ip: usize,

    #[arg(long, default_value = "60", help = "Connection rate limit window in seconds")]
    connection_rate_window: usize,

    #[arg(long, default_value = "0", help = "Room idle timeout in seconds (0 = disabled)")]
    room_idle_timeout: usize,

    #[arg(long, default_value = "60", help = "Room idle check interval in seconds")]
    room_idle_check_interval: usize,
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let cli = Cli::parse();

    let log_format = cli.log_format.clone();

    // OpenTelemetry tracer
    use opentelemetry::trace::TracerProvider;
    use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, Layer};
    let otlp_provider = opentelemetry_sdk::trace::TracerProvider::builder()
        .with_simple_exporter(opentelemetry_stdout::SpanExporter::default())
        .build();
    let otlp_tracer = otlp_provider.tracer("meeting");
    let telemetry = tracing_opentelemetry::layer().with_tracer(otlp_tracer);

    let env_filter = tracing_subscriber::EnvFilter::from_default_env();
    let fmt_layer = if log_format == "json" {
        tracing_subscriber::fmt::layer().json().boxed()
    } else {
        tracing_subscriber::fmt::layer().boxed()
    };

    tracing_subscriber::registry()
        .with(env_filter)
        .with(telemetry)
        .with(fmt_layer)
        .init();

    let ws_listener = TcpListener::bind(&cli.ws_addr).await?;
    info!("WebSocket server listening on ws://{}", cli.ws_addr);

    let http_listener = TcpListener::bind(&cli.http_addr).await?;
    info!("HTTP server listening on http://{}", cli.http_addr);

    let server = Arc::new(SignalingServer::new());
    server.set_max_room_size(cli.max_room_size);
    server.set_ping_interval(cli.ping_interval);
    server.set_session_grace_period(cli.session_grace_period);
    server.set_max_message_size(cli.max_message_size);

    let mut ice_servers = vec![serde_json::json!({"urls": "stun:stun.l.google.com:19302"})];
    for url in &cli.turn_url {
        let mut server = serde_json::json!({"urls": url});
        if let Some(ref username) = cli.turn_username {
            server["username"] = serde_json::Value::String(username.clone());
        }
        if let Some(ref credential) = cli.turn_credential {
            server["credential"] = serde_json::Value::String(credential.clone());
        }
        ice_servers.push(server);
    }
    if !cli.turn_url.is_empty() {
        server.set_ice_servers(serde_json::Value::Array(ice_servers));
        info!("TURN servers configured: {:?}", cli.turn_url);
    }

    if cli.max_connections_per_ip > 0 {
        server.set_connection_rate_limiter(meeting::rate_limiter::ConnectionRateLimiter::new(
            cli.connection_rate_window,
            cli.max_connections_per_ip,
        ));
        info!("Connection rate limit: {} per {} seconds per IP", cli.max_connections_per_ip, cli.connection_rate_window);
    }
    if cli.room_idle_timeout > 0 {
        server.set_room_idle_timeout(cli.room_idle_timeout);
        info!("Room idle timeout: {} seconds (check every {} seconds)", cli.room_idle_timeout, cli.room_idle_check_interval);
    }

    if let Some(ref jwt_secret) = cli.jwt_secret {
        server.auth().set_jwt_secret(jwt_secret.clone()).await;
        info!("JWT authentication enabled");
    }
    if let Some(ref webhook_url) = cli.webhook_url {
        server.set_webhook(WebhookClient::new(webhook_url.clone())).await;
        info!("Webhook configured for URL: {}", webhook_url);
    }
    if let Some(ref redis_url) = cli.redis_url {
        server.set_cluster_publisher(ClusterPublisher::new(redis_url.clone())).await;
        info!("Cluster publisher configured for Redis at {}", redis_url);
    }
    if cli.max_room_size > 0 {
        info!("Max room size set to {}", cli.max_room_size);
    }
    if cli.ping_interval > 0 {
        info!("WebSocket ping interval set to {} seconds", cli.ping_interval);
    }
    if cli.session_grace_period > 0 {
        info!("Session grace period set to {} seconds", cli.session_grace_period);
    }
    if cli.enable_logging_plugin {
        let mut registry = PluginRegistry::new();
        registry.add(Arc::new(LoggingPlugin));
        server.set_plugin_registry(Arc::new(registry));
        info!("LoggingPlugin enabled");
    }

    // Load persisted room passwords if available
    if Path::new(&cli.state_file).exists() {
        match tokio::fs::read_to_string(&cli.state_file).await {
            Ok(content) => {
                if let Ok(map) = serde_json::from_str::<std::collections::HashMap<String, String>>(&content) {
                    for (room, password) in &map {
                        server.auth().restore_password(room.clone(), password.clone()).await;
                    }
                    info!("Restored {} room passwords from {}", map.len(), cli.state_file);
                }
            }
            Err(e) => warn!("Failed to load room state: {}", e),
        }
    }

    let ws_task = {
        let server = server.clone();
        tokio::spawn(async move {
            while let Ok((stream, peer_addr)) = ws_listener.accept().await {
                let ip = peer_addr.ip().to_string();
                if !server.connection_rate_limiter().allow(&ip).await {
                    warn!("Connection from {} rejected: rate limit exceeded", peer_addr);
                    drop(stream);
                    continue;
                }
                info!("Incoming WebSocket connection from {}", peer_addr);
                let server = server.clone();
                tokio::spawn(async move {
                    server.handle_connection(stream).await;
                });
            }
        })
    };

    // Optional WSS listener
    let wss_task = if let (Some(cert), Some(key)) = (&cli.tls_cert, &cli.tls_key) {
        if let Some(tls_config) = load_tls_config(cert, key) {
            let wss_addr = cli.wss_addr.unwrap_or_else(|| "0.0.0.0:8443".to_string());
            let wss_listener = TcpListener::bind(&wss_addr).await.ok();
            if let Some(wss_listener) = wss_listener {
                info!("WSS listener on wss://{}", wss_addr);
                let server = server.clone();
                let acceptor = tokio_rustls::TlsAcceptor::from(tls_config);
                Some(tokio::spawn(async move {
                    while let Ok((stream, peer_addr)) = wss_listener.accept().await {
                        let ip = peer_addr.ip().to_string();
                        if !server.connection_rate_limiter().allow(&ip).await {
                            warn!("Connection from {} rejected: rate limit exceeded", peer_addr);
                            drop(stream);
                            continue;
                        }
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

    // Room idle timeout cleanup task
    let idle_task = if cli.room_idle_timeout > 0 {
        let server_idle = server.clone();
        let timeout = cli.room_idle_timeout;
        let interval_secs = cli.room_idle_check_interval;
        Some(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(tokio::time::Duration::from_secs(interval_secs as u64));
            loop {
                ticker.tick().await;
                let idle_rooms = server_idle.cleanup_idle_rooms(timeout as u64).await;
                for room in idle_rooms {
                    info!("Room {} idle for {} seconds — shutting down", room, timeout);
                    server_idle.shutdown_room(&room).await;
                }
            }
        }))
    } else {
        None
    };

    let metrics = server.metrics();
    let server_http = server.clone();
    let http_task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = http_listener.accept().await {
            let mut buf = [0u8; 2048];
            let n = stream.read(&mut buf).await.unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]);
            let path = req.lines().next().unwrap_or("");
            let response: String = if path.starts_with("GET /health") {
                http_json_response(r#"{"status":"ok"}"#)
            } else if path.starts_with("GET /metrics") {
                let body = serde_json::to_string(&metrics.snapshot()).unwrap_or_default();
                http_json_response(&body)
            } else if path.starts_with("GET /config") {
                let body = serde_json::json!({
                    "ice_servers": server_http.get_ice_servers(),
                });
                http_json_response(&body.to_string())
            } else if path.starts_with("GET /metrics/prometheus") {
                http_text_response("text/plain; charset=utf-8", &metrics.to_prometheus())
            } else if path.starts_with("GET /admin/rooms/") && !path.contains("/metadata") {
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
            } else if path.starts_with("GET /admin/rooms") {
                let body = serde_json::to_string(&server_http.all_rooms().await).unwrap_or_else(|_| "[]".to_string());
                http_json_response(&body)
            } else if path.starts_with("POST /admin/kick/") {
                let parts: Vec<&str> = path.split('/').collect();
                let peer_id = parts.get(3).copied().unwrap_or("");
                if !peer_id.is_empty() {
                    server_http.kick_peer(&peer_id.to_string()).await;
                    http_text_response("text/plain", "ok")
                } else {
                    "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n".to_string()
                }
            } else if path.starts_with("POST /admin/rooms/") && path.contains("/metadata") {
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
            } else if path.starts_with("DELETE /admin/rooms/") && path.contains("/metadata") {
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

    let cluster_task = if let Some(ref redis_url) = cli.redis_url {
        let redis_url = redis_url.clone();
        let server = server.clone();
        Some(tokio::spawn(async move {
            run_cluster_subscriber(redis_url, server).await;
        }))
    } else {
        None
    };

    tokio::select! {
        _ = ws_task => {},
        _ = http_task => {},
        _ = async {
            if let Some(t) = wss_task { t.await.ok(); }
        } => {},
        _ = async {
            if let Some(t) = cluster_task { t.await.ok(); }
        } => {},
        _ = async {
            if let Some(t) = idle_task { t.await.ok(); }
        } => {},
        _ = signal::ctrl_c() => {
            info!("Shutting down gracefully...");
        }
    }

    // Persist room passwords on shutdown
    let map: std::collections::HashMap<String, String> = server.auth().all_passwords().await;
    if let Ok(json) = serde_json::to_string(&map) {
        if let Err(e) = tokio::fs::write(&cli.state_file, json).await {
            warn!("Failed to persist room state: {}", e);
        } else {
            info!("Persisted {} room passwords to {}", map.len(), cli.state_file);
        }
    }

    Ok(())
}
