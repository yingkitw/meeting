use rustls::pki_types::CertificateDer;
use std::fs;
use std::io::BufReader;
use std::sync::Arc;

pub fn load_tls_config(cert_path: &str, key_path: &str) -> Option<Arc<rustls::ServerConfig>> {
    let cert_file = match fs::File::open(cert_path) {
        Ok(f) => f,
        Err(e) => {
            tracing::warn!("Failed to open TLS cert file {}: {}", cert_path, e);
            return None;
        }
    };
    let mut cert_reader = BufReader::new(cert_file);
    let certs: Vec<CertificateDer<'static>> =
        rustls_pemfile::certs(&mut cert_reader).filter_map(Result::ok).collect();
    if certs.is_empty() {
        tracing::warn!("No TLS certificates found in {}", cert_path);
        return None;
    }

    let key_file = match fs::File::open(key_path) {
        Ok(f) => f,
        Err(e) => {
            tracing::warn!("Failed to open TLS key file {}: {}", key_path, e);
            return None;
        }
    };
    let mut key_reader = BufReader::new(key_file);
    let key = match rustls_pemfile::private_key(&mut key_reader) {
        Ok(Some(key)) => key,
        Ok(None) => {
            tracing::warn!("No TLS private key found in {}", key_path);
            return None;
        }
        Err(e) => {
            tracing::warn!("Failed to parse TLS key file {}: {}", key_path, e);
            return None;
        }
    };

    let config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .ok()?;

    Some(Arc::new(config))
}
