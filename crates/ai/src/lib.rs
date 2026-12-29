// The workspace's other crates, under the module names the code uses (`crate::media::Frame`).
use vaani_media as media;
use vaani_metrics as metrics;
use vaani_telemetry as telemetry;
#[cfg(test)]
use vaani_testkit as testkit;
pub mod chunker;
pub mod llm;
pub mod stt;
pub mod tts;

/// The `User-Agent` of every outbound HTTP client and WebSocket handshake, so gateways (Bifrost) show an app name
/// for us, as they do for the Go engine's `Go-http-client/1.1`. reqwest sends none by default.
pub const USER_AGENT: &str = "Rust-http-client/1.1";

/// The rustls crypto provider every TLS setup here uses: ring. rustls 0.23.48 deprecated it for having no post-quantum
/// key exchange (its aws-lc-rs provider has one); kept on purpose, since switching providers is its own change (a C
/// library build, and TLS to Sarvam, the LLM and Bifrost tested again). The one place that names it.
#[allow(deprecated)]
pub fn crypto_provider() -> rustls::crypto::CryptoProvider {
    rustls::crypto::ring::default_provider()
}

/// Percent-encodes a query value (RFC 3986 unreserved characters pass through).
pub fn urlenc(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(b as char),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// The TLS setup every provider WebSocket uses, built once. Without it tokio-tungstenite opens and parses the
/// system's CA bundle (~185 KB, ~120 certificates, ~2 ms of CPU and a file descriptor) on every connection: an
/// STT and a TTS socket per call, and a TTS one after each barge-in. `None` when the system has no CA
/// certificates: the library then does its own load and fails with its own error, as before.
fn tls_connector() -> Option<tokio_tungstenite::Connector> {
    static C: std::sync::OnceLock<Option<tokio_tungstenite::Connector>> = std::sync::OnceLock::new();
    C.get_or_init(|| {
        let found = rustls_native_certs::load_native_certs();
        let mut roots = rustls::RootCertStore::empty();
        let (added, ignored) = roots.add_parsable_certificates(found.certs);
        if !found.errors.is_empty() {
            tracing::warn!(event = "tls.roots_errors", errors = ?found.errors, "some CA certificates could not be loaded");
        }
        if added == 0 {
            tracing::warn!(
                event = "tls.no_roots",
                "no CA certificates found; provider WebSockets fall back to loading them per connection"
            );
            return None;
        }
        tracing::debug!(event = "tls.roots", added, ignored, "CA certificates loaded for provider WebSockets");
        // The provider named here, not the process default: `builder()` panics when none is installed.
        let cfg = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(crypto_provider()))
            .with_safe_default_protocol_versions()
            .inspect_err(|e| tracing::warn!(event = "tls.config_failed", error = %e, "could not build the TLS setup"))
            .ok()?
            .with_root_certificates(roots)
            .with_no_client_auth();
        Some(tokio_tungstenite::Connector::Rustls(std::sync::Arc::new(cfg)))
    })
    .clone()
}

/// Opens a Sarvam-style WebSocket with one auth header.
pub(crate) async fn ws_connect(
    url: &str,
    header: &'static str,
    key: &str,
    timeout: std::time::Duration,
) -> anyhow::Result<(WsStream, Option<String>)> {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let mut req = url.into_client_request()?;
    req.headers_mut().insert(header, key.parse()?);
    req.headers_mut().insert("user-agent", USER_AGENT.parse()?);
    // tungstenite's default 128 KiB read + write buffers per socket, times two
    // sockets per call, dominated a call's memory. Audio messages are ~1-2 KB.
    let cfg = tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default().read_buffer_size(16 * 1024).write_buffer_size(0);
    // `true` = TCP_NODELAY: Nagle would hold a small message (the STT flush, the TTS text) until Sarvam
    // acknowledges the previous one -- up to a round trip added to the turn.
    let connect = tokio_tungstenite::connect_async_tls_with_config(req, Some(cfg), true, tls_connector());
    let (ws, resp) = tokio::time::timeout(timeout, connect).await.map_err(|_| anyhow::anyhow!("handshake timed out"))?.map_err(refused)?;
    let rid =
        ["x-request-id", "request-id", "x-sarvam-request-id"].iter().find_map(|h| resp.headers().get(*h)?.to_str().ok().map(String::from));
    Ok((ws, rid))
}

/// A failed handshake. When the provider answered with an HTTP error instead of upgrading (bad key, no
/// credits, too many connections), its status and the start of its body: the reason, which tungstenite's own
/// message leaves out.
fn refused(e: tokio_tungstenite::tungstenite::Error) -> anyhow::Error {
    if let tokio_tungstenite::tungstenite::Error::Http(r) = &e {
        let body = r.body().as_deref().map(String::from_utf8_lossy).unwrap_or_default();
        let body: String = body.trim().chars().take(300).collect();
        return anyhow::anyhow!("refused: HTTP {}: {body}", r.status());
    }
    e.into()
}

/// A `request_id` inside a Sarvam message (`data.request_id`, or top level): what their support asks for.
/// Messages that don't contain the word are not parsed, so this is cheap to call on audio.
pub(crate) fn request_id_in(text: &str) -> Option<String> {
    if !text.contains("request_id") {
        return None;
    }
    let v: serde_json::Value = serde_json::from_str(text).ok()?;
    let id = v.pointer("/data/request_id").or_else(|| v.get("request_id"))?.as_str()?;
    (!id.is_empty()).then(|| id.to_string())
}

pub(crate) type WsStream = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

#[cfg(test)]
mod tests {
    /// The Sarvam sockets send small messages (the STT flush, the TTS text) that Nagle would hold until the previous one is
    /// acknowledged: they must be opened with TCP_NODELAY.
    #[tokio::test]
    async fn provider_websockets_are_opened_with_tcp_nodelay() {
        let lis = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/ws", lis.local_addr().unwrap());
        tokio::spawn(async move {
            let (s, _) = lis.accept().await.unwrap();
            let _ws = tokio_tungstenite::accept_async(s).await;
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        });
        let (ws, _) = super::ws_connect(&url, "x-key", "k", std::time::Duration::from_secs(3)).await.unwrap();
        let tokio_tungstenite::MaybeTlsStream::Plain(tcp) = ws.get_ref() else { panic!("a ws:// url is a plain stream") };
        assert!(tcp.nodelay().unwrap(), "TCP_NODELAY is set on the provider socket");
    }

    /// A provider that answers the handshake with an HTTP error: the error names the status and the provider's reason.
    #[tokio::test]
    async fn a_refused_handshake_reports_the_providers_status_and_reason() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let lis = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/ws", lis.local_addr().unwrap());
        tokio::spawn(async move {
            let (mut s, _) = lis.accept().await.unwrap();
            let mut buf = [0u8; 2048];
            let _ = s.read(&mut buf).await;
            let body = r#"{"error":{"message":"Insufficient credits"}}"#;
            let resp = format!("HTTP/1.1 403 Forbidden\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len());
            let _ = s.write_all(resp.as_bytes()).await;
        });
        let err = super::ws_connect(&url, "x-key", "k", std::time::Duration::from_secs(3)).await.unwrap_err().to_string();
        assert!(err.contains("403") && err.contains("Insufficient credits"), "{err}");
    }

    use super::request_id_in;

    #[test]
    fn finds_a_request_id_in_data_or_top_level_and_skips_the_rest() {
        assert_eq!(request_id_in(r#"{"type":"data","data":{"request_id":"r1","transcript":"x"}}"#).as_deref(), Some("r1"));
        assert_eq!(request_id_in(r#"{"request_id":"r2"}"#).as_deref(), Some("r2"));
        assert_eq!(request_id_in(r#"{"data":{"request_id":""}}"#), None);
        assert_eq!(request_id_in(r#"{"type":"audio","data":{"audio":"AAAA"}}"#), None);
        assert_eq!(request_id_in("not json request_id"), None);
    }

    /// Every provider WebSocket shares one TLS setup: the CA bundle is read once, not per connection.
    #[test]
    fn provider_websockets_share_one_tls_setup() {
        let (Some(tokio_tungstenite::Connector::Rustls(a)), Some(tokio_tungstenite::Connector::Rustls(b))) =
            (super::tls_connector(), super::tls_connector())
        else {
            panic!("this machine has CA certificates, so a rustls setup is built");
        };
        assert!(std::sync::Arc::ptr_eq(&a, &b), "built once, then reused");
    }

    /// A `wss://` handshake goes through the shared TLS setup and still verifies the server: a certificate no
    /// trusted CA signed (this self-signed one) is refused.
    #[tokio::test]
    async fn the_shared_tls_setup_still_refuses_an_untrusted_server() {
        use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
        const CERT: &str = "-----BEGIN CERTIFICATE-----\nMIIBljCCATugAwIBAgIUQwo2D1VM/K0v4+noyDsmwE5Q1eMwCgYIKoZIzj0EAwIw\nFDESMBAGA1UEAwwJbG9jYWxob3N0MCAXDTI2MTIwMzE1MTIzNVoYDzIxMjYxMTA5\nMTUxMjM1WjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggqhkjO\nPQMBBwNCAAQSjsqX26gtpO5KStQVkjwxiK5q6LIyt/VXo5BcxamTyNCURCVTZjda\nkHT//9F/9tcuaKXRCkcL3D4n5xmUQpIEo2kwZzAdBgNVHQ4EFgQUTdxyzUjzMo3L\ntV6odks1elcrCdEwHwYDVR0jBBgwFoAUTdxyzUjzMo3LtV6odks1elcrCdEwDwYD\nVR0TAQH/BAUwAwEB/zAUBgNVHREEDTALgglsb2NhbGhvc3QwCgYIKoZIzj0EAwID\nSQAwRgIhAJKewRRAM1rW1DvFWgkR2tU1m/hERXQnKJJq5trs1VuKAiEA1jJh+jdu\npF8LZ444sKIOO9shvR2NJYTcfKfQntvlJds=\n-----END CERTIFICATE-----";
        const KEY: &str = "-----BEGIN PRIVATE KEY-----\nMIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQg9sFB9ENXGiPxzI1n\nfzgF4HPyrodEKE+CKhs7L/hUEDmhRANCAAQSjsqX26gtpO5KStQVkjwxiK5q6LIy\nt/VXo5BcxamTyNCURCVTZjdakHT//9F/9tcuaKXRCkcL3D4n5xmUQpIE\n-----END PRIVATE KEY-----";
        let cfg = rustls::ServerConfig::builder_with_provider(std::sync::Arc::new(crate::crypto_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from_pem_slice(CERT.as_bytes()).unwrap()],
                PrivateKeyDer::from_pem_slice(KEY.as_bytes()).unwrap(),
            )
            .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(cfg));
        let lis = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("wss://localhost:{}/ws", lis.local_addr().unwrap().port());
        let server = tokio::spawn(async move {
            let (s, _) = lis.accept().await.unwrap();
            acceptor.accept(s).await.map(|_| ()).map_err(|e| e.to_string())
        });
        let err = super::ws_connect(&url, "x-key", "k", std::time::Duration::from_secs(3)).await.unwrap_err();
        assert!(format!("{err:#}").contains("invalid peer certificate"), "a self-signed server is refused: {err:#}");
        assert!(server.await.unwrap().is_err(), "the client hung up during the handshake");
    }
}
