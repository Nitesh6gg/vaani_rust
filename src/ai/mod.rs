pub mod chunker;
pub mod llm;
pub mod stt;
pub mod tts;

/// The `User-Agent` of every outbound HTTP client and WebSocket handshake, so gateways (Bifrost) show an app name
/// for us, as they do for the Go engine's `Go-http-client/1.1`. reqwest sends none by default.
pub(crate) const USER_AGENT: &str = "Rust-http-client/1.1";

/// Percent-encodes a query value (RFC 3986 unreserved characters pass through).
pub(crate) fn urlenc(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(b as char),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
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
    let (ws, resp) = tokio::time::timeout(timeout, tokio_tungstenite::connect_async_with_config(req, Some(cfg), true))
        .await
        .map_err(|_| anyhow::anyhow!("handshake timed out"))?
        .map_err(refused)?;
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
}
