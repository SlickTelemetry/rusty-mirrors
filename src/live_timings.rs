use async_tungstenite::async_std::connect_async;
use async_tungstenite::tungstenite::client::IntoClientRequest;
use async_tungstenite::tungstenite::{Error, Message, Utf8Bytes};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio::time::sleep;
use urlencoding::encode;

use crate::config;

/// Negotiates with the F1 Live Timing server.
/// Returns the connection token and set cookies.
/// Returns an error if the negotiation fails.
pub async fn negotiate_f1_livetimings() -> Result<(String, Vec<String>), Box<dyn std::error::Error>>
{
    log::debug!("Negotiating with F1 server...");

    let hub = encode(stringify!([{"name": "Streaming"}]));
    let url = format!(
        "https://livetiming.formula1.com/signalr/negotiate?connectionData={hub}&clientProtocol=1.5"
    );
    let res = reqwest::get(url).await?;
    let headers = res.headers().clone();
    let data = res.text().await?;
    let json: Value = serde_json::from_str(&data)?;
    let connection_token = json["ConnectionToken"]
        .as_str()
        .ok_or("ConnectionToken not found")?
        .to_string();
    let set_cookies = headers
        .get_all("set-cookie")
        .iter()
        .map(|val| val.to_str().unwrap().to_string())
        .collect();
    log::debug!("Negotiated connection token: {}!", connection_token);
    Ok((connection_token, set_cookies))
}

/// Attempts to establish a WebSocket connection with a basic retry mechanism.
pub async fn connect_with_retry(
    connection_token: &str,
    set_cookies: &[String],
) -> Result<
    (
        impl SinkExt<Message> + Unpin,
        impl StreamExt<Item = Result<Message, Error>> + Unpin,
    ),
    Box<dyn std::error::Error>,
> {
    for attempt in 1..=config::MAX_RECONNECT_ATTEMPTS {
        match try_connect(connection_token, set_cookies).await {
            Ok(ws_parts) => return Ok(ws_parts),
            Err(e) => {
                log::error!("WebSocket connection attempt {} failed: {}", attempt, e);
                if attempt < config::MAX_RECONNECT_ATTEMPTS {
                    sleep(Duration::from_secs(5)).await;
                }
            }
        }
    }
    Err("Exceeded maximum retry attempts".into())
}

/// Tries to establish a WebSocket connection.
/// Returns the write and read parts of the stream.
/// Returns an error if the connection fails.
async fn try_connect(
    connection_token: &str,
    set_cookies: &[String],
) -> Result<
    (
        impl SinkExt<Message> + Unpin,
        impl StreamExt<Item = Result<Message, Error>> + Unpin,
    ),
    Box<dyn std::error::Error>,
> {
    let hub = encode(stringify!([{"name": "Streaming"}]));
    let url = format!(
        "wss://livetiming.formula1.com/signalr/connect?clientProtocol=1.5&transport=webSockets&connectionToken={}&connectionData={}",
        encode(connection_token),
        hub
    );
    let mut request = url.into_client_request()?;
    request
        .headers_mut()
        .insert("User-Agent", "BestHTTP".parse()?);
    request
        .headers_mut()
        .insert("Accept-Encoding", "gzip,identity".parse()?);
    let cookie = set_cookies.join("; ");
    request.headers_mut().insert("Cookie", cookie.parse()?);
    let (ws_stream, _) = connect_async(request).await?;
    log::debug!("Connected on retry attempt.");

    let (mut write, read) = ws_stream.split();
    let message = serde_json::json!({
        "H": "Streaming",
        "M": "Subscribe",
        "A": [config::STREAM_TOPICS],
        "I": 1
    });
    write
        .send(Message::Text(Utf8Bytes::from(message.to_string())))
        .await?;
    Ok((write, read))
}

/// Supervises the WebSocket stream.
/// Broadcasts messages to the WS clients.
/// Closes the connection on timeout or SIGINT.
pub async fn supervise_stream<
    W: SinkExt<Message> + Unpin,
    R: StreamExt<Item = Result<Message, Error>> + Unpin,
>(
    write: &mut W,
    mut read: R,
    bcast_tx: broadcast::Sender<String>,
    shutdown_tx: broadcast::Sender<()>,
) {
    loop {
        tokio::select! {
            maybe_msg = read.next() => {
                match maybe_msg {
                    Some(Ok(Message::Text(ref text))) => {
                        // Check if the text contains a disconnect command from the server.
                        if text.contains("disconnect") || text.contains("terminate") {
                            log::info!("Received disconnect command from F1 server.");
                            gracefully_close(write, "Server requested disconnect.", &shutdown_tx).await;
                            break;
                        }
                        let _ = bcast_tx.send(text.to_string());
                        log::debug!("Received: {}", text);
                    },
                    Some(Ok(Message::Close(frame))) => {
                        log::info!("Received close message from F1 server: {:?}", frame);
                        gracefully_close(write, "Server closed the connection.", &shutdown_tx).await;
                        break;
                    },
                    Some(Err(e)) => {
                        log::error!("Error reading from WebSocket: {}", e);
                        break;
                    },
                    None => {
                        log::info!("Stream ended");
                        break;
                    },
                    // Handle other message types if necessary.
                    Some(Ok(msg)) => {
                        log::warn!("Received non-text/non-close message: {:?}", msg);
                    },
                }
            },
            _ = tokio::signal::ctrl_c() => {
                gracefully_close(write, "Received SIGINT, closing connection.", &shutdown_tx).await;
                break;
            },
            _ = termination_signal() => {
                gracefully_close(write, "Received termination signal, closing connection.", &shutdown_tx).await;
                break;
            },
        }
    }
}

/// Gracefully closes the WebSocket connection.
/// Sends a close message and a shutdown signal.
pub async fn gracefully_close<W>(write: &mut W, reason: &str, shutdown_tx: &broadcast::Sender<()>)
where
    W: SinkExt<Message> + Unpin,
{
    log::info!("Closing reason: {}", reason);
    let _ = write.send(Message::Close(None)).await;
    let _ = shutdown_tx.send(());
}

/// Waits for a termination signal.
/// SIGTERM on Unix, CTRL_BREAK on Windows.
pub async fn termination_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate()).unwrap();
        sigterm.recv().await;
    }

    #[cfg(windows)]
    {
        use tokio::signal::windows::ctrl_break;
        if let Ok(mut ctrl_break) = ctrl_break() {
            ctrl_break.recv().await;
        }
    }
}
