use async_tungstenite::async_std::connect_async;
use async_tungstenite::tungstenite::client::IntoClientRequest;
use async_tungstenite::tungstenite::{Error, Message, Utf8Bytes};
use futures_util::{SinkExt, StreamExt};
use std::time::Duration;
use tokio::sync::broadcast;
use tokio::time::sleep;
use urlencoding::encode;

use crate::config;

/// Action to take based on the parsed F1 message
#[derive(Debug, PartialEq)]
pub enum F1Action {
    Disconnect(String),
    Feed(Vec<String>),
    Close(String),
    Ignore,
    LogDebug(String),
    LogInfo(String),
}

/// Parses a raw F1 SignalR message and determines the action to take.
pub fn parse_f1_message(message: &str) -> F1Action {
    let message = message.trim();
    if message.is_empty() {
        return F1Action::Ignore;
    }

    // Check for disconnect/error
    if message.contains("disconnect")
        || message.contains("terminate")
        || message.contains("\"error\"")
    {
        return F1Action::Disconnect(format!("Received disconnect/error: {}", message));
    }

    // Skip empty handshake
    if message == "{}" {
        return F1Action::Ignore;
    }

    let json: serde_json::Value = match serde_json::from_str(message) {
        Ok(v) => {
            log::debug!(
                "Parsed JSON message: {}",
                serde_json::to_string(&v).unwrap_or_else(|_| "failed to serialize".to_string())
            );
            v
        }
        Err(_) => {
            return F1Action::LogDebug(format!("Failed to parse message as JSON: {}", message));
        }
    };

    let msg_type = match json.get("type").and_then(|t| t.as_u64()) {
        Some(t) => t,
        None => return F1Action::LogDebug(format!("Message has no type field: {}", message)),
    };

    match msg_type {
        1 => {
            // Invocation
            if let Some(target) = json.get("target").and_then(|t| t.as_str())
                && target == "feed"
            {
                if let Some(args) = json.get("arguments").and_then(|a| a.as_array()) {
                    let mut feed_data = Vec::new();
                    for arg in args {
                        let data_str =
                            serde_json::to_string(arg).unwrap_or_else(|_| arg.to_string());
                        feed_data.push(data_str);
                    }
                    return F1Action::Feed(feed_data);
                } else {
                    return F1Action::LogDebug(
                        "Feed invocation but no arguments array found".to_string(),
                    );
                }
            }

            F1Action::LogDebug(format!(
                "Received invocation (type 1) for target: {:?}",
                json.get("target")
            ))
        }
        2 => F1Action::LogInfo("Received stream item (type 2)".to_string()),
        3 => {
            // Completion
            let invocation_id = json
                .get("invocationId")
                .and_then(|id| id.as_str())
                .unwrap_or("unknown");
            F1Action::LogInfo(format!(
                "Received completion for invocationId: {}",
                invocation_id
            ))
        }
        6 => F1Action::Ignore, // Ping
        7 => F1Action::Close("Server sent close message.".to_string()),
        _ => F1Action::LogInfo(format!("Received message (type {})", msg_type)),
    }
}

/// Gets the AWSALBCORS cookie needed for SignalR Core connection.
/// SignalR Core may handle negotiation during WebSocket handshake.
pub async fn get_awsalb_cors_cookie() -> Result<String, Box<dyn std::error::Error>> {
    log::debug!("Getting AWSALBCORS cookie...");

    // Do an OPTIONS request to get AWSALBCORS cookie
    let negotiate_url = "https://livetiming.formula1.com/signalrcore/negotiate";
    let client = reqwest::Client::builder().cookie_store(true).build()?;
    let options_res = client
        .request(reqwest::Method::OPTIONS, negotiate_url)
        .send()
        .await?;

    // Extract AWSALBCORS cookie from Set-Cookie header
    let awsalb_cors = options_res
        .headers()
        .get_all("set-cookie")
        .iter()
        .find_map(|header| {
            let header_str = header.to_str().ok()?;
            if header_str.starts_with("AWSALBCORS=") {
                Some(header_str.to_string())
            } else {
                None
            }
        })
        .ok_or("AWSALBCORS cookie not found")?;

    log::debug!("Got AWSALBCORS cookie");
    Ok(awsalb_cors)
}

/// Attempts to establish a WebSocket connection with a basic retry mechanism.
pub async fn connect_with_retry(
    awsalb_cors: &str,
    subscription_token: &str,
) -> Result<
    (
        impl SinkExt<Message> + Unpin,
        impl StreamExt<Item = Result<Message, Error>> + Unpin,
    ),
    Box<dyn std::error::Error>,
> {
    for attempt in 1..=config::MAX_RECONNECT_ATTEMPTS {
        match try_connect(awsalb_cors, subscription_token).await {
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

/// Tries to establish a WebSocket connection using SignalR Core.
/// SignalR Core handles negotiation during the WebSocket handshake.
/// Returns the write and read parts of the stream.
/// Returns an error if the connection fails.
async fn try_connect(
    awsalb_cors: &str,
    subscription_token: &str,
) -> Result<
    (
        impl SinkExt<Message> + Unpin,
        impl StreamExt<Item = Result<Message, Error>> + Unpin,
    ),
    Box<dyn std::error::Error>,
> {
    // SignalR Core WebSocket URL - negotiation happens during handshake
    // The access_token is passed as a query parameter
    let url = format!(
        "wss://livetiming.formula1.com/signalrcore?access_token={}",
        encode(subscription_token)
    );
    let mut request = url.into_client_request()?;
    request
        .headers_mut()
        .insert("User-Agent", "BestHTTP".parse()?);
    request
        .headers_mut()
        .insert("Accept-Encoding", "gzip,identity".parse()?);
    request.headers_mut().insert("Cookie", awsalb_cors.parse()?);
    let (ws_stream, _) = connect_async(request).await?;
    log::debug!("Connected to SignalR Core WebSocket.");

    let (mut write, mut read) = ws_stream.split();

    // SignalR Core requires a handshake after WebSocket connection
    // Send handshake message: {"protocol":"json","version":1} followed by record separator (0x1E)
    let handshake = serde_json::json!({
        "protocol": "json",
        "version": 1
    });
    let handshake_msg = format!("{}\x1E", handshake);
    write
        .send(Message::Text(Utf8Bytes::from(handshake_msg)))
        .await?;
    log::debug!("Sent SignalR Core handshake");

    // Wait for handshake response from server
    // The server should respond with an empty object {} or a completion message
    let handshake_timeout = tokio::time::sleep(Duration::from_secs(5));
    tokio::pin!(handshake_timeout);

    loop {
        tokio::select! {
            maybe_msg = read.next() => {
                match maybe_msg {
                    Some(Ok(Message::Text(ref text))) => {
                        log::debug!("Handshake response: {}", text);
                        // Check if it's an error
                        if text.contains("\"error\"") {
                            return Err(format!("Handshake error: {}", text).into());
                        }
                        // Handshake successful - server responded
                        // The response might be empty {} or contain connection info
                        break;
                    },
                    Some(Ok(Message::Close(_))) => {
                        return Err("Server closed connection during handshake".into());
                    },
                    Some(Err(e)) => {
                        return Err(format!("Error during handshake: {}", e).into());
                    },
                    None => {
                        return Err("Connection closed during handshake".into());
                    },
                    Some(Ok(_)) => {
                        // Ignore other message types during handshake
                    },
                }
            },
            _ = &mut handshake_timeout => {
                return Err("Handshake timeout - server did not respond".into());
            },
        }
    }

    log::debug!("SignalR Core handshake completed");

    // Now send subscription message
    // Based on Python code: self._connection.send("Subscribe", [self.topics], ...)
    // So arguments should be [[topic1, topic2, ...]] - an array containing the topics array
    // SignalR Core invocations need an invocationId
    let topics_vec: Vec<&str> = config::STREAM_TOPICS.to_vec();
    let subscribe_msg = serde_json::json!({
        "type": 1,
        "target": "Subscribe",
        "arguments": [topics_vec],
        "invocationId": "1"
    });
    let subscribe_text = format!("{}\x1E", subscribe_msg);
    log::debug!("Sending Subscribe message: {}", subscribe_text);
    write
        .send(Message::Text(Utf8Bytes::from(subscribe_text)))
        .await?;
    log::debug!("Subscribe message sent");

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
                        let text_str = text.to_string();
                        let text_preview = if text_str.len() > 200 { format!("{}...", &text_str[..200]) } else { text_str };
                        log::debug!("Raw message received (length: {}): {}", text.len(), text_preview);

                        // SignalR Core messages are separated by record separator (0x1E)
                        // Split on 0x1E and process each message
                        for message in text.split('\x1E') {
                            if message.trim().is_empty() {
                                continue;
                            }
                            let msg_preview = if message.len() > 200 { format!("{}...", &message[..200]) } else { message.to_string() };
                            log::debug!("Processing message: {}", msg_preview);

                            let action = parse_f1_message(message);
                            match action {
                                F1Action::Disconnect(reason) => {
                                    log::info!("{}", reason);
                                    gracefully_close(write, "Server requested disconnect.", &shutdown_tx).await;
                                    break;
                                }
                                F1Action::Close(reason) => {
                                    log::info!("{}", reason);
                                    gracefully_close(write, &reason, &shutdown_tx).await;
                                    break;
                                }
                                F1Action::Feed(data_items) => {
                                    log::info!("Received feed invocation! Items: {}", data_items.len());
                                    for item in data_items {
                                        let _ = bcast_tx.send(item);
                                    }
                                }
                                F1Action::LogDebug(msg) => log::debug!("{}", msg),
                                F1Action::LogInfo(msg) => log::info!("{}", msg),
                                F1Action::Ignore => {}
                            }

                            // Forward the raw message for debugging/completeness if it's not a disconnect/close
                            // Note: original logic forwarded *everything* unless it broke the loop.
                            // The original logic forwarded `message` at the end of the loop.
                            // However, we are now processing actions.
                            // If we want to maintain exact original behavior of broadacsting the raw message too:
                            if !message.trim().is_empty() {
                                let _ = bcast_tx.send(message.to_string());
                            }
                        }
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
        use tokio::signal::unix::{SignalKind, signal};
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_disconnect() {
        let msg = "some error with disconnect code";
        match parse_f1_message(msg) {
            F1Action::Disconnect(r) => assert!(r.contains(msg)),
            _ => panic!("Expected Disconnect"),
        }
    }

    #[test]
    fn test_parse_feed() {
        // Construct a generic feed message
        // {"type":1, "target":"feed", "arguments": ["data1", "data2"]}
        let feed_msg = serde_json::json!({
            "type": 1,
            "target": "feed",
            "arguments": ["data1", "data2"]
        });
        let msg_str = feed_msg.to_string();

        match parse_f1_message(&msg_str) {
            F1Action::Feed(data) => {
                assert_eq!(data.len(), 2);
                assert_eq!(data[0], "\"data1\""); // serde_json::to_string ensures quotes for strings
            }
            _ => panic!("Expected Feed"),
        }
    }

    #[test]
    fn test_parse_ping() {
        let ping_msg = serde_json::json!({"type": 6}).to_string();
        assert_eq!(parse_f1_message(&ping_msg), F1Action::Ignore);
    }

    #[test]
    fn test_parse_close() {
        let close_msg = serde_json::json!({"type": 7}).to_string();
        match parse_f1_message(&close_msg) {
            F1Action::Close(_) => {}
            _ => panic!("Expected Close"),
        }
    }
}
