use async_tungstenite::async_std::connect_async;
use async_tungstenite::tungstenite::client::IntoClientRequest;
use async_tungstenite::tungstenite::{Error, Message, Utf8Bytes};
use futures_util::{SinkExt, StreamExt};
use std::time::Duration;
use tokio::sync::broadcast;
use tokio::time::sleep;
use urlencoding::encode;

use crate::config;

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
                            let message = message.trim();
                            if message.is_empty() {
                                continue;
                            }

                            let msg_preview = if message.len() > 200 { format!("{}...", &message[..200]) } else { message.to_string() };
                            log::debug!("Processing message: {}", msg_preview);

                            // Check if the message contains a disconnect command from the server.
                            if message.contains("disconnect") || message.contains("terminate") || message.contains("\"error\"") {
                                log::info!("Received disconnect/error from F1 server: {}", message);
                                gracefully_close(write, "Server requested disconnect.", &shutdown_tx).await;
                                break;
                            }

                            // Skip handshake responses (empty {} or connection info)
                            if message == "{}" {
                                log::debug!("Skipping empty handshake response");
                                continue;
                            }

                            // Parse message to check type
                            if let Ok(json) = serde_json::from_str::<serde_json::Value>(message) {
                                log::debug!("Parsed JSON message: {}", serde_json::to_string(&json).unwrap_or_else(|_| "failed to serialize".to_string()));

                                if let Some(msg_type) = json.get("type").and_then(|t| t.as_u64()) {
                                    match msg_type {
                                        1 => {
                                            // Type 1 = Invocation (server calling client method)
                                            // The server calls "feed" method with the data
                                            if let Some(target) = json.get("target").and_then(|t| t.as_str()) {
                                                log::info!("Received invocation for target: {}", target);
                                                if target == "feed" {
                                                    // This is the feed data from the server
                                                    log::info!("Received feed invocation!");
                                                    if let Some(args) = json.get("arguments").and_then(|a| a.as_array()) {
                                                        log::info!("Feed arguments count: {}", args.len());
                                                        // args is an array, each element is a data message
                                                        for (idx, arg) in args.iter().enumerate() {
                                                            let data_str = serde_json::to_string(arg).unwrap_or_else(|_| arg.to_string());
                                                            let preview = if data_str.len() > 200 { format!("{}...", &data_str[..200]) } else { data_str.clone() };
                                                            log::info!("Feed data[{}]: {}", idx, preview);
                                                            let _ = bcast_tx.send(data_str);
                                                        }
                                                        continue; // Already processed, don't send the raw message
                                                    } else {
                                                        log::warn!("Feed invocation but no arguments array found");
                                                    }
                                                } else {
                                                    log::info!("Received invocation for other target: {}", target);
                                                }
                                            } else {
                                                log::warn!("Type 1 message but no target field");
                                            }
                                            // Other invocations - log and forward
                                            let msg_preview = if message.len() > 500 { format!("{}...", &message[..500]) } else { message.to_string() };
                                            log::debug!("Received invocation (type 1): {}", msg_preview);
                                        },
                                        2 => {
                                            // Type 2 = Stream item
                                            log::info!("Received stream item (type 2)");
                                        },
                                        3 => {
                                            // Type 3 = Completion (response to our Subscribe)
                                            if let Some(invocation_id) = json.get("invocationId").and_then(|id| id.as_str()) {
                                                if invocation_id == "1" {
                                                    log::info!("Subscribe completed successfully! (invocationId: {})", invocation_id);
                                                } else {
                                                    log::info!("Received completion for invocationId: {}", invocation_id);
                                                }
                                            } else {
                                                log::info!("Received completion message (type 3) without invocationId");
                                            }
                                            // Log the full completion message
                                            let msg_preview = if message.len() > 500 { format!("{}...", &message[..500]) } else { message.to_string() };
                                            log::info!("Completion message: {}", msg_preview);
                                        },
                                        6 => {
                                            log::debug!("Received ping message (type 6), skipping");
                                            // Note: SignalR Core pings don't require a response
                                            continue;
                                        },
                                        7 => {
                                            log::info!("Received close message from server");
                                            gracefully_close(write, "Server sent close message.", &shutdown_tx).await;
                                            break;
                                        },
                                        _ => {
                                            // Other message types (4=stream invocation, 5=cancel)
                                            let msg_preview = if message.len() > 500 { format!("{}...", &message[..500]) } else { message.to_string() };
                                            log::info!("Received message (type {}): {}", msg_type, msg_preview);
                                        }
                                    }
                                } else {
                                    log::warn!("Message has no type field: {}", message);
                                }
                            } else {
                                log::warn!("Failed to parse message as JSON: {}", message);
                            }

                            // Forward the message if we haven't already processed it
                            let _ = bcast_tx.send(message.to_string());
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
