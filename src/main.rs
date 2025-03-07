use async_tungstenite::async_std::connect_async;
use async_tungstenite::tungstenite::client::IntoClientRequest;
use async_tungstenite::tungstenite::{Error, Message, Utf8Bytes};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::pin::Pin;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio::time::{sleep, Sleep};
use urlencoding::encode;

mod config;
mod wss_server;

fn main() {
    let runtime = tokio::runtime::Runtime::new().unwrap();

    // Create a broadcast channel to pass messages to all WSS clients.
    let (bcast_tx, _bcast_rx) = broadcast::channel(100);
    // Create a shutdown channel to signal the WSS server to close.
    let (shutdown_tx, _) = broadcast::channel(1);

    // Start the WSS server passing the shutdown channel.
    runtime.spawn(wss_server::run_wss_server(
        bcast_tx.clone(),
        shutdown_tx.subscribe(),
    ));

    runtime.block_on(async {
        let (connection_token, set_cookies) = negotiate().await.unwrap();
        let (mut write, read) = connect_wss(&connection_token, &set_cookies).await;
        supervise_stream(&mut write, read, bcast_tx.clone(), shutdown_tx.clone()).await;
    });
}

/// Negotiates with the F1 Live Timing server.
/// Returns the connection token and set cookies.
/// Returns an error if the negotiation fails.
async fn negotiate() -> Result<(String, Vec<String>), Box<dyn std::error::Error>> {
    println!("Negotiating...");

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
    println!("Negotiated");
    Ok((connection_token, set_cookies))
}

/// Connects to the F1 Live Timing server using WebSocket.
/// Returns the write and read halves of the WebSocket stream.
/// Returns an error if the connection fails.
async fn connect_wss(
    connection_token: &str,
    set_cookies: &[String],
) -> (
    impl SinkExt<Message> + Unpin,
    impl StreamExt<Item = Result<Message, Error>> + Unpin,
) {
    println!("Connecting...");
    let hub = encode(stringify!([{"name": "Streaming"}]));
    let url = format!(
        "wss://livetiming.formula1.com/signalr/connect?clientProtocol=1.5&transport=webSockets&connectionToken={}&connectionData={}",
        encode(connection_token),
        hub
    );
    let mut request = url.into_client_request().expect("Invalid WebSocket URL");
    request
        .headers_mut()
        .insert("User-Agent", "BestHTTP".parse().unwrap());
    request
        .headers_mut()
        .insert("Accept-Encoding", "gzip,identity".parse().unwrap());
    let cookie = set_cookies.join("; ");
    request
        .headers_mut()
        .insert("Cookie", cookie.parse().unwrap());

    let (ws_stream, _response) = connect_async(request).await.expect("Failed to connect");
    println!("Connected");

    let (mut write, read) = ws_stream.split();
    let message = serde_json::json!({
        "H": "Streaming",
        "M": "Subscribe",
        "A": [config::STREAM_TOPICS],
        "I": 1
    });
    write
        .send(Message::Text(Utf8Bytes::from(message.to_string())))
        .await
        .expect("Failed to send message");

    (write, read)
}

/// Supervises the WebSocket stream.
/// Broadcasts messages to the WSS clients.
/// Closes the connection on timeout or SIGINT.
async fn supervise_stream<
    W: SinkExt<Message> + Unpin,
    R: StreamExt<Item = Result<Message, Error>> + Unpin,
>(
    write: &mut W,
    mut read: R,
    bcast_tx: broadcast::Sender<String>,
    shutdown_tx: broadcast::Sender<()>,
) {
    let mut global_timeout: Option<Pin<Box<Sleep>>> = None;
    loop {
        tokio::select! {
            maybe_msg = read.next() => {
                match maybe_msg {
                    Some(Ok(msg)) => {
                        if let Message::Text(ref text) = msg {
                            let _ = bcast_tx.send(text.to_string());
                            if text.trim() == "{}" {
                                if global_timeout.is_none() {
                                    println!("Received empty message, starting global timeout.");
                                    global_timeout = Some(Box::pin(sleep(Duration::from_secs(config::STREAM_TIMEOUT))));
                                } else {
                                    println!("Received empty message (global timer running).");
                                }
                            } else {
                                println!("Received: {}", text);
                                global_timeout = None;
                            }
                        } else {
                            println!("Received non-text message: {:?}", msg);
                            global_timeout = None;
                        }
                    },
                    Some(Err(e)) => {
                        println!("Error reading from WebSocket: {}", e);
                        break;
                    },
                    None => {
                        println!("Stream ended");
                        break;
                    },
                }
            },
            _ = async {
                if let Some(timeout) = &mut global_timeout {
                    timeout.as_mut().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                println!("No data for {} seconds, closing connection.", config::STREAM_TIMEOUT);
                gracefully_close(write, "Timeout reached, closing connection.", &shutdown_tx).await;
                break;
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
async fn gracefully_close<W>(write: &mut W, reason: &str, shutdown_tx: &broadcast::Sender<()>)
where
    W: SinkExt<Message> + Unpin,
{
    println!("{}", reason);
    let _ = write.send(Message::Close(None)).await;
    // Send shutdown signal to close the WSS server.
    let _ = shutdown_tx.send(());
}

/// Waits for a termination signal.
/// SIGTERM on Unix, CTRL_BREAK on Windows.
async fn termination_signal() {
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
