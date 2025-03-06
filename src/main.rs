mod config;

use async_tungstenite::async_std::connect_async;
use async_tungstenite::tungstenite::client::IntoClientRequest;
use async_tungstenite::tungstenite::{Error as WsError, Message, Utf8Bytes};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::pin::Pin;
use tokio::signal::unix::{signal as unix_signal, SignalKind};
use tokio::time::{sleep, Duration, Sleep};
use urlencoding::encode;

/// Main function that negotiates with the server, connects to the WebSocket,
/// and supervises the stream.
/// It is wrapped in a tokio runtime to allow async functions.
/// It is blocking and waits for the runtime to finish.
fn main() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (connection_token, set_cookies) = runtime.block_on(negotiate()).unwrap();
    let (mut write, read) = runtime.block_on(connect_wss(&connection_token, &set_cookies));
    runtime.block_on(supervise_stream(&mut write, read));
}

/// Negotiates with the server to get the connection token and cookies.
/// Returns the connection token and cookies as a tuple.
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

/// Connects to the WebSocket, sends the subscribe message, splits the stream,
/// and returns the writer and reader halves.
async fn connect_wss(
    connection_token: &str,
    set_cookies: &[String],
) -> (
    impl SinkExt<Message> + Unpin,
    impl StreamExt<Item = Result<Message, async_tungstenite::tungstenite::Error>> + Unpin,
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
        "H": "Streaming",  // The hub to invoke the method on
        "M": "Subscribe",  // The method to invoke
        "A": [config::STREAM_TOPICS], // The arguments to pass to the method
        "I": 1             // Client side id for the request/response
    });

    write
        .send(Message::Text(Utf8Bytes::from(message.to_string())))
        .await
        .expect("Failed to send message");

    (write, read)
}

/// Supervises the stream. When a message with "{}" is detected, it starts a global timeout
/// of config::STREAM_TIMEOUT seconds that is not reset by additional empty messages.
/// The supervision loop prints received messages and closes the stream if the timeout is reached.
async fn supervise_stream<
    W: SinkExt<Message> + Unpin,
    R: StreamExt<Item = Result<Message, WsError>> + Unpin,
>(
    write: &mut W,
    mut read: R,
) {
    let mut global_timeout: Option<Pin<Box<Sleep>>> = None;
    let mut sigterm_stream =
        unix_signal(SignalKind::terminate()).expect("Failed to set up SIGTERM handler");

    loop {
        tokio::select! {
            maybe_msg = read.next() => {
                match maybe_msg {
                    Some(Ok(msg)) => match msg {
                        Message::Text(ref text) => {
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
                        },
                        other => {
                            println!("Received non-text message: {:?}", other);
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
                gracefully_close(write, "Timeout reached, closing connection.").await;
                break;
            },
            _ = tokio::signal::ctrl_c() => {
                gracefully_close(write, "Received SIGINT, closing connection.").await;
                break;
            },
            _ = sigterm_stream.recv() => {
                gracefully_close(write, "Received SIGTERM, closing connection.").await;
                break;
            },
        }
    }
}

/// Gracefully closes the WebSocket connection by sending a close message.
async fn gracefully_close<W>(write: &mut W, reason: &str)
where
    W: SinkExt<Message> + Unpin,
{
    println!("{}", reason);
    let _ = write.send(Message::Close(None)).await;
}
