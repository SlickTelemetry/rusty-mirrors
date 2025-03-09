use crate::config;
use async_tungstenite::tokio::accept_async;
use async_tungstenite::tungstenite::protocol::Message;
use async_tungstenite::tungstenite::Utf8Bytes;
use futures_util::{SinkExt, StreamExt};
use std::env;
use std::net::SocketAddr;
use std::pin::Pin;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;

/// Runs the WebSocket server.
/// Broadcasts messages to all connected WebSocket clients.
/// Closes the server when the shutdown signal is received.
/// TODO: add tls support.
pub async fn run_wss_server(
    broadcast_tx: broadcast::Sender<String>,
    mut shutdown_rx: broadcast::Receiver<()>,
) -> tokio::io::Result<()> {
    let addr = env::var("WSS_SERVER_ADDR").unwrap_or_else(|_| config::WSS_SERVER_ADDR.to_string());
    let listener = TcpListener::bind(&addr).await?;
    log::info!("WSS server listening on: {}", addr);

    loop {
        tokio::select! {
            Ok((stream, addr)) = listener.accept() => {
                let tx = broadcast_tx.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle_connection(stream, addr, tx).await {
                        log::error!("Error handling connection from {}: {}", addr, e);
                    }
                });
            },
            _ = shutdown_rx.recv() => {
                log::info!("Shutdown signal received. Closing WSS server.");
                break;
            }
        }
    }
    Ok(())
}

/// Handles a new WebSocket connection.
/// Broadcasts messages to the WebSocket client.
/// Closes the connection when the broadcast channel is closed.
/// Returns an error if the connection fails.
async fn handle_connection(
    stream: TcpStream,
    addr: SocketAddr,
    broadcast_tx: broadcast::Sender<String>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let ws_stream = accept_async(stream).await?;
    log::debug!("New WebSocket connection: {}", addr);

    let (mut ws_writer, mut ws_reader) = ws_stream.split();
    let mut rx = broadcast_tx.subscribe();

    // Local timer for empty messages
    let mut local_timeout: Option<Pin<Box<tokio::time::Sleep>>> = None;

    loop {
        tokio::select! {
            // Listen for broadcast messages.
            result = rx.recv() => {
                let message = result?;
                if message.trim() == "{}" {
                    // Start timeout if not already started.
                    if local_timeout.is_none() {
                        log::debug!("Client {}: received empty message, starting local timeout.", addr);
                        local_timeout = Some(Box::pin(tokio::time::sleep(Duration::from_secs(config::STREAM_TIMEOUT))));
                    } else {
                        log::debug!("Client {}: received empty message (timeout already running).", addr);
                    }
                    // Forward the empty message if desired.
                    ws_writer.send(Message::Text(Utf8Bytes::from(message.clone()))).await?;
                } else {
                    // Cancel the timeout if active.
                    if local_timeout.is_some() {
                        log::debug!("Client {}: received non-empty message, canceling timeout.", addr);
                        local_timeout = None;
                    }
                    ws_writer.send(Message::Text(Utf8Bytes::from(message.clone()))).await?;
                }
            },
            // Handle local timeout expiration.
            _ = async {
                if let Some(ref mut timer) = local_timeout {
                    timer.as_mut().await;
                } else {
                    futures::future::pending::<()>().await;
                }
            } => {
                log::debug!("Client {}: local timeout expired, disconnecting due to continuous empty messages.", addr);
                ws_writer.send(Message::Close(None)).await?;
                break;
            },
            // Listen for messages coming from the client.
            client_msg = ws_reader.next() => {
                match client_msg {
                    Some(Ok(Message::Close(_))) => {
                        log::debug!("Client {} sent a close frame.", addr);
                        break;
                    },
                    Some(Ok(_)) => {
                        // Handle or ignore other client messages here.
                    },
                    Some(Err(e)) => {
                        log::error!("Error reading from client {}: {}", addr, e);
                        break;
                    },
                    None => {
                        log::debug!("Client {} disconnected.", addr);
                        break;
                    }
                }
            },
        }
    }

    log::debug!("Connection {} closed", addr);
    Ok(())
}
