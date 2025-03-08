use crate::config;
use async_tungstenite::tokio::accept_async;
use async_tungstenite::tungstenite::Utf8Bytes;
use async_tungstenite::tungstenite::protocol::Message;
use futures_util::{SinkExt, StreamExt};
use std::env;
use std::net::SocketAddr;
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
    println!("WSS server listening on: {}", addr);

    loop {
        tokio::select! {
            Ok((stream, addr)) = listener.accept() => {
                let tx = broadcast_tx.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle_connection(stream, addr, tx).await {
                        println!("Error handling connection from {}: {}", addr, e);
                    }
                });
            },
            _ = shutdown_rx.recv() => {
                println!("Shutdown signal received. Closing WSS server.");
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
    println!("New WebSocket connection: {}", addr);

    // Split into writer and reader.
    let (mut ws_writer, mut ws_reader) = ws_stream.split();
    let mut rx = broadcast_tx.subscribe();

    loop {
        tokio::select! {
            // Listen for broadcast messages to send.
            msg = rx.recv() => {
                let message = msg?;
                ws_writer.send(Message::Text(Utf8Bytes::from(message))).await?;
            },
            // Listen for a close or any message from the client.
            client_msg = ws_reader.next() => {
                match client_msg {
                    Some(Ok(Message::Close(_))) => {
                        println!("Client {} sent a close frame.", addr);
                        break;
                    },
                    Some(Ok(_)) => {
                        // Optionally log or ignore other client messages.
                    },
                    Some(Err(e)) => {
                        println!("Error reading from client {}: {}", addr, e);
                        break;
                    },
                    None => {
                        println!("Client {} disconnected.", addr);
                        break;
                    }
                }
            },
        }
    }

    println!("Connection {} closed", addr);
    Ok(())
}
