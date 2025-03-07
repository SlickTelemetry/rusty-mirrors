use async_tungstenite::tokio::accept_async;
use async_tungstenite::tungstenite::protocol::Message;
use async_tungstenite::tungstenite::Utf8Bytes;
use futures_util::{SinkExt, StreamExt};
use std::net::SocketAddr;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;

/// Runs the WebSocket server.
pub async fn run_wss_server(
    broadcast_tx: broadcast::Sender<String>,
    mut shutdown_rx: broadcast::Receiver<()>,
) -> tokio::io::Result<()> {
    let addr = "127.0.0.1:9000";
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

    let (mut ws_writer, _ws_reader) = ws_stream.split();
    let mut rx = broadcast_tx.subscribe();

    while let Ok(message) = rx.recv().await {
        ws_writer
            .send(Message::Text(Utf8Bytes::from(message)))
            .await?;
    }

    println!("Connection {} closed", addr);
    Ok(())
}
