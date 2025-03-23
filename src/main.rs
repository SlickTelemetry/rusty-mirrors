mod config;
mod live_timings;
mod ws_server;

use env_logger;
use tokio::sync::broadcast;

fn main() {
    env_logger::init();

    let runtime = tokio::runtime::Runtime::new().unwrap();

    // Create a broadcast channel for WS clients.
    let (bcast_tx, _bcast_rx) = broadcast::channel(config::BROADCAST_CHANNEL_CAPACITY);
    // Create a shutdown channel for the WS server.
    let (shutdown_tx, _) = broadcast::channel(config::SHUTDOWN_SIGNAL_CHANNEL_CAPACITY);

    // Start the WS server.
    runtime.spawn(ws_server::run_ws_server(
        bcast_tx.clone(),
        shutdown_tx.subscribe(),
    ));

    runtime.block_on(async {
        let (connection_token, set_cookies) =
            live_timings::negotiate_f1_livetimings().await.unwrap();
        let Ok((mut write, read)) =
            live_timings::connect_with_retry(&connection_token, &set_cookies).await
        else {
            panic!("Failed to connect to WebSocket");
        };
        live_timings::supervise_stream(&mut write, read, bcast_tx.clone(), shutdown_tx.clone())
            .await;
    });
}
