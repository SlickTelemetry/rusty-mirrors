mod config;
mod live_timings;
mod wss_server;

use env_logger;
use tokio::sync::broadcast;

fn main() {
    env_logger::init();

    let runtime = tokio::runtime::Runtime::new().unwrap();

    // Create a broadcast channel for WSS clients.
    let (bcast_tx, _bcast_rx) = broadcast::channel(config::BROADCAST_CHANNEL_CAPACITY);
    // Create a shutdown channel for the WSS server.
    let (shutdown_tx, _) = broadcast::channel(config::SHUTDOWN_SIGNAL_CHANNEL_CAPACITY);

    // Start the WSS server.
    runtime.spawn(wss_server::run_wss_server(
        bcast_tx.clone(),
        shutdown_tx.subscribe(),
    ));

    runtime.block_on(async {
        let (connection_token, set_cookies) = live_timings::negotiate().await.unwrap();
        let (mut write, read) = live_timings::connect_wss(&connection_token, &set_cookies).await;
        live_timings::supervise_stream(&mut write, read, bcast_tx.clone(), shutdown_tx.clone())
            .await;
    });
}
