use rusty_mirrors::{auth_server, config, live_timings, ws_server};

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
        // Get authentication token (loads from file if available and valid, or runs auth server)
        let subscription_token = match auth_server::get_auth_token().await {
            Ok(token) => {
                log::info!("Authentication token obtained successfully!");
                token
            }
            Err(e) => {
                log::error!("Failed to get authentication token: {}", e);
                panic!("Failed to authenticate: {}", e);
            }
        };

        // Get AWSALBCORS cookie needed for connection
        let awsalb_cors = match live_timings::get_awsalb_cors_cookie().await {
            Ok(cookie) => cookie,
            Err(e) => {
                log::error!("Failed to get AWSALBCORS cookie: {}", e);
                panic!("Failed to get AWSALBCORS cookie: {}", e);
            }
        };

        // Connect directly to SignalR Core WebSocket (negotiation happens during handshake)
        let Ok((mut write, read)) =
            live_timings::connect_with_retry(&awsalb_cors, &subscription_token).await
        else {
            panic!("Failed to connect to WebSocket");
        };
        live_timings::supervise_stream(&mut write, read, bcast_tx.clone(), shutdown_tx.clone())
            .await;
    });
}
