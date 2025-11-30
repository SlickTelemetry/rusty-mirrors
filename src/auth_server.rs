use axum::{Router, extract::State, http::StatusCode, response::Json, routing::post};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use directories::ProjectDirs;
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::oneshot;
use tower::ServiceBuilder;
use tower_http::cors::{Any, CorsLayer};

#[derive(Clone)]
pub struct AuthState {
    pub token_tx: Arc<tokio::sync::Mutex<Option<oneshot::Sender<String>>>>,
}

#[derive(Deserialize)]
pub struct AuthRequest {
    #[serde(rename = "loginSession")]
    pub login_session: String,
}

#[derive(Serialize)]
pub struct AuthResponse {
    pub status: String,
}

/// Gets the path to the auth data file where the subscription token is stored.
fn get_auth_data_file() -> Result<PathBuf, Box<dyn std::error::Error>> {
    let project_dirs = ProjectDirs::from("com", "slick-telemetry", "rusty-mirrors")
        .ok_or("Failed to get project directories")?;
    let data_dir = project_dirs.data_dir();

    // Ensure the directory exists
    fs::create_dir_all(data_dir)?;

    Ok(data_dir.join("f1auth.json"))
}

/// Loads the subscription token from the auth data file.
fn load_token_from_file() -> Result<Option<String>, Box<dyn std::error::Error>> {
    let auth_file = get_auth_data_file()?;

    if !auth_file.exists() {
        return Ok(None);
    }

    let content = fs::read_to_string(&auth_file)?;
    let token = content.trim();

    if token.is_empty() {
        Ok(None)
    } else {
        Ok(Some(token.to_string()))
    }
}

/// Saves the subscription token to the auth data file.
fn save_token_to_file(token: &str) -> Result<(), Box<dyn std::error::Error>> {
    let auth_file = get_auth_data_file()?;
    fs::write(&auth_file, token)?;
    log::info!("Token saved to: {}", auth_file.display());
    Ok(())
}

/// Clears the stored subscription token.
pub fn clear_auth_token() -> Result<(), Box<dyn std::error::Error>> {
    let auth_file = get_auth_data_file()?;
    if auth_file.exists() {
        fs::remove_file(&auth_file)?;
        log::info!("Token file removed");
    }
    Ok(())
}

/// Checks if a JWT token is expired by decoding it (without verification).
fn is_token_expired(token: &str) -> bool {
    // Decode without verification to check expiration
    // We only need to check the exp claim, not verify the signature
    let parts: Vec<&str> = token.split('.').collect();
    if parts.len() != 3 {
        return true; // Invalid token format
    }

    // Decode the payload (second part)
    if let Ok(decoded) = URL_SAFE_NO_PAD.decode(parts[1])
        && let Ok(payload) = serde_json::from_slice::<serde_json::Value>(&decoded)
        && let Some(exp) = payload.get("exp").and_then(|e| e.as_u64())
    {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        return exp < now;
    }

    true // If we can't decode, consider it expired
}

/// Gets the authentication token, checking .env first, then file, then auth server.
pub async fn get_auth_token() -> Result<String, Box<dyn std::error::Error>> {
    // First, try to load from environment variable (from .env file)
    // Load .env file if it exists (ignore errors if it doesn't)
    let _ = dotenvy::dotenv();

    if let Ok(token) = std::env::var("SUBSCRIPTION_TOKEN") {
        let token = token.trim();
        if !token.is_empty() {
            // Check if token is expired
            if is_token_expired(token) {
                log::warn!("Token from SUBSCRIPTION_TOKEN environment variable is expired");
                // Fall through to try file or re-authenticate
            } else {
                log::info!("Using subscription token from SUBSCRIPTION_TOKEN environment variable");
                return Ok(token.to_string());
            }
        }
    }

    // Try to load token from file
    if let Some(token) = load_token_from_file()? {
        // Check if token is expired
        if is_token_expired(&token) {
            log::info!("Stored token is expired, re-authenticating...");
            clear_auth_token()?;
        } else {
            log::info!("Using stored authentication token");
            return Ok(token);
        }
    }

    // No valid token found, need to authenticate
    log::info!("No valid token found, starting authentication...");
    let token = run_auth_server().await?;

    // Save the token for future use
    save_token_to_file(&token)?;

    Ok(token)
}

/// Runs the authentication HTTP server.
/// Waits for the browser extension to send the login session cookie.
/// Returns the subscription token when authentication is complete.
/// This is called internally by get_auth_token().
async fn run_auth_server() -> Result<String, Box<dyn std::error::Error>> {
    // Create a channel to receive the token
    let (token_tx, token_rx) = oneshot::channel();
    let token_tx = Arc::new(tokio::sync::Mutex::new(Some(token_tx)));

    let state = AuthState { token_tx };

    // Create the router
    let app = Router::new()
        .route("/auth", post(handle_auth))
        .layer(
            ServiceBuilder::new().layer(
                CorsLayer::new()
                    .allow_origin(Any)
                    .allow_methods(Any)
                    .allow_headers(Any),
            ),
        )
        .with_state(state);

    // Bind to localhost with a random port
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();

    log::info!("Auth server listening on port {}", port);

    // Open the browser automatically
    let url = format!("https://f1login.fastf1.dev?port={}", port);
    log::info!("Opening browser at: {}", url);
    if let Err(e) = open::that(&url) {
        log::warn!(
            "Failed to open browser automatically: {}. Please open manually: {}",
            e,
            url
        );
    }

    // Start the server in a background task
    let server_handle = tokio::spawn(async move { axum::serve(listener, app).await });

    // Wait for the token
    let token = token_rx.await?;

    // Give the server a moment to send the response, then shutdown
    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
    server_handle.abort();

    Ok(token)
}

async fn handle_auth(
    State(state): State<AuthState>,
    Json(payload): Json<AuthRequest>,
) -> Result<Json<AuthResponse>, StatusCode> {
    log::debug!("Received auth request");

    // URL decode the loginSession
    let decoded = urlencoding::decode(&payload.login_session).map_err(|e| {
        log::error!("Failed to URL decode loginSession: {}", e);
        StatusCode::BAD_REQUEST
    })?;

    // Parse as JSON
    let parsed: serde_json::Value = serde_json::from_str(&decoded).map_err(|e| {
        log::error!("Failed to parse loginSession JSON: {}", e);
        StatusCode::BAD_REQUEST
    })?;

    // Extract subscriptionToken
    let subscription_token = parsed
        .get("data")
        .and_then(|data| data.get("subscriptionToken"))
        .and_then(|token| token.as_str())
        .ok_or_else(|| {
            log::error!("subscriptionToken not found in loginSession data");
            StatusCode::BAD_REQUEST
        })?;

    log::info!("Successfully extracted subscription token");

    // Send the token to the waiting receiver
    let mut tx_guard = state.token_tx.lock().await;
    if let Some(tx) = tx_guard.take() {
        let _ = tx.send(subscription_token.to_string());
    }

    Ok(Json(AuthResponse {
        status: "ok".to_string(),
    }))
}
