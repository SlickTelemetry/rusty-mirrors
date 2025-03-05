mod config;

use serde_json::Value;
use tungstenite::client::IntoClientRequest;
use tungstenite::{connect, Utf8Bytes};
use urlencoding::encode;

fn main() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (connection_token, set_cookies) = runtime.block_on(negotiate()).unwrap();

    runtime.block_on(connect_wss(&connection_token, &set_cookies));
}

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

async fn connect_wss(connection_token: &str, set_cookies: &[String]) {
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

    let (mut socket, _response) = connect(request).expect("Failed to connect");

    println!("Connected");

    let message = serde_json::json!({
        "H": "Streaming", // The hub to invoke the method on
        "M": "Subscribe", // The method to invoke
        "A": [config::STREAM_TOPICS], // The arguments to pass to the method
        "I": 1 // Client side id for the request/response
    });

    socket
        .write(tungstenite::Message::Text(Utf8Bytes::from(
            message.to_string(),
        )))
        .expect("Failed to send message");

    while let Ok(message) = socket.read() {
        println!("Received: {}", message);
    }
}
