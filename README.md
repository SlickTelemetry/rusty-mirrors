# rusty-mirrors

Simple tool for streaming Formula 1 live timings in rust.

## Usage

```sh
export RUST_LOG=debug # set RUST_LOG=debug for windows
cargo run
```

The websocket server will be running on `ws://127.0.0.1:9000`.

You can use tooling like insomnia or postman to connect to the websocket server and receive the live timings.

## Docker

```sh
docker build -t rusty-mirrors .
docker run -d --name rusty-mirrors -p 9000:9000 -e RUST_LOG=debug rusty-mirrors
```

The websocket server will be running on `ws://0.0.0.0:9000`.

You can use tooling like insomnia or postman to connect to the websocket server and receive the live timings.

## Contribute

### Install tooling

```sh
rustup component add clippy
cargo install cocogitto
cog install-hook commit-msg
```

---

TL;DR

- The project establishes a link between an external live timing service and a local WebSocket server.
- The external connection is negotiated and maintained via `live_timings.rs`, while `ws_server.rs` broadcasts the
  received data to any local clients that connect.
- The overall flow is orchestrated in the `main.rs` file, which sets up the asynchronous environment, channels for
  inter-module communication, and the shutdown mechanism for graceful termination.

Details

`src/main.rs`

- Initializes a Tokio runtime for asynchronous execution.
- Creates a broadcast channel that is used to forward live timing messages to all connected WebSocket clients.
- Sets up another broadcast channel to signal when the WebSocket server should shut down.
- Spawns the WebSocket server as an asynchronous task using the `run_ws_server` function from the WebSocket server
  module.
- In the main asynchronous block, negotiates a connection with the F1 live timing server to obtain the necessary
  connection token and cookies, then establishes a WebSocket connection to the F1 server.
- Hands off the live stream data to `supervise_stream` which manages the processing and broadcasting of messages.

`src/ws_server.rs`

- Implements the WebSocket server using `async_tungstenite` to accept incoming TCP connections and upgrade them to
  WebSocket connections.
- Listens for two types of events inside an asynchronous loop:
    - Incoming new client connections from a TCP listener bound to an address (default is `127.0.0.1:9000`;
      `0.0.0.0:9000` for docker).
    - A shutdown signal from a broadcast channel, upon which it stops accepting new connections and closes. For each
      connection, the server spawns a separate task (using `tokio::spawn`), which uses the `handle_connection` function
      to manage:
        - Sending broadcast messages (wrapped as text) to the connected client.
        - Receiving messages from the client (such as a close frame) to determine when to end the connection.
        - Implementing a per-client local timeout: each client connection maintains its own timeout for empty messages
          that is started and canceled based on the received message content. This ensures non-blocking behavior for
          both sending and receiving messages concurrently.

`src/live_timings.rs`

- Handles the communication with the Formula 1 live timing server.
- `negotiate`: Makes an HTTP GET request to negotiate a connection. It retrieves a connection token and the necessary
  cookies from the server’s response headers. This token is essential for the subsequent WebSocket connection.
- `connect_f1_livetimings`: Uses the connection token and cookies to establish a WebSocket connection to the F1 live timing server.
  The connection URL is constructed with query parameters that include the token and encoded connection data.
- `supervise_stream`: Manages the live stream by reading incoming messages from the F1 WebSocket connection, processing
  them as needed, and broadcasting these messages via the broadcast channel. The global timeout mechanism has been
  removed, so this function relies solely on system signals (such as SIGINT) for shutting down the connection.
