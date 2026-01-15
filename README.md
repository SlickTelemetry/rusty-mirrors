# rusty-mirrors <!-- omit from toc -->

Simple tool for streaming Formula 1 live timings in rust.

Table of Contents:

- [Usage](#usage)
  - [Authentication](#authentication)
  - [Local](#local)
  - [Docker](#docker)
  - [Cloud server (linux)](#cloud-server-linux)
- [Contribute](#contribute)
  - [Install tooling](#install-tooling)

## Usage

### Authentication

This tool requires an active F1TV Access/Pro/Premium subscription and authentication with your F1TV/F1 account.

**First-time setup:**

1. Install the [FastF1 Companion](https://github.com/theOehrly/fastf1-companion) browser extension
2. Run the application - it will automatically open your browser for authentication
3. Log in with your F1TV/F1 account credentials
4. The authentication token will be saved for future use

**Token Storage:**

The authentication token is automatically stored in:
- **macOS**: `~/Library/Application Support/com.slicktelemetry.rusty-mirrors/f1auth.json`
- **Linux**: `~/.local/share/rusty-mirrors/f1auth.json`
- **Windows**: `%APPDATA%\rusty-mirrors\f1auth.json`

**Using .env file (optional):**

You can also provide the token via a `.env` file in the project root:

```env
SUBSCRIPTION_TOKEN=your_jwt_token_here
```

The application checks for tokens in this order:
1. `SUBSCRIPTION_TOKEN` environment variable (from `.env` file)
2. Stored token file (from previous authentication)
3. Interactive authentication via browser (if no valid token found)

**Token expiration:**

If your stored token expires, the application will automatically prompt you to re-authenticate.

### Local

```sh
RUST_LOG=debug cargo run # Linux/MacOS
```

```pwsh
$env:RUST_LOG="debug"; cargo run # Windows
```

The websocket server will be running on `ws://127.0.0.1:9000`.

You can use tooling like insomnia or postman to connect to the websocket server and receive the live timings.

### Docker

```sh
docker build -t rusty-mirrors .
docker run -d --name rusty-mirrors -p 9000:9000 -e RUST_LOG=debug -e SUBSCRIPTION_TOKEN=your_token_here rusty-mirrors
```

The websocket server will be running on `ws://0.0.0.0:9000`.

You can use tooling like insomnia or postman to connect to the websocket server and receive the live timings.

### Cloud server (linux)

1. Grab the linux release artifact
   from [Lint and Release](https://github.com/SlickTelemetry/rusty-mirrors/actions/workflows/ci.yml) github action
2. Make it executable - `chmod +x rusty-mirrors`
3. `tmux`
4. `export RUST_LOG=info`
5. `export WS_SERVER_ADDR=0.0.0.0:9000`
6. `export SUBSCRIPTION_TOKEN=your_token_here` or create a `.env` file
7. `./rusty-mirrors > logs.txt 2>&1`
8. `Ctrl-b d` to detach from the tmux session
9. `tail -f logs.txt` if you want live logs

**Note:** For headless servers, you can either:
- Use the `SUBSCRIPTION_TOKEN` environment variable
- Copy the token file from your local machine to `~/.local/share/rusty-mirrors/f1auth.json`
- The token will be saved automatically after first authentication (if you have X11 forwarding or similar)

The websocket server will be running on `ws://<machine_public_ip>:9000`.

## Contribute

### Install tooling

```sh
rustup component add clippy
cargo install cocogitto
cog install-hook commit-msg
```
