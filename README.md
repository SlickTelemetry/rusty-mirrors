# rusty-mirrors <!-- omit from toc -->

Simple tool for streaming Formula 1 live timings in rust.

Table of Contents:

- [Usage](#usage)
    - [Local](#local)
    - [Docker](#docker)
    - [Cloud server (linux)](#cloud-server-linux)
- [Contribute](#contribute)
    - [Install tooling](#install-tooling)

## Usage

### Local

```sh
export RUST_LOG=debug # set RUST_LOG=debug for windows
cargo run
```

The websocket server will be running on `ws://127.0.0.1:9000`.

You can use tooling like insomnia or postman to connect to the websocket server and receive the live timings.

### Docker

```sh
docker build -t rusty-mirrors .
docker run -d --name rusty-mirrors -p 9000:9000 -e RUST_LOG=debug rusty-mirrors
```

The websocket server will be running on `ws://0.0.0.0:9000`.

You can use tooling like insomnia or postman to connect to the websocket server and receive the live timings.

### Cloud server (linux)

1. Grab the linux release artifact
   from [Lint and Release](https://github.com/Slick-Telemetry/rusty-mirrors/actions/workflows/ci.yml) github action
2. Make it executable - `chmod +x rusty-mirrors`
3. `tmux`
4. `export RUST_LOG=info`
5. `export WS_SERVER_ADDR=0.0.0.0:9000`
6. `./rusty-mirrors > logs.txt 2>&1`
7. `Ctrl-b d` to detach from the tmux session
8. `tail -f logs.txt` if you want live logs

The websocket server will be running on `ws://<machine_public_ip>:9000`.

## Contribute

### Install tooling

```sh
rustup component add clippy
cargo install cocogitto
cog install-hook commit-msg
```
