# rusty-mirrors

Simple tool for streaming Formula 1 live timings in rust.

## Usage

```sh
cargo run
```

The websocket server will be running on `ws://127.0.0.1:9000`.

You can use tooling like insomnia or postman to connect to the websocket server and receive the live timings.

## Docker

```sh
docker build -t rusty-mirrors .
docker run -d --name rusty-mirrors -p 9000:9000 rusty-mirrors
```

The websocket server will be running on `ws://0.0.0.0:9000`.

You can use tooling like insomnia or postman to connect to the websocket server and receive the live timings.
