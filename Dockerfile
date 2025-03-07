# Stage 1: Build the application
FROM rust:latest AS builder

# Set the working directory inside the container
WORKDIR /usr/src/app

# Copy the Cargo.toml and Cargo.lock files
COPY Cargo.toml Cargo.lock ./

# Copy the source code
COPY src ./src

# Build the application
RUN cargo build --release

# Stage 2: Create the final image
FROM debian:bookworm-slim

# Install OpenSSL
RUN apt update && apt install -y libssl3 ca-certificates

# Set the working directory inside the container
WORKDIR /usr/src/app

# Copy the compiled binary from the builder stage
COPY --from=builder /usr/src/app/target/release/rusty-mirrors ./

# Expose the WebSocket server port
EXPOSE 9000

# Set the environment variable for the WebSocket server address
ENV WSS_SERVER_ADDR=0.0.0.0:9000

# Set the command to run the application
CMD ["./rusty-mirrors"]
