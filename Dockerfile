# Build:  docker build -t llm-gateway .
# Run:    docker run --rm -p 50051:50051 -p 9090:9090 \
#           -e DATABASE_URL=... -e CALLER_TOKENS=app=<16+ chars> -e DEMO_MODE=1 llm-gateway
FROM rust:1-slim-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock build.rs ./
COPY proto ./proto
COPY migrations ./migrations
COPY seed ./seed
COPY src ./src
RUN cargo build --release --locked

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --no-create-home gateway
COPY --from=build /src/target/release/llm-gateway /usr/local/bin/llm-gateway
USER gateway
ENV LISTEN_HOST=0.0.0.0
EXPOSE 50051 9090
ENTRYPOINT ["/usr/local/bin/llm-gateway"]
