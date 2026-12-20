#!/usr/bin/env bash
# Disposable Postgres for the integration tests. Nothing here touches a
# shared database.
#
#   scripts/test-env.sh up      # start the container, write .test-env
#   source .test-env && cargo test
#   scripts/test-env.sh down    # remove the container
#
# The port is chosen by Docker (127.0.0.1, random). The container name is
# $TEST_ENV_NAME (default llm-gw-test). The tests apply the embedded
# migrations themselves.
set -euo pipefail

cd "$(dirname "$0")/.."

NAME=${TEST_ENV_NAME:-llm-gw-test}
PG_IMAGE=${PG_IMAGE:-postgres:16-alpine}
ENV_FILE=.test-env

down() {
  docker rm -f "$NAME" >/dev/null 2>&1 || true
  rm -f "$ENV_FILE"
}

up() {
  down
  local password
  password=$(openssl rand -hex 16)
  docker run -d --name "$NAME" \
    -e POSTGRES_PASSWORD="$password" -e POSTGRES_DB=gateway \
    -p 127.0.0.1::5432 \
    --tmpfs /var/lib/postgresql/data \
    "$PG_IMAGE" -c fsync=off -c max_connections=200 >/dev/null
  local port
  port=$(docker port "$NAME" 5432/tcp | head -n1 | sed 's/.*://')
  for _ in $(seq 1 60); do
    if docker exec "$NAME" pg_isready -U postgres -d gateway >/dev/null 2>&1; then
      break
    fi
    sleep 1
  done
  docker exec "$NAME" pg_isready -U postgres -d gateway >/dev/null
  umask 077
  cat >"$ENV_FILE" <<ENV
export TEST_DATABASE_URL=postgres://postgres:$password@127.0.0.1:$port/gateway
ENV
  echo "ready: $NAME on 127.0.0.1:$port (source $ENV_FILE)"
}

case "${1:-}" in
  up) up ;;
  down) down ;;
  *) echo "usage: $0 up|down" >&2; exit 2 ;;
esac
