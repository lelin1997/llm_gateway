#!/usr/bin/env bash
set -euo pipefail

PG_DIR="$(mktemp -d)"
REDIS_DIR="$(mktemp -d)"
PG_PORT=55432
REDIS_PORT=56379
PG_PID=""
REDIS_PID=""

cleanup() {
  if [ -n "$PG_PID" ] || [ -f "$PG_DIR/postmaster.pid" ]; then
    pg_ctl -D "$PG_DIR" -m fast stop >/dev/null 2>&1 || true
  fi
  if [ -n "$REDIS_PID" ]; then
    kill "$REDIS_PID" >/dev/null 2>&1 || true
    wait "$REDIS_PID" >/dev/null 2>&1 || true
  fi
  rm -rf "$PG_DIR" "$REDIS_DIR"
}
trap cleanup EXIT

echo "==> Starting ephemeral PostgreSQL on 127.0.0.1:${PG_PORT}..."
initdb -D "$PG_DIR" -U gwtest --auth=trust >/dev/null
pg_ctl -D "$PG_DIR" -l "$PG_DIR/pg.log" -o "-h 127.0.0.1 -p ${PG_PORT} -k ${PG_DIR}" start >/dev/null
createdb -h 127.0.0.1 -p "$PG_PORT" -U gwtest llmgw_test

echo "==> Starting ephemeral Redis on 127.0.0.1:${REDIS_PORT}..."
redis-server --bind 127.0.0.1 --port "$REDIS_PORT" --dir "$REDIS_DIR" --save "" --appendonly no --daemonize no >"$REDIS_DIR/redis.log" 2>&1 &
REDIS_PID=$!

for i in $(seq 1 30); do
  if redis-cli -h 127.0.0.1 -p "$REDIS_PORT" ping >/dev/null 2>&1; then
    break
  fi
  sleep 0.1
done
redis-cli -h 127.0.0.1 -p "$REDIS_PORT" ping

export TEST_PG_DSN="postgres://gwtest@127.0.0.1:${PG_PORT}/llmgw_test?sslmode=disable"
export TEST_REDIS_ADDR="127.0.0.1:${REDIS_PORT}"

echo "==> Running full go test -race -v -count=1 ./..."
go test -race -v -count=1 "$@" ./...
