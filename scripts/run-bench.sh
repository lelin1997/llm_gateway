#!/usr/bin/env bash
set -euo pipefail

PG_DIR="$(mktemp -d)"
REDIS_DIR="$(mktemp -d)"
PG_PORT=55434
REDIS_PORT=56381
REDIS_PID=""

cleanup() {
  pg_ctl -D "$PG_DIR" -m fast stop >/dev/null 2>&1 || true
  [ -n "$REDIS_PID" ] && kill "$REDIS_PID" >/dev/null 2>&1 || true
  rm -rf "$PG_DIR" "$REDIS_DIR"
}
trap cleanup EXIT

initdb -D "$PG_DIR" -U gwtest --auth=trust >/dev/null
pg_ctl -D "$PG_DIR" -l "$PG_DIR/pg.log" -o "-h 127.0.0.1 -p ${PG_PORT} -k ${PG_DIR}" start >/dev/null
createdb -h 127.0.0.1 -p "$PG_PORT" -U gwtest llmgw_bench
redis-server --bind 127.0.0.1 --port "$REDIS_PORT" --dir "$REDIS_DIR" --save "" --appendonly no --daemonize no >"$REDIS_DIR/redis.log" 2>&1 &
REDIS_PID=$!

for i in $(seq 1 30); do
  if redis-cli -h 127.0.0.1 -p "$REDIS_PORT" ping >/dev/null 2>&1; then
    break
  fi
  sleep 0.1
done

export TEST_PG_DSN="postgres://gwtest@127.0.0.1:${PG_PORT}/llmgw_bench?sslmode=disable"
export TEST_REDIS_ADDR="127.0.0.1:${REDIS_PORT}"

mkdir -p docs/evidence
go run ./cmd/bench -json-reqs 3000 -json-conc 32 -sse-streams 200 -sse-sec 10 | tee docs/evidence/m4-bench-raw.txt
