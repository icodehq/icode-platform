#!/usr/bin/env bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# P1 end-to-end demo: Postgres -> migrate -> API -> worker -> model -> SSE
# replay -> worker crash recovery.
#
# By default it starts a temporary Postgres container and a deterministic
# OpenAI-compatible fake model. Set ICODE_DATABASE_URL to reuse an existing
# Postgres, or ICODE_MODEL_BASE_URL to use Ollama/another OpenAI-compatible
# endpoint for the happy path.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/icode-demo.XXXXXX")"

BG_PIDS=()
PG_CONTAINER=""
API_PID=""
WORKER_PID=""
FAKE_PID=""
FAKE_MODEL_URL=""
API_URL=""
DATABASE_URL=""
KEEP="${ICODE_DEMO_KEEP:-0}"
MODEL_NAME="${ICODE_MODEL_NAME:-demo-model}"

log() {
  printf '==> %s\n' "$*"
}

fail() {
  printf 'ERROR: %s\n' "$*" >&2
  exit 1
}

print_file_tail() {
  local file="$1"
  if [[ -f "$file" && -s "$file" ]]; then
    printf -- '--- %s (tail) ---\n' "$file" >&2
    tail -n 30 "$file" >&2 || true
  fi
}

cleanup() {
  local status="${1:-$?}"
  trap - EXIT INT TERM
  set +e

  local pid i any
  for pid in "${BG_PIDS[@]:-}"; do
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null
    fi
  done
  for i in $(seq 1 20); do
    any=0
    for pid in "${BG_PIDS[@]:-}"; do
      if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
        any=1
        break
      fi
    done
    if [[ "$any" -eq 0 ]]; then
      break
    fi
    sleep 0.05
  done
  for pid in "${BG_PIDS[@]:-}"; do
    if [[ -n "$pid" ]]; then
      if kill -0 "$pid" 2>/dev/null; then
        kill -9 "$pid" 2>/dev/null
      fi
      wait "$pid" 2>/dev/null
    fi
  done

  if [[ -n "$PG_CONTAINER" ]]; then
    docker rm -f "$PG_CONTAINER" >/dev/null 2>&1
  fi

  if [[ "$status" -ne 0 || "$KEEP" == "1" ]]; then
    printf 'Demo artifacts kept at: %s\n' "$TMP_DIR" >&2
    local file
    for file in api.log worker1.log worker-crash.log worker-recover.log fake.log \
      sse-live.log sse-replay.log sse-full.log sse-crash.log \
      sse-live.log.err sse-replay.log.err sse-full.log.err sse-crash.log.err; do
      print_file_tail "$TMP_DIR/$file"
    done
  else
    rm -rf "$TMP_DIR"
  fi
  exit "$status"
}
trap 'cleanup $?' EXIT
trap 'cleanup 130' INT
trap 'cleanup 143' TERM

wait_for_pattern() {
  local file="$1" pattern="$2" timeout="${3:-30}"
  local start=$SECONDS
  while true; do
    if [[ -f "$file" ]] && grep -Eq -- "$pattern" "$file" 2>/dev/null; then
      return 0
    fi
    if (( SECONDS - start >= timeout )); then
      print_file_tail "$file"
      fail "timed out waiting for '$pattern' in $file"
    fi
    sleep 0.05
  done
}

wait_for_sse() {
  local file="$1" pattern="$2" timeout="${3:-30}"
  local start=$SECONDS
  while true; do
    if [[ -f "$file" ]]; then
      if grep -q '^event: run_failed' "$file" 2>/dev/null; then
        print_file_tail "$file"
        fail "run_failed received while waiting for '$pattern'"
      fi
      if grep -Eq -- "$pattern" "$file" 2>/dev/null; then
        return 0
      fi
    fi
    if (( SECONDS - start >= timeout )); then
      print_file_tail "$file"
      print_file_tail "${file}.err"
      fail "timed out waiting for SSE '$pattern' in $file"
    fi
    sleep 0.05
  done
}

stop_pid() {
  local pid="${1:-}"
  if [[ -z "$pid" ]]; then
    return 0
  fi
  if kill -0 "$pid" 2>/dev/null; then
    kill "$pid" 2>/dev/null || true
    local i
    for i in $(seq 1 50); do
      if ! kill -0 "$pid" 2>/dev/null; then
        break
      fi
      sleep 0.05
    done
    if kill -0 "$pid" 2>/dev/null; then
      kill -9 "$pid" 2>/dev/null || true
    fi
    wait "$pid" 2>/dev/null || true
  fi
  return 0
}

start_sse() {
  local out="$1" url="$2" header="${3:-}"
  if [[ -n "$header" ]]; then
    curl -fsSN -H "$header" "$url" >"$out" 2>"${out}.err" &
  else
    curl -fsSN "$url" >"$out" 2>"${out}.err" &
  fi
  LAST_PID=$!
  BG_PIDS+=("$LAST_PID")
}

json_id() {
  local file="$1" id
  id=$(grep -m1 -o '"id":"[^"]*"' "$file" | sed 's/^"id":"//; s/"$//' || true)
  printf '%s' "$id"
}

first_sse_id() {
  local id
  id=$(grep -m1 '^id: ' "$1" | sed 's/^id: //' || true)
  printf '%s' "$id"
}

post_json() {
  local url="$1" body="$2" out="$3" expected="$4" what="$5"
  HTTP_STATUS=$(curl -sS -o "$out" -w '%{http_code}' \
    -H 'Content-Type: application/json' -d "$body" "$url") || fail "$what: curl failed"
  if [[ "$HTTP_STATUS" != "$expected" ]]; then
    local response=""
    if [[ -f "$out" ]]; then
      response=$(cat "$out")
    fi
    fail "$what: HTTP $HTTP_STATUS, want $expected; response=$response"
  fi
}

assert_count() {
  local file="$1" pattern="$2" want="$3" what="$4" got
  got=$(grep -cE -- "$pattern" "$file" || true)
  if [[ "$got" != "$want" ]]; then
    fail "$what: found $got match(es) for '$pattern', want $want in $file"
  fi
}

dump_sse() {
  local file="$1"
  printf -- '--- SSE timeline (%s) ---\n' "$file"
  grep -E '^(id|event|data):' "$file" | sed 's/^/  /' || true
}

setup_postgres() {
  if [[ -n "${ICODE_DATABASE_URL:-}" ]]; then
    DATABASE_URL="$ICODE_DATABASE_URL"
    log "Using provided PostgreSQL"
    return 0
  fi
  command -v docker >/dev/null 2>&1 || fail "docker is required when ICODE_DATABASE_URL is not set"

  local platform=""
  case "$(uname -m)" in
    x86_64|amd64) platform="linux/amd64" ;;
    aarch64|arm64) platform="linux/arm64" ;;
  esac
  platform="${ICODE_DEMO_PLATFORM:-$platform}"

  PG_CONTAINER="icode-demo-pg-$$"
  local args=(run -d --name "$PG_CONTAINER")
  if [[ -n "$platform" ]]; then
    args+=(--platform "$platform")
  fi
  args+=(
    -e POSTGRES_USER=icode
    -e POSTGRES_PASSWORD=icode
    -e POSTGRES_DB=icode_demo
    -p 127.0.0.1::5432
    postgres:16-alpine
  )
  docker "${args[@]}" >/dev/null || fail "failed to start PostgreSQL container"

  local i ready=0
  for i in $(seq 1 75); do
    if docker exec "$PG_CONTAINER" pg_isready -U icode -d icode_demo >/dev/null 2>&1; then
      ready=1
      break
    fi
    sleep 0.2
  done
  if [[ "$ready" != "1" ]]; then
    fail "PostgreSQL container did not become ready"
  fi

  local mapping port
  mapping=$(docker port "$PG_CONTAINER" 5432/tcp | head -n1)
  port="${mapping##*:}"
  if [[ -z "$port" ]]; then
    fail "could not determine PostgreSQL port"
  fi
  DATABASE_URL="postgres://icode:icode@127.0.0.1:${port}/icode_demo?sslmode=disable"
  log "Started temporary PostgreSQL on 127.0.0.1:${port}"
}

start_api() {
  ICODE_DATABASE_URL="$DATABASE_URL" \
  ICODE_HTTP_ADDR="127.0.0.1:0" \
  ICODE_LOG_FORMAT=text \
  ICODE_LOG_LEVEL=info \
  "$TMP_DIR/icoded" api >"$TMP_DIR/api.log" 2>&1 &
  API_PID=$!
  BG_PIDS+=("$API_PID")

  wait_for_pattern "$TMP_DIR/api.log" 'api server starting' 10
  local addr
  addr=$(sed -n 's/.*addr=\([^ ]*\).*/\1/p' "$TMP_DIR/api.log" | head -n1)
  if [[ -z "$addr" ]]; then
    fail "could not determine API address"
  fi
  API_URL="http://$addr"

  local i
  for i in $(seq 1 100); do
    if curl -fsS "$API_URL/healthz" >/dev/null 2>&1; then
      log "API ready at $API_URL"
      return 0
    fi
    sleep 0.05
  done
  fail "API did not become healthy"
}

start_worker() {
  local logfile="$1" node_id="$2" model_url="$3"
  ICODE_DATABASE_URL="$DATABASE_URL" \
  ICODE_NODE_ID="$node_id" \
  ICODE_WORKER_CONCURRENCY=1 \
  ICODE_LEASE_TTL=1s \
  ICODE_HEARTBEAT_INTERVAL=250ms \
  ICODE_CLAIM_POLL_INTERVAL=50ms \
  ICODE_SHUTDOWN_GRACE=1s \
  ICODE_RETRY_BASE_DELAY=200ms \
  ICODE_RETRY_MAX_DELAY=1s \
  ICODE_MODEL_PROVIDER=openai_compatible \
  ICODE_MODEL_BASE_URL="$model_url" \
  ICODE_MODEL_API_KEY="${ICODE_MODEL_API_KEY:-}" \
  ICODE_LOG_FORMAT=text \
  ICODE_LOG_LEVEL=info \
  "$TMP_DIR/icoded" worker >"$logfile" 2>&1 &
  LAST_PID=$!
  BG_PIDS+=("$LAST_PID")
  wait_for_pattern "$logfile" 'worker starting' 10
}

start_fakeopenai() {
  if [[ -n "$FAKE_MODEL_URL" ]]; then
    return 0
  fi
  log "Starting deterministic fake OpenAI-compatible model"
  "$TMP_DIR/fakeopenai" -addr 127.0.0.1:0 -delay 500ms -slow-delay 5s \
    >"$TMP_DIR/fake.log" 2>&1 &
  FAKE_PID=$!
  BG_PIDS+=("$FAKE_PID")
  wait_for_pattern "$TMP_DIR/fake.log" '^listening on http://' 10
  local base
  base=$(sed -n 's/^listening on \(http:\/\/[^ ]*\).*/\1/p' "$TMP_DIR/fake.log" | head -n1)
  if [[ -z "$base" ]]; then
    fail "could not parse fake model address"
  fi
  FAKE_MODEL_URL="$base/v1"
}

create_agent() {
  local name="$1" out="$2"
  post_json "$API_URL/v1/agents" \
    "{\"name\":\"$name\",\"config\":{\"instructions\":\"Be concise.\",\"model\":{\"provider\":\"openai_compatible\",\"model\":\"$MODEL_NAME\"},\"stop_when\":{\"max_steps\":5}}}" \
    "$out" 201 "create agent $name"
  local id
  id=$(json_id "$out")
  if [[ -z "$id" ]]; then
    fail "agent id missing in $out"
  fi
  printf '%s' "$id"
}

create_session() {
  local agent_id="$1" title="$2" out="$3"
  post_json "$API_URL/v1/sessions" \
    "{\"agent_id\":\"$agent_id\",\"title\":\"$title\"}" \
    "$out" 201 "create session $title"
  local id
  id=$(json_id "$out")
  if [[ -z "$id" ]]; then
    fail "session id missing in $out"
  fi
  printf '%s' "$id"
}

run_happy_path() {
  log "Phase 1: live SSE, disconnect, and durable replay"
  local agent_id session_id
  agent_id=$(create_agent "demo agent" "$TMP_DIR/agent.json")
  session_id=$(create_session "$agent_id" "demo session" "$TMP_DIR/session.json")

  start_sse "$TMP_DIR/sse-live.log" "$API_URL/v1/sessions/$session_id/stream"
  local live_pid=$LAST_PID
  sleep 0.2
  post_json "$API_URL/v1/sessions/$session_id/input" \
    '{"text":"hello demo"}' "$TMP_DIR/input1.json" 202 "submit input"
  wait_for_sse "$TMP_DIR/sse-live.log" '^event: agent_input' 10
  local last_id
  last_id=$(first_sse_id "$TMP_DIR/sse-live.log")
  if [[ "$last_id" != "1" ]]; then
    fail "expected first event id 1, got '$last_id'"
  fi
  stop_pid "$live_pid"
  log "Disconnected SSE after agent_input (id=$last_id)"

  start_sse "$TMP_DIR/sse-replay.log" \
    "$API_URL/v1/sessions/$session_id/stream" "Last-Event-ID: $last_id"
  local replay_pid=$LAST_PID
  wait_for_sse "$TMP_DIR/sse-replay.log" '^event: model_output' 30
  stop_pid "$replay_pid"
  assert_count "$TMP_DIR/sse-replay.log" '^event: agent_input' 0 "Last-Event-ID replay agent_input"
  assert_count "$TMP_DIR/sse-replay.log" '^event: model_output' 1 "Last-Event-ID replay model_output"
  log "Reconnected with Last-Event-ID=$last_id: replayed model_output"

  start_sse "$TMP_DIR/sse-full.log" \
    "$API_URL/v1/sessions/$session_id/stream?after=0"
  local full_pid=$LAST_PID
  wait_for_sse "$TMP_DIR/sse-full.log" '^event: model_output' 10
  stop_pid "$full_pid"
  assert_count "$TMP_DIR/sse-full.log" '^event: agent_input' 1 "full replay agent_input"
  assert_count "$TMP_DIR/sse-full.log" '^event: model_output' 1 "full replay model_output"
  local events ids
  events=$(grep '^event: ' "$TMP_DIR/sse-full.log" | sed 's/^event: //' | tr '\n' ' ')
  ids=$(sed -n 's/^id: //p' "$TMP_DIR/sse-full.log" | tr '\n' ' ')
  if [[ "$events" != "agent_input model_output " ]]; then
    fail "full replay event order = '$events', want 'agent_input model_output '"
  fi
  if [[ "$ids" != "1 2 " ]]; then
    fail "full replay ids = '$ids', want '1 2 '"
  fi
  dump_sse "$TMP_DIR/sse-full.log"
  log "Phase 1 OK"
}

run_crash_phase() {
  log "Phase 2: worker SIGKILL mid-model-call and recovery"
  start_fakeopenai
  stop_pid "$WORKER_PID"
  WORKER_PID=""

  start_worker "$TMP_DIR/worker-crash.log" worker-crash "$FAKE_MODEL_URL"
  local worker_a=$LAST_PID
  WORKER_PID=$worker_a

  local agent_id session_id
  agent_id=$(create_agent "crash agent" "$TMP_DIR/crash-agent.json")
  session_id=$(create_session "$agent_id" "crash session" "$TMP_DIR/crash-session.json")

  start_sse "$TMP_DIR/sse-crash.log" "$API_URL/v1/sessions/$session_id/stream"
  local crash_sse_pid=$LAST_PID
  sleep 0.2
  post_json "$API_URL/v1/sessions/$session_id/input" \
    '{"text":"please recover [slow]"}' "$TMP_DIR/crash-input.json" 202 "submit crash input"
  wait_for_sse "$TMP_DIR/sse-crash.log" '^event: agent_input' 10
  wait_for_pattern "$TMP_DIR/fake.log" 'slow request received' 10

  log "Killing worker $worker_a with SIGKILL while the model call is in flight"
  kill -9 "$worker_a" 2>/dev/null || true
  wait "$worker_a" 2>/dev/null || true
  WORKER_PID=""

  start_worker "$TMP_DIR/worker-recover.log" worker-recover "$FAKE_MODEL_URL"
  WORKER_PID=$LAST_PID
  wait_for_sse "$TMP_DIR/sse-crash.log" '^event: model_output' 30
  stop_pid "$crash_sse_pid"

  assert_count "$TMP_DIR/sse-crash.log" '^event: agent_input' 1 "crash replay agent_input"
  assert_count "$TMP_DIR/sse-crash.log" '^event: model_output' 1 "crash recovery model_output"
  local events
  events=$(grep '^event: ' "$TMP_DIR/sse-crash.log" | sed 's/^event: //' | tr '\n' ' ')
  if [[ "$events" != "agent_input model_output " ]]; then
    fail "crash recovery event order = '$events', want 'agent_input model_output '"
  fi
  dump_sse "$TMP_DIR/sse-crash.log"
  log "Phase 2 OK"
}

main() {
  log "iCode Platform P1 demo"
  command -v curl >/dev/null 2>&1 || fail "curl is required"
  command -v go >/dev/null 2>&1 || fail "go is required"

  setup_postgres

  log "Building icoded and fakeopenai"
  (cd "$ROOT_DIR" && go build -o "$TMP_DIR/icoded" ./cmd/icoded) || fail "failed to build icoded"
  (cd "$ROOT_DIR" && go build -o "$TMP_DIR/fakeopenai" ./scripts/fakeopenai) || fail "failed to build fakeopenai"

  log "Applying migrations"
  ICODE_DATABASE_URL="$DATABASE_URL" "$TMP_DIR/icoded" migrate \
    >"$TMP_DIR/migrate.log" 2>&1 || fail "migrate failed: $(tail -n 20 "$TMP_DIR/migrate.log")"

  start_api

  local happy_model
  if [[ -n "${ICODE_MODEL_BASE_URL:-}" ]]; then
    happy_model="$ICODE_MODEL_BASE_URL"
    log "Using configured model endpoint $happy_model"
  else
    start_fakeopenai
    happy_model="$FAKE_MODEL_URL"
    log "Using deterministic fake model at $happy_model"
  fi

  start_worker "$TMP_DIR/worker1.log" worker-demo "$happy_model"
  WORKER_PID=$LAST_PID

  run_happy_path
  run_crash_phase
  log "PASS: P1 demo completed successfully"
}

main "$@"
