#!/usr/bin/env bash

set -euo pipefail

# ==============================================================================
# Helpers
# ==============================================================================

log() {
  echo "[conduit-localdev] $*"
}

normalize_bool() {
  local val="${1:-0}"
  case "${val,,}" in
    1|true|yes|on) echo 1 ;;
    *) echo 0 ;;
  esac
}

# ==============================================================================
# Environment / lifecycle
# ==============================================================================

init_environment() {
  CONDUIT_DATA_DIR="${CONDUIT_DATA_DIR:-/data}"

  case "$CONDUIT_DATA_DIR" in
    /*) ;;
    *) log "CONDUIT_DATA_DIR path '$CONDUIT_DATA_DIR' must be absolute"; exit 1 ;;
  esac

  log "Env -> CONDUIT_DATA_DIR=$CONDUIT_DATA_DIR"

  REMOTE_DEBUG_BOOL="$(normalize_bool "${ENABLE_REMOTE_DEBUGGER:-${ENABLE_DLV:-1}}")"
  REMOTE_DEBUG_PORT="${REMOTE_DEBUGGER_PORT:-${DLV_PORT:-40000}}"
  REMOTE_DEBUG_WAIT_BOOL="$(normalize_bool "${WAIT_FOR_REMOTE_DEBUGGER:-0}")"

  log "Env -> REMOTE_DEBUG=$REMOTE_DEBUG_BOOL WAIT_DEBUG=$REMOTE_DEBUG_WAIT_BOOL PORT=$REMOTE_DEBUG_PORT"

  # OpenTelemetry configuration
  OTEL_ENABLED_BOOL="$(normalize_bool "${OTEL_ENABLED:-0}")"
  OTEL_ENDPOINT="${OTEL_ENDPOINT:-grafana-lgtm:4317}"
  OTEL_SERVICE_NAME="${OTEL_SERVICE_NAME:-conduit}"
  OTEL_SAMPLE_RATE_INPUT="${OTEL_SAMPLE_RATE:-100}"

  if echo "$OTEL_SAMPLE_RATE_INPUT" | grep -q '\.'; then
    OTEL_SAMPLE_RATE_PCT="$(echo "$OTEL_SAMPLE_RATE_INPUT" | awk '{printf "%d", $1 * 100}')"
  else
    OTEL_SAMPLE_RATE_PCT="$OTEL_SAMPLE_RATE_INPUT"
  fi

  OTEL_ENVIRONMENT="${OTEL_ENVIRONMENT:-development}"

  log "Env -> OTEL_ENABLED=$OTEL_ENABLED_BOOL ENDPOINT=$OTEL_ENDPOINT SERVICE=$OTEL_SERVICE_NAME"
  log "Env -> OTEL_SAMPLE_RATE=$OTEL_SAMPLE_RATE_PCT% ENVIRONMENT=$OTEL_ENVIRONMENT"

  DLV_PID=""
}

cleanup() {
  set +e
  if [ -n "${DLV_PID:-}" ] && kill -0 "${DLV_PID:-0}" 2>/dev/null; then
    log "Stopping debugger (PID $DLV_PID)"
    kill "${DLV_PID:-0}" 2>/dev/null || true
  fi
  log "Cleanup complete"
}

ensure_directories() {
  mkdir -p "$CONDUIT_DATA_DIR"
}

# ==============================================================================
# Config management
# ==============================================================================

ensure_config() {
  local config_file="$CONDUIT_DATA_DIR/conduit.yml"

  if [ -f "/etc/conduit/conduit.yml" ]; then
    log "Using config override from /etc/conduit/conduit.yml"
    cp -a /etc/conduit/conduit.yml "$config_file"
  elif [ ! -f "$config_file" ]; then
    log "Generating default conduit config"
    write_default_config "$config_file"
  else
    log "Config -> existing conduit.yml detected and left in place"
  fi
}

write_default_config() {
  cat >"$1" <<'YAML'
# Conduit LocalDev Configuration

# Configure logging level
log-level: "info"
log-file: "conduit.log"

# Configure metrics
metrics:
  mode: ON
  addr: "0.0.0.0:9999"
  prefix: "conduit"

# Configure API server (health checks, status, etc)
api:
  addr: "0.0.0.0:8080"

# Configure retry settings
retry-delay: 1s
retry-count: 5

# Pipeline configuration
# CUSTOMIZE THIS SECTION based on your needs

# Example: Import from algod
importer:
  name: algod
  config:
    # Point to your algod instance
    netaddr: "http://host.docker.internal:8080"
    token: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

# Example: No-op processor
processors:
  - name: noop
    config: {}

# Example: File exporter
exporter:
  name: file_writer
  config:
    block-dir: "/data/blocks"
YAML
}

# ==============================================================================
# Services
# ==============================================================================

start_conduit() {
  local config_file="$CONDUIT_DATA_DIR/conduit.yml"

  if [ ! -f "$config_file" ]; then
    log "ERROR: Config file not found at $config_file"
    exit 1
  fi

  # Export OTEL configuration as environment variables
  if [ "$OTEL_ENABLED_BOOL" = "1" ]; then
    export OTEL_EXPORTER_OTLP_ENDPOINT="$OTEL_ENDPOINT"
    export OTEL_SERVICE_NAME="$OTEL_SERVICE_NAME"
    export OTEL_TRACES_SAMPLER="parentbased_traceidratio"
    export OTEL_TRACES_SAMPLER_ARG="$(echo "$OTEL_SAMPLE_RATE_PCT" | awk '{print $1/100}')"
    export OTEL_RESOURCE_ATTRIBUTES="environment=$OTEL_ENVIRONMENT"
  fi

  if [ "$REMOTE_DEBUG_BOOL" != "1" ]; then
    log "Starting conduit normally (no debugger)"
    exec conduit -d "$CONDUIT_DATA_DIR"
    return
  fi

  local listen_addr="0.0.0.0:${REMOTE_DEBUG_PORT}"
  log "Starting conduit under Delve on ${listen_addr}"

  local dlv_log="$CONDUIT_DATA_DIR/dlv.log"
  rm -f "$dlv_log"

  local -a dlv_cmd=(dlv exec --listen="${listen_addr}" --headless=true --api-version=2 --accept-multiclient)

  if [ "$REMOTE_DEBUG_WAIT_BOOL" = "0" ]; then
    dlv_cmd+=(--continue)
    log "Delve will start conduit automatically"
  else
    log "Waiting for debugger attach before continuing execution"
    log "Connect with: dlv connect ${listen_addr}"
  fi

  dlv_cmd+=("$(command -v conduit)" -- -d "$CONDUIT_DATA_DIR")

  log "Starting: ${dlv_cmd[*]}"

  # Run in foreground so we can see logs
  exec "${dlv_cmd[@]}"
}

log_summary() {
  log "=== Conduit LocalDev Ready ==="
  log "  data dir:  $CONDUIT_DATA_DIR"
  log "  metrics:   0.0.0.0:9999"
  log "  api:       0.0.0.0:8080"
  log "  debugger:  $( [ "$REMOTE_DEBUG_BOOL" = "1" ] && echo "enabled (port $REMOTE_DEBUG_PORT)" || echo "disabled" )"
  log "  otel:      $( [ "$OTEL_ENABLED_BOOL" = "1" ] && echo "enabled -> $OTEL_ENDPOINT" || echo "disabled" )"

  if [ "$REMOTE_DEBUG_BOOL" = "1" ] && [ "$REMOTE_DEBUG_WAIT_BOOL" = "1" ]; then
    log ""
    log "  ⚠️  Waiting for debugger to attach..."
    log "  Connect with: dlv connect localhost:$REMOTE_DEBUG_PORT"
  fi

  log "=============================="
}

# ==============================================================================
# Main
# ==============================================================================

main() {
  init_environment
  trap cleanup EXIT INT TERM

  log "Conduit LocalDev starting"
  ensure_directories
  ensure_config
  log_summary

  start_conduit
}

main "$@"
