#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RESET_STATE=0

if [[ "${1:-}" == "--reset" ]]; then
  RESET_STATE=1
fi

cd "$ROOT_DIR"

if [[ "$RESET_STATE" == "1" ]]; then
  docker compose -f Backend/docker-compose.yml down -v --remove-orphans
fi

docker compose -f Backend/docker-compose.yml up -d

sleep "${BOOT_WAIT:-12}"

# dotenv.config() reads each service's own cwd, so load root .env into the environment instead
if [[ -f .env ]]; then set -a; source .env; set +a; fi

export JWT_SECRET="${JWT_SECRET:-dev-secret}"
export FRONTEND_URL="${FRONTEND_URL:-http://localhost:5173}"
export KAFKAJS_NO_PARTITIONER_WARNING="${KAFKAJS_NO_PARTITIONER_WARNING:-1}"

cleanup() {
  local pids
  pids="$(jobs -pr)"
  if [[ -n "$pids" ]]; then
    kill $pids 2>/dev/null || true
  fi
}

trap cleanup EXIT INT TERM

(cd Backend/services/persistence-service && npm run dev) &
sleep 4

(cd Backend/services/matching-service && npm run dev) &
(cd "Backend/services/auth&wallet-service" && npm run dev) &
(cd Backend/services/trading-service && npm run dev) &
(cd Backend/services/stream-service && npm run dev) &
(cd Backend/services/api-gateway && npm run dev) &
(cd Backend/services/bot-service && npm run dev) &

(cd Frontend && npm run dev -- --host 0.0.0.0)
