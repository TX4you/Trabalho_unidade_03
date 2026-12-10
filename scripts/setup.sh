#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

if [[ ! -f ".env" ]]; then
  echo "[ERRO] Arquivo .env nao encontrado na raiz do projeto." >&2
  echo "       Copie .env.example para .env e preencha as variaveis antes de continuar." >&2
  exit 1
fi

set -a
# shellcheck disable=SC1091
source ".env"
set +a

PREFECT_PORT="${PREFECT_PORT:-4200}"
WORK_POOL_NAME="${WORK_POOL_NAME:-calango-pool}"

if [[ -f "db/init/01_init_roles_and_dbs.sh" ]]; then
  chmod +x "db/init/01_init_roles_and_dbs.sh"
fi

echo "[1/5] Construindo imagem dos workers (Prefect 3.7.6)..."
docker compose build worker-1

echo "[2/5] Subindo PostgreSQL e Prefect Server..."
docker compose up -d postgres prefect-server

echo "[3/5] Aguardando healthcheck do PostgreSQL e Prefect Server..."
for service in calango-postgres calango-prefect-server; do
  attempts=0
  until [[ "$(docker inspect -f '{{.State.Health.Status}}' "$service" 2>/dev/null || echo starting)" == "healthy" ]]; do
    attempts=$((attempts + 1))
    if (( attempts > 60 )); then
      echo "[ERRO] Timeout aguardando container '$service' ficar healthy." >&2
      docker compose logs --tail=40 "$service" >&2 || true
      exit 1
    fi
    sleep 2
  done
  echo "      [OK] $service healthy."
done

echo "[4/5] Executando bootstrap idempotente (Work Pool, Secret Block, Deployments e Automation)..."
docker compose --profile bootstrap run --rm bootstrap

echo "[5/5] Subindo workers (${WORK_POOL_NAME})..."
docker compose up -d worker-1 worker-2

echo ""
echo "[OK] Ambiente inicializado."
docker compose ps
echo ""
echo "Prefect UI (somente localhost): http://127.0.0.1:${PREFECT_PORT}"

