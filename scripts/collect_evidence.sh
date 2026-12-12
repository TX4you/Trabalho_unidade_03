#!/usr/bin/env bash
set -euo pipefail

# Coleta evidencias reais e sanitizadas (CLI, API Prefect e PostgreSQL) em docs/evidencias/artifacts/.
# Nunca fabrica dados nem expoe credenciais.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

if [[ ! -f ".env" ]]; then
  echo "[ERRO] Arquivo .env nao encontrado." >&2
  exit 1
fi

set -a
# shellcheck disable=SC1091
source ".env"
set +a

OUT_DIR="docs/evidencias/artifacts"
mkdir -p "$OUT_DIR"

COLETA_RUN_ID=""
INDENIZACAO_RUN_ID=""
FALHA_RUN_ID=""
FALHA_PARCIAL_RUN_ID=""
ALERTA_RUN_ID=""
ALERTA_INDENIZACAO_RUN_ID=""
DATA_REF=""
RUN_INVALID_KEY_TEST="false"
AUTOMATION_SETTLE_SECONDS="${AUTOMATION_SETTLE_SECONDS:-10}"

usage() {
  cat <<'EOF'
Uso: ./scripts/collect_evidence.sh [opcoes]
  --coleta-run-id UUID              ID da run Completed de coleta REAL
  --indenizacao-run-id UUID         ID da run de indenizacao disparada pela Automation (REAL)
  --falha-run-id UUID               ID da run Failed de coleta (TESTE_CHAVE_INVALIDA)
  --falha-parcial-run-id UUID       ID da run Completed de falha parcial (TESTE_FALHA_PARCIAL)
  --alerta-run-id UUID              ID da run Completed de alerta controlado (TESTE_ALERTA)
  --alerta-indenizacao-run-id UUID  ID da run de indenizacao do cenario TESTE_ALERTA
  --data YYYY-MM-DD                 Data de referencia para auditoria SQL
  --cenario-chave-invalida          Executa TESTE_CHAVE_INVALIDA com Secret Block dedicado (nao altera chave real nem schedule)
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --coleta-run-id)
      COLETA_RUN_ID="${2:?Informe --coleta-run-id}"
      shift 2
      ;;
    --indenizacao-run-id)
      INDENIZACAO_RUN_ID="${2:?Informe --indenizacao-run-id}"
      shift 2
      ;;
    --falha-run-id)
      FALHA_RUN_ID="${2:?Informe --falha-run-id}"
      shift 2
      ;;
    --falha-parcial-run-id)
      FALHA_PARCIAL_RUN_ID="${2:?Informe --falha-parcial-run-id}"
      shift 2
      ;;
    --alerta-run-id)
      ALERTA_RUN_ID="${2:?Informe --alerta-run-id}"
      shift 2
      ;;
    --alerta-indenizacao-run-id)
      ALERTA_INDENIZACAO_RUN_ID="${2:?Informe --alerta-indenizacao-run-id}"
      shift 2
      ;;
    --data)
      DATA_REF="${2:?Informe --data YYYY-MM-DD}"
      shift 2
      ;;
    --cenario-chave-invalida)
      RUN_INVALID_KEY_TEST="true"
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "[ERRO] Argumento desconhecido: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

sanitize_stream() {
  python3 -c '
import os, re, sys
text = sys.stdin.read()
for var in ("OPENWEATHER_API_KEY", "CALANGO_DB_PASSWORD", "PREFECT_DB_PASSWORD", "POSTGRES_PASSWORD", "PREFECT_SERVER_ENCRYPTION_KEY"):
    val = os.environ.get(var, "").strip()
    if len(val) >= 6:
        text = text.replace(val, "***REDACTED***")
text = re.sub(r"(?i)(appid=)[^&\s\"'\'']+", r"\1***", text)
sys.stdout.write(text)
'
}

if [[ "$RUN_INVALID_KEY_TEST" == "true" ]]; then
  echo "[CENARIO CONTROLADO] Executando TESTE_CHAVE_INVALIDA com Secret Block dedicado 'openweather-api-key-invalida'..."
  echo "[INFO] O Secret Block real 'openweather-api-key' e o agendamento regular nao sao alterados."

  RUN_OUTPUT="$(./scripts/run_coleta.sh --cenario TESTE_CHAVE_INVALIDA --watch 2>&1 || true)"
  echo "$RUN_OUTPUT" | sanitize_stream > "${OUT_DIR}/06_execucao_chave_invalida_cli.txt"

  EXTRACTED_ID="$(printf '%s\n' "$RUN_OUTPUT" | grep -Eo '[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}' | head -n1 || true)"
  if [[ -n "$EXTRACTED_ID" && -z "$FALHA_RUN_ID" ]]; then
    FALHA_RUN_ID="$EXTRACTED_ID"
    echo "[INFO] Run de falha detectada: ${FALHA_RUN_ID}"
  fi

  echo "[INFO] Aguardando ${AUTOMATION_SETTLE_SECONDS}s para consolidacao assincrona do motor de eventos do Prefect..."
  sleep "${AUTOMATION_SETTLE_SECONDS}"
fi

echo "[G01] Coletando servicos, Work Pool e workers Online..."
{
  echo "=== DOCKER COMPOSE PS ==="
  docker compose ps
  echo ""
  echo "=== PREFECT WORK POOL LS ==="
  docker compose exec -T worker-1 prefect work-pool ls
  echo ""
  echo "=== PREFECT WORK POOL INSPECT ==="
  docker compose exec -T worker-1 prefect work-pool inspect "${WORK_POOL_NAME:-calango-pool}"
  echo ""
  echo "=== PREFECT WORKERS ONLINE (API PREFECT) ==="
  docker compose exec -T worker-1 python -c "
import asyncio, json
from prefect.client.orchestration import get_client
async def main():
    async with get_client() as client:
        workers = await client.read_workers_for_work_pool('${WORK_POOL_NAME:-calango-pool}')
        print(json.dumps([
            {
                'name': w.name,
                'status': str(w.status),
                'last_heartbeat_time': w.last_heartbeat_time.isoformat() if w.last_heartbeat_time else None,
            }
            for w in workers
        ], indent=2, ensure_ascii=False))
asyncio.run(main())
"
} | sanitize_stream > "${OUT_DIR}/01_servicos_e_workers.txt"

echo "[G02] Coletando metadados mascarados do Secret Block..."
{
  echo "=== PREFECT BLOCK LS ==="
  docker compose exec -T worker-1 prefect block ls
  echo ""
  echo "=== SECRET BLOCK INSPECT (API PREFECT) ==="
  docker compose exec -T worker-1 python -c '
import asyncio, json
from prefect.client.orchestration import get_client
async def main():
    async with get_client() as client:
        doc = await client.read_block_document_by_name("openweather-api-key", "secret")
        print(json.dumps({
            "id": str(doc.id),
            "name": doc.name,
            "block_type": doc.block_type.slug if doc.block_type else "secret",
            "data_keys": list(doc.data.keys()),
            "masked_preview": {k: "********" for k in doc.data.keys()},
        }, indent=2, ensure_ascii=False))
asyncio.run(main())
'
} | sanitize_stream > "${OUT_DIR}/02_secret_block.txt"

echo "[G03] Coletando configuracao de agendamento e timezone..."
{
  echo "=== DEPLOYMENT COLETA (COM SCHEDULE 06:00 AMERICA/SAO_PAULO) ==="
  docker compose exec -T worker-1 prefect deployment inspect "coleta-climatica/coleta-climatica-diaria"
  echo ""
  echo "=== DEPLOYMENT INDENIZACAO (SEM SCHEDULE PROPRIO) ==="
  docker compose exec -T worker-1 prefect deployment inspect "calculo-indenizacao/calculo-indenizacao-auto"
} | sanitize_stream > "${OUT_DIR}/03_agendamento.txt"

if [[ -n "$COLETA_RUN_ID" ]]; then
  echo "[G04] Coletando estado, tasks paralelas e logs da coleta (${COLETA_RUN_ID})..."
  {
    echo "=== FLOW RUN INSPECT ==="
    docker compose exec -T worker-1 prefect flow-run inspect "$COLETA_RUN_ID"
    echo ""
    echo "=== FLOW RUN LOGS ==="
    docker compose exec -T worker-1 prefect flow-run logs "$COLETA_RUN_ID"
  } | sanitize_stream > "${OUT_DIR}/04_coleta_real_logs.txt"
fi

echo "[G05] Coletando configuracao da Automation e logs da indenizacao..."
{
  echo "=== AUTOMATION CONFIGURADA ==="
  docker compose exec -T worker-1 python -c '
import asyncio, json
from prefect.client.orchestration import get_client
async def main():
    async with get_client() as client:
        autos = await client.read_automations_by_name("disparar-indenizacao-apos-coleta")
        print(json.dumps([a.model_dump(mode="json") for a in autos], indent=2, ensure_ascii=False))
asyncio.run(main())
'
  if [[ -n "$INDENIZACAO_RUN_ID" ]]; then
    echo ""
    echo "=== FLOW RUN INDENIZACAO INSPECT (${INDENIZACAO_RUN_ID}) ==="
    docker compose exec -T worker-1 prefect flow-run inspect "$INDENIZACAO_RUN_ID"
    echo ""
    echo "=== FLOW RUN INDENIZACAO LOGS ==="
    docker compose exec -T worker-1 prefect flow-run logs "$INDENIZACAO_RUN_ID"
  fi
} | sanitize_stream > "${OUT_DIR}/05_automation_e_indenizacao.txt"

if [[ -n "$FALHA_RUN_ID" ]]; then
  echo "[G06] Coletando evidencia de coleta Failed (${FALHA_RUN_ID}) e ausencia de disparo de indenizacao..."
  {
    echo "=== FLOW RUN FALHA INSPECT ==="
    docker compose exec -T worker-1 prefect flow-run inspect "$FALHA_RUN_ID"
    echo ""
    echo "=== FLOW RUN FALHA LOGS ==="
    docker compose exec -T worker-1 prefect flow-run logs "$FALHA_RUN_ID"
    echo ""
    echo "=== VERIFICACAO PAGINADA DE AUSENCIA DE DISPARO DE INDENIZACAO (PREFECT API) ==="
    docker compose exec -T worker-1 python -c "
import asyncio, json
import prefect
from prefect.client.orchestration import get_client
from prefect.client.schemas.filters import FlowRunFilter, FlowRunFilterDeploymentId

async def main():
    async with get_client() as client:
        dep = await client.read_deployment_by_name('calculo-indenizacao/calculo-indenizacao-auto')
        matched = []
        total_inspecionadas = 0
        limit = 200
        offset = 0
        while True:
            batch = await client.read_flow_runs(
                flow_run_filter=FlowRunFilter(deployment_id=FlowRunFilterDeploymentId(any_=[dep.id])),
                limit=limit,
                offset=offset,
            )
            total_inspecionadas += len(batch)
            for r in batch:
                if str((r.parameters or {}).get('coleta_run_id', '')) == '${FALHA_RUN_ID}':
                    matched.append(str(r.id))
            if len(batch) < limit:
                break
            offset += limit
        print(json.dumps({
            'falha_coleta_run_id': '${FALHA_RUN_ID}',
            'total_runs_indenizacao_inspecionadas': total_inspecionadas,
            'indenizacoes_disparadas': matched,
            'quantidade': len(matched),
        }, indent=2))

asyncio.run(main())
"
    echo ""
    echo "=== VERIFICACAO DE AUSENCIA DE DECISOES NO POSTGRESQL ==="
    ./scripts/inspect_audit.sh --run-id "$FALHA_RUN_ID"
  } | sanitize_stream > "${OUT_DIR}/06_coleta_falha_sem_indenizacao.txt"
fi

if [[ -n "$FALHA_PARCIAL_RUN_ID" ]]; then
  echo "[CONTROLADO] Coletando logs de TESTE_FALHA_PARCIAL (${FALHA_PARCIAL_RUN_ID})..."
  {
    echo "=== FLOW RUN TESTE_FALHA_PARCIAL ==="
    docker compose exec -T worker-1 prefect flow-run inspect "$FALHA_PARCIAL_RUN_ID"
    echo ""
    docker compose exec -T worker-1 prefect flow-run logs "$FALHA_PARCIAL_RUN_ID"
    echo ""
    ./scripts/inspect_audit.sh --run-id "$FALHA_PARCIAL_RUN_ID"
  } | sanitize_stream > "${OUT_DIR}/04c_teste_falha_parcial.txt"
fi

if [[ -n "$ALERTA_RUN_ID" ]]; then
  echo "[CONTROLADO] Coletando logs de TESTE_ALERTA (${ALERTA_RUN_ID})..."
  {
    echo "=== FLOW RUN TESTE_ALERTA ==="
    docker compose exec -T worker-1 prefect flow-run inspect "$ALERTA_RUN_ID"
    echo ""
    docker compose exec -T worker-1 prefect flow-run logs "$ALERTA_RUN_ID"
    if [[ -n "$ALERTA_INDENIZACAO_RUN_ID" ]]; then
      echo ""
      echo "=== FLOW RUN INDENIZACAO TESTE_ALERTA (${ALERTA_INDENIZACAO_RUN_ID}) ==="
      docker compose exec -T worker-1 prefect flow-run inspect "$ALERTA_INDENIZACAO_RUN_ID"
      echo ""
      docker compose exec -T worker-1 prefect flow-run logs "$ALERTA_INDENIZACAO_RUN_ID"
    fi
    echo ""
    ./scripts/inspect_audit.sh --run-id "$ALERTA_RUN_ID"
  } | sanitize_stream > "${OUT_DIR}/05c_teste_alerta.txt"
fi

echo "[G07] Coletando auditoria consolidada do PostgreSQL..."
AUDIT_ARGS=()
if [[ -n "$DATA_REF" ]]; then
  AUDIT_ARGS+=(--data "$DATA_REF")
fi
./scripts/inspect_audit.sh "${AUDIT_ARGS[@]}" | sanitize_stream > "${OUT_DIR}/07_auditoria_postgres.txt"

echo "[SECURITY] Verificando ausencia de credenciais nos artefatos coletados..."
python3 -c '
import os, pathlib, sys
secret = os.environ.get("OPENWEATHER_API_KEY", "").strip()
if len(secret) < 6:
    sys.exit(0)
for path in pathlib.Path("docs/evidencias/artifacts").glob("*.txt"):
    content = path.read_text(encoding="utf-8", errors="ignore")
    if secret in content:
        print(f"[ERRO CRITICO] Credencial detectada em {path}!", file=sys.stderr)
        sys.exit(1)
print("[OK] Nenhuma credencial encontrada nos artefatos coletados.")
'

echo "[OK] Evidencias textuais salvas em ${OUT_DIR}/"

