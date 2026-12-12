#!/usr/bin/env bash
set -euo pipefail

# Dispara manualmente APENAS o deployment de coleta (Flow 01).
# A indenizacao (Flow 02) nunca e chamada diretamente; ela depende exclusivamente da Automation.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

CENARIO="REAL"
CSV_PATH=""
WATCH="false"

usage() {
  cat <<'EOF'
Uso: ./scripts/run_coleta.sh [--cenario REAL|TESTE_FALHA_PARCIAL|TESTE_CHAVE_INVALIDA|TESTE_ALERTA] [--csv-path CAMINHO] [--watch]
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --cenario)
      CENARIO="${2:?Informe o valor de --cenario}"
      shift 2
      ;;
    --csv-path)
      CSV_PATH="${2:?Informe o valor de --csv-path}"
      shift 2
      ;;
    --watch)
      WATCH="true"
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

case "$CENARIO" in
  REAL|TESTE_FALHA_PARCIAL|TESTE_CHAVE_INVALIDA|TESTE_ALERTA)
    ;;
  *)
    echo "[ERRO] --cenario invalido: '${CENARIO}'. Valores permitidos: REAL, TESTE_FALHA_PARCIAL, TESTE_CHAVE_INVALIDA, TESTE_ALERTA." >&2
    exit 1
    ;;
esac

CMD=(
  docker compose exec -T worker-1
  prefect deployment run "coleta-climatica/coleta-climatica-diaria"
  -p "origem_cenario=${CENARIO}"
)

if [[ -n "$CSV_PATH" ]]; then
  CMD+=(-p "csv_path=${CSV_PATH}")
fi

if [[ "$WATCH" == "true" ]]; then
  CMD+=(--watch)
fi

echo "[INFO] Disparando deployment 'coleta-climatica/coleta-climatica-diaria' (cenario=${CENARIO})..."
"${CMD[@]}"

