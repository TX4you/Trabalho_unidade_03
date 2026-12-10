#!/usr/bin/env bash
set -euo pipefail

# Consultas de auditoria no banco calango_agro por data de referencia e/ou coleta_run_id.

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

DATA_REF=""
RUN_ID=""
CENARIO=""

usage() {
  cat <<'EOF'
Uso: ./scripts/inspect_audit.sh [--data YYYY-MM-DD] [--run-id UUID] [--cenario REAL|...]
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --data)
      DATA_REF="${2:?Informe --data YYYY-MM-DD}"
      shift 2
      ;;
    --run-id)
      RUN_ID="${2:?Informe --run-id UUID}"
      shift 2
      ;;
    --cenario)
      CENARIO="${2:?Informe --cenario}"
      shift 2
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

run_psql() {
  docker compose exec -T \
    -e "PGPASSWORD=${CALANGO_DB_PASSWORD}" \
    postgres \
    psql -v ON_ERROR_STOP=1 \
      -U "${CALANGO_DB_USER}" \
      -d "${CALANGO_DB_NAME:-calango_agro}" \
      -v data_ref="${DATA_REF}" \
      -v run_id="${RUN_ID}" \
      -v cenario="${CENARIO}" \
      -P pager=off
}

run_psql <<'EOSQL'
\echo '=== 1. EXECUCOES DE COLETA ==='
SELECT
    coleta_run_id,
    data_referencia,
    origem_cenario,
    status,
    total_municipios,
    total_ok,
    total_suspeitos,
    total_falhas,
    ROUND(taxa_falha * 100, 2) AS taxa_falha_pct,
    LEFT(carteira_sha256, 16) AS sha256_prefix,
    iniciado_em,
    finalizado_em
FROM execucoes_coleta
WHERE (:'data_ref' = '' OR data_referencia = :'data_ref'::date)
  AND (:'run_id' = '' OR coleta_run_id = :'run_id'::uuid)
  AND (:'cenario' = '' OR origem_cenario = :'cenario')
ORDER BY iniciado_em DESC
LIMIT 20;

\echo ''
\echo '=== 2. SNAPSHOTS DA CARTEIRA POR EXECUCAO ==='
SELECT
    cs.coleta_run_id,
    ec.data_referencia,
    ec.origem_cenario,
    COUNT(*) AS apolices_no_snapshot,
    LEFT(MIN(cs.carteira_sha256), 16) AS sha256_prefix
FROM carteira_snapshots cs
JOIN execucoes_coleta ec ON ec.coleta_run_id = cs.coleta_run_id
WHERE (:'data_ref' = '' OR ec.data_referencia = :'data_ref'::date)
  AND (:'run_id' = '' OR cs.coleta_run_id = :'run_id'::uuid)
  AND (:'cenario' = '' OR ec.origem_cenario = :'cenario')
GROUP BY cs.coleta_run_id, ec.data_referencia, ec.origem_cenario, ec.iniciado_em
ORDER BY ec.iniciado_em DESC
LIMIT 20;

\echo ''
\echo '=== 3. COLETAS POR MUNICIPIO (SUSPEITOS, FALHAS E AMOSTRA) ==='
SELECT
    cm.coleta_run_id,
    cm.data_referencia,
    cm.municipio,
    cm.uf,
    cm.status_open_meteo AS om,
    cm.status_openweather AS owm,
    cm.status_coleta,
    cm.chuva_acumulada_30d_mm AS acum_30d,
    cm.chuva_prevista_7d_mm AS prev_7d,
    cm.temp_open_meteo_c AS t_om,
    cm.temp_openweather_c AS t_owm,
    cm.diff_temp_c AS diff_t,
    LEFT(COALESCE(cm.motivo_status, ''), 80) AS motivo
FROM coletas_municipios cm
JOIN execucoes_coleta ec ON ec.coleta_run_id = cm.coleta_run_id
WHERE (:'data_ref' = '' OR cm.data_referencia = :'data_ref'::date)
  AND (:'run_id' = '' OR cm.coleta_run_id = :'run_id'::uuid)
  AND (:'cenario' = '' OR ec.origem_cenario = :'cenario')
ORDER BY ec.iniciado_em DESC, cm.status_coleta DESC, cm.municipio
LIMIT 60;

\echo ''
\echo '=== 4. EXECUCOES DE INDENIZACAO (RESUMO ATOMICO) ==='
SELECT
    ei.coleta_run_id,
    ei.indenizacao_run_id,
    ei.data_referencia,
    ec.origem_cenario,
    ei.total_apolices,
    ei.total_indenizacoes,
    ei.total_alertas,
    ei.total_conferencia_manual,
    ei.total_normais,
    ei.valor_total_indenizacao,
    ei.calculado_em
FROM execucoes_indenizacao ei
JOIN execucoes_coleta ec ON ec.coleta_run_id = ei.coleta_run_id
WHERE (:'data_ref' = '' OR ei.data_referencia = :'data_ref'::date)
  AND (:'run_id' = '' OR ei.coleta_run_id = :'run_id'::uuid)
  AND (:'cenario' = '' OR ec.origem_cenario = :'cenario')
ORDER BY ei.calculado_em DESC
LIMIT 20;

\echo ''
\echo '=== 5. DECISOES INDIVIDUAIS (INDENIZACAO, ALERTA E CONFERENCIA_MANUAL) ==='
SELECT
    di.coleta_run_id,
    di.data_referencia,
    di.apolice,
    di.municipio,
    di.cultura,
    di.limite_chuva_mm AS limite,
    di.chuva_acumulada_30d_mm AS acum_30d,
    di.chuva_prevista_7d_mm AS prev_7d,
    di.decisao,
    di.valor_indenizacao,
    LEFT(di.motivo, 80) AS motivo
FROM decisoes_indenizacao di
JOIN execucoes_coleta ec ON ec.coleta_run_id = di.coleta_run_id
WHERE (:'data_ref' = '' OR di.data_referencia = :'data_ref'::date)
  AND (:'run_id' = '' OR di.coleta_run_id = :'run_id'::uuid)
  AND (:'cenario' = '' OR ec.origem_cenario = :'cenario')
  AND di.decisao IN ('INDENIZACAO', 'ALERTA', 'CONFERENCIA_MANUAL')
ORDER BY di.calculado_em DESC, di.decisao, di.apolice
LIMIT 80;
EOSQL

