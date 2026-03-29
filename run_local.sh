#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="${ROOT_DIR}/.env"

if [[ ! -f "${ENV_FILE}" ]]; then
  echo "Arquivo .env nao encontrado em ${ENV_FILE}"
  exit 1
fi

set -a
source "${ENV_FILE}"
set +a

: "${WORKSPACE_LOCATION:?WORKSPACE_LOCATION nao definido no .env}"
: "${JOB_NAME:?JOB_NAME nao definido no .env}"
: "${DATA_REF:?DATA_REF nao definido no .env}"
: "${TIPO_PROCESSAMENTO:?TIPO_PROCESSAMENTO nao definido no .env}"
: "${GLUE_SQL_LOCATION:?GLUE_SQL_LOCATION nao definido no .env}"
: "${AMBIENTE:?AMBIENTE nao definido no .env}"
: "${DBLOCAL:?DBLOCAL nao definido no .env}"

PYTHON_BIN="${PYTHON_BIN:-/usr/bin/python3.11}"
# PYTHON_BIN="${PYTHON_BIN:-spark-submit}"
SCRIPT_PATH="${WORKSPACE_LOCATION}/src/main.py"
export PYTHONPATH="/usr/share/aws/glue-pds:/usr/share/aws/glue-pds/PyGlue.zip:/usr/lib/spark/python:/usr/lib/spark/python/lib/py4j-0.10.9.7-src.zip:${WORKSPACE_LOCATION}/src:${PYTHONPATH:-}"

CMD=(
  "${PYTHON_BIN}" "${SCRIPT_PATH}"
  --JOB_NAME "${JOB_NAME}"
  --DATA_REF "${DATA_REF}"
  --TIPO_PROCESSAMENTO "${TIPO_PROCESSAMENTO}"
  --GLUE_SQL_LOCATION "${GLUE_SQL_LOCATION}"
  --AMBIENTE "${AMBIENTE}"
  --DBLOCAL "${DBLOCAL}"
)

if [[ -n "${TABLE_PREDICATES:-}" ]]; then
  CMD+=(--TABLE_PREDICATES "${TABLE_PREDICATES}")
fi

if [[ -n "${USAR_PREDICATE_OVERRIDE_DDB:-}" ]]; then
  CMD+=(--USAR_PREDICATE_OVERRIDE_DDB "${USAR_PREDICATE_OVERRIDE_DDB}")
fi

if [[ -n "${VERSAO_ADICIONAL_777:-}" ]]; then
  CMD+=(--versaoAdicional777 "${VERSAO_ADICIONAL_777}")
fi

echo "Executando comando local do Glue..."
printf ' %q' "${CMD[@]}"
printf '\n'

exec "${CMD[@]}"
