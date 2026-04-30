#!/usr/bin/env bash
# Run a single Athena SQL statement and wait for it to finish.
# Reads bucket / region / workgroup from .env so nothing here is hardcoded.
#
# Usage:
#   ./infra/athena_query.sh "SELECT 1"
#   ./infra/athena_query.sh -f path/to/file.sql      # whole file = one statement
#
# Notes:
#   - Athena's StartQueryExecution accepts ONE statement at a time. To run a
#     multi-statement file, split it into single-statement files first.
#   - Query results land in s3://$S3_BUCKET/athena-results/, which we create
#     on first use if it doesn't exist.

set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "${HERE}/.." && pwd)"

set -a
# shellcheck disable=SC1090
source "${ROOT}/.env"
set +a

: "${S3_BUCKET:?S3_BUCKET must be set in .env}"
AWS_REGION="${AWS_REGION:-us-east-1}"
ATHENA_WORKGROUP="${ATHENA_WORKGROUP:-primary}"
RESULTS_LOCATION="s3://${S3_BUCKET}/athena-results/"

# Read query from -f file or first positional arg
if [[ "${1:-}" == "-f" ]]; then
    [[ -n "${2:-}" ]] || { echo "Usage: $0 -f <file.sql>" >&2; exit 2; }
    QUERY="$(cat "$2")"
else
    [[ -n "${1:-}" ]] || { echo "Usage: $0 \"<sql>\" | $0 -f <file.sql>" >&2; exit 2; }
    QUERY="$1"
fi

echo ">> Region:    ${AWS_REGION}"
echo ">> Workgroup: ${ATHENA_WORKGROUP}"
echo ">> Results:   ${RESULTS_LOCATION}"
echo ">> Query:     $(echo "${QUERY}" | head -c 120)$([ ${#QUERY} -gt 120 ] && echo '...')"

QUERY_ID="$(aws athena start-query-execution \
    --region "${AWS_REGION}" \
    --query-string "${QUERY}" \
    --work-group "${ATHENA_WORKGROUP}" \
    --result-configuration "OutputLocation=${RESULTS_LOCATION}" \
    --query QueryExecutionId --output text)"

echo ">> QueryExecutionId: ${QUERY_ID}"

# Poll until the query reaches a terminal state.
while :; do
    STATE="$(aws athena get-query-execution \
        --region "${AWS_REGION}" \
        --query-execution-id "${QUERY_ID}" \
        --query 'QueryExecution.Status.State' --output text)"
    case "${STATE}" in
        SUCCEEDED) echo ">> SUCCEEDED"; break ;;
        FAILED|CANCELLED)
            REASON="$(aws athena get-query-execution \
                --region "${AWS_REGION}" \
                --query-execution-id "${QUERY_ID}" \
                --query 'QueryExecution.Status.StateChangeReason' --output text)"
            echo ">> ${STATE}: ${REASON}" >&2
            exit 1 ;;
        *) sleep 1 ;;
    esac
done

# Print the result rows (handy for SELECT smoke tests).
aws athena get-query-results \
    --region "${AWS_REGION}" \
    --query-execution-id "${QUERY_ID}" \
    --query 'ResultSet.Rows[].Data[].VarCharValue' \
    --output table 2>/dev/null || true
