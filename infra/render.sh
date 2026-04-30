#!/usr/bin/env bash
# Render committed infra templates into local copies with real values
# substituted in. Output files are gitignored (infra/*.local.*).
#
# Substitutions (all read from .env, with optional overrides for AWS account/region):
#   weather-pipeline-yourname  ->  $S3_BUCKET
#   REGION                     ->  $AWS_REGION
#   ACCOUNT_ID                 ->  $AWS_ACCOUNT_ID  (optional; left as-is if unset)
#
# Usage:
#   ./infra/render.sh
#   AWS_ACCOUNT_ID=123456789012 ./infra/render.sh

set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "${HERE}/.." && pwd)"
ENV_FILE="${ROOT}/.env"

if [[ ! -f "${ENV_FILE}" ]]; then
    echo "ERROR: ${ENV_FILE} not found. Copy .env.example to .env first." >&2
    exit 1
fi

# Load .env without exporting random shell internals.
set -a
# shellcheck disable=SC1090
source "${ENV_FILE}"
set +a

: "${S3_BUCKET:?S3_BUCKET must be set in .env}"
AWS_REGION="${AWS_REGION:-us-east-1}"
AWS_ACCOUNT_ID="${AWS_ACCOUNT_ID:-ACCOUNT_ID}"

render() {
    local src="$1"
    local dst="$2"
    sed \
        -e "s|weather-pipeline-yourname|${S3_BUCKET}|g" \
        -e "s|:REGION:|:${AWS_REGION}:|g" \
        -e "s|:ACCOUNT_ID:|:${AWS_ACCOUNT_ID}:|g" \
        "${src}" > "${dst}"
    echo "Rendered ${dst}"
}

render "${HERE}/athena_ddl.sql"          "${HERE}/athena_ddl.local.sql"
render "${HERE}/lambda_iam_policy.json"  "${HERE}/lambda_iam_policy.local.json"
render "${HERE}/lambda_trust_policy.json" "${HERE}/lambda_trust_policy.local.json"
render "${HERE}/dbt_iam_policy.json"     "${HERE}/dbt_iam_policy.local.json"

echo
echo "Done. Use the .local.* files for actual deployment; they are gitignored."
