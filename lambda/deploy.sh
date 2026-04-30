#!/usr/bin/env bash
# Build + deploy the Lambda extraction function.
#
# Prerequisites (one-time, see README):
#   - AWS CLI configured (aws configure)
#   - Lambda function `weather-extract` already created with an execution role
#     that has S3 + Glue + CloudWatch Logs permissions.
#   - EventBridge rule `weather-extract-hourly` scheduling the function hourly.
#
# Env vars expected by the deployed function (set via `aws lambda update-function-configuration`):
#   - OPENWEATHER_API_KEY
#   - S3_BUCKET
#   - GLUE_DATABASE   (default: weather_db)
#   - GLUE_TABLE      (default: weather_raw)
#   - REGISTER_PARTITIONS (default: true)

set -euo pipefail

FUNCTION_NAME="${LAMBDA_FUNCTION_NAME:-weather-extract}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ZIP_PATH="${HERE}/dist/weather_extract.zip"

"${HERE}/build.sh"

aws lambda update-function-code \
    --function-name "${FUNCTION_NAME}" \
    --zip-file "fileb://${ZIP_PATH}" \
    --no-cli-pager

echo "Deployed ${ZIP_PATH} to Lambda function ${FUNCTION_NAME}"
