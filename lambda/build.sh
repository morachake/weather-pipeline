#!/usr/bin/env bash
# Build a Lambda deployment zip with the handler, cities.json, and pip dependencies.
# Usage: ./lambda/build.sh
# Output: lambda/dist/weather_extract.zip

set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DIST_DIR="${HERE}/dist"
BUILD_DIR="${DIST_DIR}/build"
ZIP_PATH="${DIST_DIR}/weather_extract.zip"

rm -rf "${BUILD_DIR}" "${ZIP_PATH}"
mkdir -p "${BUILD_DIR}"

# Install dependencies into the build dir.
# --platform / --only-binary keep us on manylinux wheels compatible with Lambda x86_64.
pip install \
    --target "${BUILD_DIR}" \
    --platform manylinux2014_x86_64 \
    --implementation cp \
    --python-version 3.12 \
    --only-binary=:all: \
    --upgrade \
    -r "${HERE}/requirements.txt"

cp "${HERE}/handler.py" "${BUILD_DIR}/handler.py"
cp "${HERE}/cities.json" "${BUILD_DIR}/cities.json"

(cd "${BUILD_DIR}" && zip -qr9 "${ZIP_PATH}" .)
rm -rf "${BUILD_DIR}"

echo "Built ${ZIP_PATH}"
