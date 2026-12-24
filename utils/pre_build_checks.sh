#!/usr/bin/env bash
set -euo pipefail

# run from the repo root, wherever the script is called from
cd "$(dirname "${BASH_SOURCE[0]}")/.."

uv sync --locked
uv run ruff check .
uv run python -m pytest -q

docker build --platform linux/amd64 -t ingest:local .

# the Dockerfile copies files one by one, so check the image can load Dagster
docker run --rm --platform linux/amd64 -e DAGSTER_HOME=/tmp ingest:local \
  dagster definitions validate -m definitions

echo "All checks passed"

# CI only sees what you've committed
git status --short