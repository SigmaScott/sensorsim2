#!/usr/bin/env bash
# Build the Tailwind CSS bundle, then serve the sensor-simulator dashboard.
# Binds 0.0.0.0 so the app is reachable from other machines on the network
# at http://<this-machine-ip>:8000 (port overridable via PORT).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

"$ROOT/scripts/build_css.sh"
exec uv run uvicorn app.main:app --host 0.0.0.0 --port "${PORT:-8000}" --reload
