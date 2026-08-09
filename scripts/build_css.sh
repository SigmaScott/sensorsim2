#!/usr/bin/env bash
# Compile web/input.css -> web/static/app.css with the Tailwind v4 standalone
# CLI. Fail fast: non-zero exit plus a clear message on any error.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="$ROOT/bin/tailwindcss"
INPUT="$ROOT/web/input.css"
OUTPUT="$ROOT/web/static/app.css"

if [[ ! -x "$BIN" ]]; then
  echo "build_css.sh: ${BIN} not found — run scripts/setup.sh first" >&2
  exit 1
fi
if [[ ! -f "$INPUT" ]]; then
  echo "build_css.sh: input file ${INPUT} not found" >&2
  exit 1
fi

mkdir -p "$(dirname "$OUTPUT")"
"$BIN" -i "$INPUT" -o "$OUTPUT" --minify
echo "build_css.sh: wrote $(wc -c < "$OUTPUT" | tr -d ' ') bytes to ${OUTPUT}"
