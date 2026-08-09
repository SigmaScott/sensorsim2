#!/usr/bin/env bash
# Fetch the Tailwind v4 standalone binary (darwin-arm64) into bin/.
# Idempotent: skips when bin/tailwindcss exists and its sha256 matches the
# recorded value. Fail fast on any error.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN_DIR="$ROOT/bin"
BIN="$BIN_DIR/tailwindcss"
SHA_FILE="$BIN_DIR/tailwindcss.sha256"

VERSION="${TAILWIND_VERSION:-v4.3.3}"
URL="https://github.com/tailwindlabs/tailwindcss/releases/download/${VERSION}/tailwindcss-macos-arm64"

if [[ -x "$BIN" ]]; then
  if [[ -f "$SHA_FILE" ]]; then
    actual="$(shasum -a 256 "$BIN" | awk '{print $1}')"
    expected="$(awk '{print $1}' "$SHA_FILE")"
    if [[ "$actual" == "$expected" ]]; then
      echo "setup.sh: bin/tailwindcss present and sha256 verified — skipping download"
      exit 0
    fi
    echo "setup.sh: sha256 mismatch (got ${actual}, want ${expected}) — re-downloading" >&2
  else
    echo "setup.sh: bin/tailwindcss present (no recorded sha256) — skipping download" >&2
    exit 0
  fi
fi

mkdir -p "$BIN_DIR"
echo "setup.sh: downloading ${URL}"
curl -fL --retry 2 --retry-all-errors -o "$BIN.tmp" "$URL"
chmod +x "$BIN.tmp"
mv "$BIN.tmp" "$BIN"

shasum -a 256 "$BIN" | awk '{print $1 "  " $2}' > "$SHA_FILE"
echo "setup.sh: recorded $(cat "$SHA_FILE")"
echo "setup.sh: tailwindcss ready — v$("$BIN" --help 2>&1 | head -1 | sed 's/[^0-9.]*//g')"
