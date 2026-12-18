#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
FBS_DIR="${1:-${FBS_DIR:-$ROOT/../mediasoup/worker/fbs}}"
OUT_DIR="$ROOT/internal"

if ! command -v flatc >/dev/null 2>&1; then
  echo "error: flatc not found in PATH" >&2
  exit 1
fi

if [[ ! -d "$FBS_DIR" ]]; then
  echo "error: flatbuffers schema directory not found: $FBS_DIR" >&2
  exit 1
fi

# The generated code targets the worker schema whose RtpParameters.Value union
# contains Boolean and Integer32Array. Refuse to overwrite internal/FBS with an
# older schema (for example a stale ../mediasoup checkout), which would break
# compilation and mismatch the worker binary's union numbering.
if ! grep -q 'Boolean' "$FBS_DIR/rtpParameters.fbs"; then
  echo "error: schema in $FBS_DIR is missing RtpParameters.Value.Boolean; use the schema matching your mediasoup-worker" >&2
  exit 1
fi

MODULE="$(awk '/^module /{print $2; exit}' "$ROOT/go.mod")"

flatc -g \
  -o "$OUT_DIR/" \
  -I "$FBS_DIR" \
  --go-module-name "$MODULE/internal" \
  --gen-object-api \
  "$FBS_DIR"/*.fbs

gofmt -w "$OUT_DIR/FBS"
