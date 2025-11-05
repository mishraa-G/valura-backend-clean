#!/usr/bin/env bash
# run_and_export.sh
# Usage: ./run_and_export.sh [--vus N] [--duration 30s] [--script k6_test.js]
# Default: 50 VUs, 30s, script in same folder named k6_test.js

set -euo pipefail

# Defaults
VUS=50
DURATION=30s
SCRIPT="k6_test.js"
OUT_DIR="$(dirname "$0")"
SUMMARY_FILE="$OUT_DIR/summary.json"
FULL_JSON="$OUT_DIR/results_full.json"

# Parse args
while [[ $# -gt 0 ]]; do
  case "$1" in
    --vus)
      VUS="$2"; shift 2;;
    --duration)
      DURATION="$2"; shift 2;;
    --script)
      SCRIPT="$2"; shift 2;;
    --out)
      SUMMARY_FILE="$2"; shift 2;;
    --full-json)
      FULL_JSON="$2"; shift 2;;
    -h|--help)
      echo "Usage: $0 [--vus N] [--duration 30s] [--script k6_test.js] [--out summary.json]"; exit 0;;
    *)
      echo "Unknown arg: $1"; exit 1;;
  esac
done

echo "Running k6 with ${VUS} VUs for ${DURATION} using script ${SCRIPT}"

# If k6 is installed locally, use it; otherwise fall back to Docker
if command -v k6 >/dev/null 2>&1; then
  echo "Using local k6"
  k6 run --vus "$VUS" --duration "$DURATION" --summary-export="$SUMMARY_FILE" "$SCRIPT"
else
  echo "Local k6 not found, trying Docker (loadimpact/k6)"
  # Run with Docker, mounting current directory
  # Note: this assumes Docker is installed and running
  docker run --rm -v "$(pwd)":/scripts -w /scripts loadimpact/k6 run --vus "$VUS" --duration "$DURATION" --summary-export="/scripts/$(basename "$SUMMARY_FILE")" "/scripts/$(basename "$SCRIPT")"
fi

# Optionally produce a full JSON of samples (commented out by default because large)
# If you want full sample JSON uncomment or pass FULL_JSON env
if [ -n "${FULL_JSON:-}" ]; then
  echo "(Optional) Producing full results JSON to $FULL_JSON"
  if command -v k6 >/dev/null 2>&1; then
    k6 run --out json="$FULL_JSON" "$SCRIPT"
  else
    docker run --rm -v "$(pwd)":/scripts -w /scripts loadimpact/k6 run --out json="/scripts/$(basename "$FULL_JSON")" "/scripts/$(basename "$SCRIPT")"
  fi
fi

# Print a friendly message and call the summary printer if present
if [ -f "$OUT_DIR/print_k6_summary.py" ]; then
  echo "\n===== k6 summary =====" 
  python3 "$OUT_DIR/print_k6_summary.py" "$SUMMARY_FILE" || echo "Failed to print summary (check python3 or summary file)"
else
  echo "Summary exported to $SUMMARY_FILE"
fi
