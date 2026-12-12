#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"
chmod +x scripts/fork-fault-soak.sh
REARM_SOAK_SECS=15 REARM_SOAK_CONC=10 ./scripts/fork-fault-soak.sh
echo "==> FORK FAULT SOAK PASSED"
