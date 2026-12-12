#!/usr/bin/env bash
set -euo pipefail
cd /mnt/d/divine-php
chmod +x scripts/fork-fault-soak.sh
REARM_SOAK_SECS=15 REARM_SOAK_CONC=10 ./scripts/fork-fault-soak.sh
echo "==> FORK FAULT SOAK PASSED"
