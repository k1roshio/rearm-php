#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"
chmod +x scripts/integration-smoke.sh scripts/fork-stress.sh scripts/fork-fault-soak.sh
echo "==> PHP pcntl"
php -r 'echo "pcntl_fork=". (function_exists("pcntl_fork") ? "yes" : "no") . PHP_EOL;'
echo "==> integration-smoke"
./scripts/integration-smoke.sh
echo "==> fork-stress"
REARM_STRESS_REQUESTS=60 REARM_STRESS_CONCURRENCY=8 ./scripts/fork-stress.sh
echo "==> fork-fault-soak"
REARM_SOAK_SECS=15 REARM_SOAK_CONC=10 ./scripts/fork-fault-soak.sh
echo "==> ALL LINUX FAULT/SOAK PASSED"
