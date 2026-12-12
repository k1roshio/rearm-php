#!/usr/bin/env bash
pkill -f 'scripts/_run-linux-fi.sh' 2>/dev/null || true
pkill -f 'scripts/fork-fault-soak.sh' 2>/dev/null || true
pkill -f 'target/debug/rearm-server' 2>/dev/null || true
sleep 1
pkill -9 -f 'rearm-server' 2>/dev/null || true
echo cleaned
