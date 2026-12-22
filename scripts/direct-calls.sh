#!/bin/sh
# Every place in src that calls a registry function itself, as "file count".
# A place that calls a function a workflow or an agent names asks
# approval.refusal first; the others call this module's own functions or a hook
# the host sets. A new place is added here with its reason.
# The check counts lines per file: it notices an added call, not one exchanged for another.
set -eu
cd "$(dirname -- "$0")/.."

expected=$(cat <<'LIST'
src/client.lua 1
src/node/agent/node.lua 2
src/node/cycle/cycle.lua 2
src/node/func/node.lua 1
src/node/parallel/parallel.lua 1
src/runner/orchestrator.lua 3
LIST
)
# client.lua              the orchestrator
# node/agent/node.lua     exit function (asks), checkpoint summarizer (host setting)
# node/cycle/cycle.lua    step and continue function (both ask)
# node/func/node.lua      step (asks)
# node/parallel/...       item and reduction steps (ask)
# runner/orchestrator.lua completion hook and init hook (host settings); park arm: the
#                         node's code names it, and it runs under the run's guard

actual=$(grep -rcE 'funcs\.new\(\)|funcs\.call\(' src --include='*.lua' --exclude='*_test.lua' --exclude-dir=stub |
    grep -v ':0$' | LC_ALL=C sort | tr ':' ' ')
if [ "$actual" != "$expected" ]; then
    echo "direct function calls differ from the declared list in scripts/direct-calls.sh:"
    printf '%s\n' "$actual"
    exit 1
fi
