#!/bin/sh
# Runs the AgentMem demo on a real cluster (view manager + 3 servers + 4 agents,
# with a coordinator crash and restart), then opens a replay of that run.
set -e
root=$(cd "$(dirname "$0")/.." && pwd)
out="$root/demo/demo.html"
cd "$root/src"
AGENTMEM_DEMO_HTML="$out" go test ./systest -run '^TestDemo$' -count=1 -v
if command -v open >/dev/null 2>&1; then open "$out"; else echo "open $out in a browser"; fi
