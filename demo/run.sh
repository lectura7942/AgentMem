#!/bin/sh
# Runs the AgentMem demo on a real cluster (view manager + 3 servers + 3 agents)
# and opens a replay of that run.
#   ./demo/run.sh         the short demo: normal Put, invalidation, coordinator crash, restart
#   ./demo/run.sh study   the long version with every failure mode
set -e
root=$(cd "$(dirname "$0")/.." && pwd)
if [ "$1" = "study" ]; then
  test=TestDemoStudy; out="$root/demo/study.html"
else
  test=TestDemo; out="$root/demo/demo.html"
fi
cd "$root/src"
AGENTMEM_DEMO_HTML="$out" go test ./systest -run "^$test\$" -count=1 -v
if command -v open >/dev/null 2>&1; then open "$out"; else echo "open $out in a browser"; fi
