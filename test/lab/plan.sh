#!/usr/bin/env bash
set -euo pipefail
export PATH="$PWD/bin:$PWD/.lab:$PATH"
exec kubectl turnaround plan -f .lab/inventory.yaml --evidence .lab/evidence.json \
  --restart-by "$(cat .lab/restart)" --journal .lab/runs.db --identity .lab/inspect \
  --kubeconfig .lab/reader --execution-kubeconfig .lab/reviewer "$@"
