#!/usr/bin/env bash
# Prove offline lookup through both entrypoints with networking denied on macOS.
set -euo pipefail
umask 077
id=$(jq -er .ID .lab/clear.json)
tmp=$(mktemp -d)
trap 'rmdir "$tmp"' EXIT
offline(){
  env -i HOME="$tmp" PATH="$PWD/bin:$(dirname "$(command -v kubectl)"):/usr/bin:/bin" \
    sandbox-exec -p '(version 1)(allow default)(deny network*)' "$@"
}
db="$PWD/.lab/runs.db"
offline kubectl turnaround status --offline --journal "$db" | grep "^$id " >/dev/null
for cmd in 'kubectl-turnaround' 'kubectl turnaround'; do
  read -ra command <<< "$cmd"
  offline "${command[@]}" status --offline --journal "$db" --run "$id" --json | cmp - .lab/clear.json
done
# Separately compare the saved hosts with the Lima hypervisor inventory.
env -i HOME="$tmp" LIMA_HOME="$HOME/.lima" PATH="$PATH" limactl list --json \
  m1km-cp1 m1km-cp2 m1km-cp3 m1km-worker1 m1km-worker2 |
  jq -es --slurpfile saved .lab/clear.json '
    length == 5 and all(.status == "Running") and
    ([.[] | "lima-" + .name] | sort) == ([$saved[0].Report.Plan.Nodes[].Name] | sort)'
echo "Offline discovery and exact record comparison passed for $id"
