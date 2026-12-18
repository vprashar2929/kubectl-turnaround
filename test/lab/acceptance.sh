#!/usr/bin/env bash
# Lab only. Create and remove two scoped blocker fixtures. Never run on a shared cluster.
set -euo pipefail
umask 077
export KUBECONFIG="$PWD/.lab/admin"
test -s "$KUBECONFIG"
kubectl get node lima-m1km-worker1 >/dev/null
capture(){
  kubectl get nodes,deployments,cronjobs,pods -A -o json |
    jq -Sc '[.items[]|[.metadata.uid,.spec.unschedulable,.spec.replicas,.spec.suspend]]|sort'
}
find .lab/vault/artifacts -type f | sort >.lab/before-snapshots
capture >.lab/before.json
bash test/lab/blockers.sh
# Compare a new inspection with the one saved immediately after fixture cleanup.
bash test/lab/plan.sh --json >.lab/repeat.json
jq -es '.[0].Report.Digest == .[1].Report.Digest and
 (.[0].Report.Plan.Downtime==["orders/Deployment/web"]) and
 (.[0].Report.Plan.Changes|join(" ")|test("parked|paused|cordon lima-m1km-worker1")|not)' .lab/clear.json .lab/repeat.json
# Use the independent management channel to verify the machine and boot
# identities in the journal, without printing private host identifiers.
for node in cp1 cp2 cp3 worker1 worker2; do
  limactl shell "m1km-$node" -- sudo -n cat /etc/machine-id /proc/sys/kernel/random/boot_id |
    jq -Rse --arg node "lima-m1km-$node" --slurpfile saved .lab/clear.json '
      split("\n")[:2] as $ids |
      any($saved[0].Report.Plan.Nodes[]; .Name==$node and [.MachineID,.BootID]==$ids)' >/dev/null
done
kubectl get --raw /api/v1/namespaces/orders/services/orders:80/proxy/health | grep -Fx ok >/dev/null
kubectl get --raw /api/v1/namespaces/orders/services/orders:80/proxy/order | cmp - .lab/order
echo "All five host identities, application health and original order verified"
# A deliberately incorrect pin must block the plan without changing the real pins.
awk 'NR==1 {first=$1;next} NR==2 {print first,$2,$3} {print}' .lab/known_hosts >.lab/wrong_hosts
sed 's@/known_hosts"@/wrong_hosts"@' .lab/inventory.yaml >.lab/wrong.yaml
code=0
bash test/lab/plan.sh -f .lab/wrong.yaml --json >.lab/mismatch.json || code=$?
test "$code" = 2
jq -e '.Report.Digest=="" and any(.Report.Blockers[]; .Reason|contains("host key mismatch"))' .lab/mismatch.json
code=0
bash test/lab/plan.sh --execution-kubeconfig .lab/reader --json >.lab/denied.json || code=$?
test "$code" = 2
jq -e '.Report.Digest=="" and any(.Report.Blockers[]; .Reason|contains("permission"))' .lab/denied.json
capture | cmp - .lab/before.json
find .lab/vault/artifacts -type f | sort | cmp - .lab/before-snapshots
bash test/lab/offline.sh
echo "Lab checks passed"
