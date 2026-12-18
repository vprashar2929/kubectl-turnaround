#!/usr/bin/env bash
# Refresh the short-lived credentials and backup for this isolated fixture.
set -euo pipefail
umask 077
export KUBECONFIG="$PWD/.lab/admin"
test -s "$KUBECONFIG"
kubectl get node lima-m1km-cp1 >/dev/null
# This is a private, fixed-membership fixture with no GitOps or replacements.
limactl list --json m1km-cp1 m1km-cp2 m1km-cp3 m1km-worker1 m1km-worker2 |
  jq -es 'length == 5 and all(.status == "Running")' >/dev/null
if [[ ${1:-} != --credentials-only ]]; then kubectl apply -f test/lab/access.yaml; fi
for sa in reader reviewer; do
  kubectl -n orders create token "$sa" --duration=1h >".lab/$sa.token"
  kubectl config view --raw --minify -o json | jq --rawfile token ".lab/$sa.token" '
    .users=[{name:"lab",user:{token:($token|rtrimstr("\n"))}}] |
    .contexts=[{name:"m1km",context:{cluster:.clusters[0].name,user:"lab"}}] |
    ."current-context"="m1km"' >".lab/$sa"
  rm ".lab/$sa.token"
done
if [[ ${1:-} == --credentials-only ]]; then exit 0; fi
bash test/lab/vault.sh
hub=$(awk '$1=="hub"{print $2}' .lab/hosts)
cat >.lab/inventory.yaml <<YAML
version: 1
cluster: m1km
kubernetes:
  context: m1km
  apiEndpoint: https://$hub:6443
datastore: {type: stacked-etcd}
machine:
  type: ssh-systemd
  user: maintenance
  knownHostsFile: "$PWD/.lab/known_hosts"
controlPlanes:
$(awk '/^cp/ {print "  lima-m1km-"$1": "$2}' .lab/hosts)
workers:
$(awk '/^worker/ {print "  lima-m1km-"$1": "$2}' .lab/hosts)
snapshotStore: "$(cd .lab/vault/artifacts && pwd -P)"
maxDataBackupAge: 4h
workloads:
  - {namespace: orders, kind: Deployment, name: web, action: scaleToZero}
  - {namespace: orders, kind: Deployment, name: parked, action: scaleToZero}
  - {namespace: orders, kind: CronJob, name: nightly, action: suspend}
  - {namespace: orders, kind: CronJob, name: paused, action: suspend}
YAML
# Test fixture is quiescent and has only one data file.
ref=order-$(date -u +%Y%m%dT%H%M%SZ)
limactl shell m1km-hub -- sudo -n cat /srv/m1km/order >".lab/$ref"
cmp .lab/order ".lab/$ref"
jq -n --arg uid "$(kubectl get namespace kube-system -o jsonpath='{.metadata.uid}')" \
  --arg pv "$(kubectl get pv orders-data -o jsonpath='{.metadata.uid}')" --arg ref "$ref" \
  '{ClusterUID:$uid,ConsoleChecked:true,FixedMembership:true,NoExternalReconcilers:true,
    Backups:[{Claim:"orders/data",VolumeUID:$pv,Reference:$ref,Finished:(now|todate)}]}' >.lab/evidence.json
date -u -v+1d +%Y-%m-%dT%H:%M:%SZ >.lab/restart
