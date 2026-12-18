#!/usr/bin/env bash
# Recreate just the lab CNI Pod on the cordoned worker with no application pods.
set -euo pipefail
export KUBECONFIG="$PWD/.lab/admin"
test "$(kubectl get node lima-m1km-worker1 -o jsonpath='{.spec.unschedulable}')" = true
pod(){ kubectl -n kube-flannel get pods --field-selector spec.nodeName=lima-m1km-worker1 -o json; }
before=$(pod | jq -er 'select(.items|length==1)|.items[0].metadata.name')
uid=$(pod | jq -er '.items[0].metadata.uid')
kubectl create --raw "/api/v1/namespaces/kube-flannel/pods/$before/eviction" -f - <<JSON
{"apiVersion":"policy/v1","kind":"Eviction","metadata":{"name":"$before","namespace":"kube-flannel"},"deleteOptions":{"preconditions":{"uid":"$uid"}}}
JSON
for _ in {1..60}; do
  if pod | jq -e --arg uid "$uid" '.items[]|select(.metadata.uid!=$uid)|.status.conditions[]|select(.type=="Ready" and .status=="True")' >/dev/null; then
    echo 'Replacement CNI pod ready while worker cordoned'
    exit 0
  fi
  sleep 2
done
exit 1
