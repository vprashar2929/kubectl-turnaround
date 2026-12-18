#!/usr/bin/env bash
set -euo pipefail
umask 077
export KUBECONFIG="$PWD/.lab/admin"
test -s "$KUBECONFIG"
kubectl get node lima-m1km-cp1 >/dev/null
kubectl cordon lima-m1km-worker1
sed "s/LAB_HUB/$(awk '$1=="hub"{print $2}' .lab/hosts)/g" test/lab/fixture.yaml | kubectl apply -f -
kubectl rollout status -n orders deploy/web --timeout=180s
id=$(openssl rand -hex 16)
echo "$id" >.lab/order
kubectl -n orders exec -i deployment/web -- sh -c 'cat >/data/order' <.lab/order
for _ in {1..12}; do
  if kubectl get --raw /api/v1/namespaces/orders/services/orders:80/proxy/order | cmp - .lab/order; then exit 0; fi
  sleep 1
done
exit 1
