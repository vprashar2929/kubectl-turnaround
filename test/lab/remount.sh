#!/usr/bin/env bash
# Lab-only, independent storage check. Run outside a rehearsal.
set -euo pipefail
export KUBECONFIG="$PWD/.lab/admin"
test -s "$KUBECONFIG" && test -s .lab/order || exit 1
kubectl get node lima-m1km-worker2 >/dev/null
mounts(){
  limactl shell m1km-worker2 -- sudo -n cat /proc/1/mountinfo | awk '/\/srv\/m1km/{n++} END{print n+0}'
}
test "$(mounts)" -gt 0
restore_writer(){ kubectl -n orders scale deployment/web --replicas=1; }
trap restore_writer EXIT
kubectl -n orders scale deployment/web --replicas=0
kubectl -n orders wait --for=delete pod -l app=orders --timeout=120s
for _ in {1..60}; do
  if [[ "$(mounts)" == 0 ]]; then break; fi
  sleep 1
done
test "$(mounts)" = 0
echo "Writer exited and export unmounted"
restore_writer
trap - EXIT
kubectl -n orders rollout status deployment/web --timeout=120s
test "$(mounts)" -gt 0
for _ in {1..12}; do
  if kubectl get --raw /api/v1/namespaces/orders/services/orders:80/proxy/order | cmp - .lab/order; then
    echo "Remount and order readback passed"
    exit 0
  fi
  sleep 1
done
exit 1
