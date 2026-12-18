#!/usr/bin/env bash
set -euo pipefail
export KUBECONFIG="$PWD/.lab/admin"
test -s "$KUBECONFIG"
curl -fsSL --retry 3 https://github.com/flannel-io/flannel/releases/download/v0.28.11/kube-flannel.yml | sed '/- --kube-subnet-mgr/a\
        - --iface=lima0
' | kubectl apply -f -
# Only a static volume is needed in this lab.
for file in rbac-csi-nfs csi-nfs-driverinfo csi-nfs-node; do
  curl -fsSL --retry 3 "https://raw.githubusercontent.com/kubernetes-csi/csi-driver-nfs/v4.13.6/deploy/$file.yaml" | kubectl apply -f -
done
kubectl wait --for=condition=Ready nodes --all --timeout=240s
kubectl rollout status -n kube-system ds/csi-nfs-node --timeout=240s
