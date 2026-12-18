#!/usr/bin/env bash
# Initialize only fresh m1km guests. Redirect bootstrap logs to a private directory.
set -euo pipefail
umask 077
ipof(){ awk -v host="$1" '$1==host {print $2}' .lab/hosts; }
remote(){ local host=$1; shift; limactl shell "m1km-$host" -- sudo -n "$@"; }
test ! -e .lab/admin
remote cp1 kubeadm init --config=/dev/stdin --skip-token-print <<CONFIG
apiVersion: kubeadm.k8s.io/v1beta4
kind: InitConfiguration
localAPIEndpoint:
  advertiseAddress: $(ipof cp1)
---
apiVersion: kubeadm.k8s.io/v1beta4
kind: ClusterConfiguration
kubernetesVersion: v1.35.12
controlPlaneEndpoint: "$(ipof hub):6443"
networking:
  podSubnet: 10.244.0.0/16
---
apiVersion: kubelet.config.k8s.io/v1beta1
kind: KubeletConfiguration
shutdownGracePeriod: 25s
shutdownGracePeriodCriticalPods: 15s
CONFIG
remote cp1 cat /etc/kubernetes/admin.conf >.lab/admin
export KUBECONFIG="$PWD/.lab/admin"
# Only the guest admin credential, never the host's default context.
join=$(remote cp1 kubeadm token create --ttl 1h --print-join-command)
cert=$(remote cp1 kubeadm init phase upload-certs --upload-certs | tail -1)
for node in cp2 cp3; do
  printf '%s --control-plane --apiserver-advertise-address=%s --certificate-key %s\n' "$join" "$(ipof "$node")" "$cert" | remote "$node" bash -se
done
for node in worker1 worker2; do printf '%s\n' "$join" | remote "$node" bash -se; done
bash test/lab/addons.sh
