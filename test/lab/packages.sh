#!/bin/bash
# Executed as root only inside a newly created Ubuntu Lima guest.
set -euo pipefail
[[ $(hostname) =~ ^lima-m1km-(cp[123]|worker[12]|hub)$ ]]
export DEBIAN_FRONTEND=noninteractive
if [[ $(hostname) != *hub ]]; then
  key=$(mktemp)
  curl --retry 3 -fsSL https://pkgs.k8s.io/core:/stable:/v1.35/deb/Release.key >"$key"
  gpg --show-keys --with-colons "$key" | grep 'fpr:::::::::DE15B14486CD377B9E876E1A234654DA9A296436:' >/dev/null
  gpg --batch --yes -o /etc/apt/keyrings/kubernetes.gpg --dearmor "$key"
  echo 'deb [signed-by=/etc/apt/keyrings/kubernetes.gpg] https://pkgs.k8s.io/core:/stable:/v1.35/deb/ /' >/etc/apt/sources.list.d/kubernetes.list
fi
apt-get -o Acquire::Retries=3 update -qq
if [[ $(hostname) == *hub ]]; then
  apt-get install -qq -y haproxy nfs-kernel-server
  exit
fi
apt-get install -qq -y containerd nfs-common kubelet=1.35.12-1.1 kubeadm=1.35.12-1.1 kubectl=1.35.12-1.1
printf 'br_netfilter\noverlay\n' >/etc/modules-load.d/kube.conf
modprobe br_netfilter
modprobe overlay
printf 'net.ipv4.ip_forward=1\nnet.bridge.bridge-nf-call-iptables=1\n' >/etc/sysctl.d/99-kube.conf
sysctl -p /etc/sysctl.d/99-kube.conf
mkdir -p /etc/containerd
containerd config default | sed 's/SystemdCgroup = false/SystemdCgroup = true/' >/etc/containerd/config.toml
ip=$(ip -4 -o addr show lima0 | awk '{print $4}' | cut -d/ -f1)
echo "KUBELET_EXTRA_ARGS=--node-ip=$ip" >/etc/default/kubelet
systemctl enable containerd kubelet
systemctl restart containerd
kubeadm config images pull --kubernetes-version v1.35.12
