#!/usr/bin/env bash
set -euo pipefail
umask 077
mkdir -p .lab
for n in cp1 cp2 cp3 worker1 worker2 hub; do
  echo "$n $(limactl shell m1km-$n -- ip -4 -o addr show lima0 | awk '{print $4}' | cut -d/ -f1)"
done > .lab/hosts
ipof(){ awk -v host="$1" '$1==host {print $2}' .lab/hosts; }
hub=$(ipof hub)
limactl shell m1km-hub -- sudo -n bash -se <<SCRIPT
test "\$(hostname)" = lima-m1km-hub
mkdir -p /srv/m1km /etc/exports.d
chown nobody:nogroup /srv/m1km
echo '/srv/m1km $(ipof worker1)(rw,sync,root_squash,no_subtree_check) $(ipof worker2)(rw,sync,root_squash,no_subtree_check)' >/etc/exports.d/m1km.exports
exportfs -ra
cat >/etc/haproxy/haproxy.cfg <<CONFIG
global
  user haproxy
  group haproxy
defaults
  mode tcp
  timeout connect 3s
  timeout client 5m
  timeout server 5m
listen kube
  bind $hub:6443
  server cp1 $(ipof cp1):6443 check
  server cp2 $(ipof cp2):6443 check
  server cp3 $(ipof cp3):6443 check
CONFIG
systemctl restart haproxy
SCRIPT
