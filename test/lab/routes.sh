#!/usr/bin/env bash
# macOS may isolate VZ NAT peers at layer 2. Route via their existing guest gateway.
set -eu
while read -r guest addr; do
  gw=$(limactl shell "m1km-$guest" -- ip route show default dev lima0 </dev/null | awk 'NR==1{print $3}')
  {
    echo '[Unit]'
    echo 'After=network-online.target'
    echo 'Wants=network-online.target'
    echo '[Service]'
    echo 'Type=oneshot'
    echo 'RemainAfterExit=yes'
    awk -v self="$addr" -v gw="$gw" '$2!=self{print "ExecStart=/usr/sbin/ip route replace "$2"/32 via "gw" dev lima0"}' .lab/hosts
    echo '[Install]'
    echo 'WantedBy=multi-user.target'
  } | limactl shell "m1km-$guest" -- sudo -n sh -c 'cat >/etc/systemd/system/lab-routes.service && systemctl daemon-reload && systemctl enable --now lab-routes'
done < <(cat .lab/hosts)
