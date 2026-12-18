#!/usr/bin/env bash
set -euo pipefail
umask 077
cd .lab
for file in etcd-v3.6.6-linux-arm64.tar.gz etcd-v3.6.6-darwin-arm64.zip; do
  curl --retry 3 -fLsS "https://github.com/etcd-io/etcd/releases/download/v3.6.6/$file" -o "$file"
done
shasum -a 256 -c <<'SUMS'
8e554646efaaab2043e37ee7970058b458511b49606c89ea2764f3550aa34934  etcd-v3.6.6-darwin-arm64.zip
8a15f5427c111ff4692753682374970fb68878401d946c2c28bdad6857db652f  etcd-v3.6.6-linux-arm64.tar.gz
SUMS
tar -xzf etcd-v3.6.6-linux-arm64.tar.gz etcd-v3.6.6-linux-arm64/etcdctl
unzip -jo etcd-v3.6.6-darwin-arm64.zip '*/etcdutl'
for n in cp1 cp2 cp3; do
  limactl shell "m1km-$n" -- sudo -n sh -c 'cat >/usr/local/bin/etcdctl && chmod 755 /usr/local/bin/etcdctl' < etcd-v3.6.6-linux-arm64/etcdctl
done
