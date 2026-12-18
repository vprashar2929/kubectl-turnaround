#!/usr/bin/env bash
set -euo pipefail
umask 077
test -f .lab/hosts
make helper
test -f .lab/inspect || ssh-keygen -q -t ed25519 -N "" -f .lab/inspect
test -f .lab/snapshot || ssh-keygen -q -t ed25519 -N "" -f .lab/snapshot
test -f .lab/power || ssh-keygen -q -t ed25519 -N "" -f .lab/power
pins=$(mktemp)
trap 'rm -f "$pins"' EXIT
for n in cp1 cp2 cp3 worker1 worker2; do
  remote(){ limactl shell "m1km-$n" -- sudo -n "$@"; }
  ip=$(awk -v n="$n" '$1==n {print $2}' .lab/hosts)
  echo "$ip $(remote cat /etc/ssh/ssh_host_ed25519_key.pub)" >>"$pins"
done
if [[ -s .lab/known_hosts ]]; then cmp "$pins" .lab/known_hosts; else cp "$pins" .lab/known_hosts; fi
for n in cp1 cp2 cp3 worker1 worker2; do
  snapshot=""
  if [[ $n == cp* ]]; then snapshot=$(cat .lab/snapshot.pub); fi
  remote sh -c 'cat >/usr/local/sbin/turnaround-helper.new && chmod 755 /usr/local/sbin/turnaround-helper.new && mv /usr/local/sbin/turnaround-helper.new /usr/local/sbin/turnaround-helper' <bin/turnaround-helper
  remote bash -se <<SCRIPT
id maintenance >/dev/null 2>&1 || useradd -m -s /bin/sh maintenance
dir=/home/maintenance/.ssh
install -d -m 755 -o root -g root "\$dir"
chown root:maintenance /home/maintenance
chmod 750 /home/maintenance
echo 'restrict,command="sudo -n /usr/local/sbin/turnaround-helper inspect-v1" $(cat .lab/inspect.pub)' > "\$dir/authorized_keys"
echo 'restrict,command="sudo -n /usr/local/sbin/turnaround-helper poweroff-v1" $(cat .lab/power.pub)' >>"\$dir/authorized_keys"
if [[ -n "$snapshot" ]]; then
  echo 'restrict,command="sudo -n /usr/local/sbin/turnaround-helper snapshot-v1" $snapshot' >>"\$dir/authorized_keys"
fi
chmod 644 "\$dir/authorized_keys"
echo 'maintenance ALL=(root) NOPASSWD: /usr/local/sbin/turnaround-helper inspect-v1' >/etc/sudoers.d/maintenance
echo 'maintenance ALL=(root) NOPASSWD: /usr/local/sbin/turnaround-helper poweroff-v1' >>/etc/sudoers.d/maintenance
if [[ -n "$snapshot" ]]; then
  echo 'maintenance ALL=(root) NOPASSWD: /usr/local/sbin/turnaround-helper snapshot-v1' >>/etc/sudoers.d/maintenance
fi
chmod 440 /etc/sudoers.d/maintenance
visudo -cf /etc/sudoers.d/maintenance
SCRIPT
done
