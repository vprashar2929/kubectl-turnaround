#!/usr/bin/env bash
# Only create fresh instances. Never modify an existing Lima guest.
set -eu
umask 077
mkdir -p .lab
for host in "$@"; do
  case "$host" in
    cp[123]|worker[12]) memory=2 ;;
    hub) memory=1 ;;
    *) echo 'Pass host names: cp1 cp2 cp3 worker1 worker2 hub' >&2; exit 1 ;;
  esac
  test ! -e "${LIMA_HOME:-$HOME/.lima}/m1km-$host"
  limactl start --tty=false --name="m1km-$host" --plain --mount-none --network=vzNAT --cpus=2 --memory="$memory" --disk=14 template:ubuntu-24.04
done
