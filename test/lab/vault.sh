#!/usr/bin/env bash
# Lab only. Keep the encrypted image and generated passphrase private.
set -euo pipefail
umask 077
base=$(cd .lab && pwd -P)
vault="$base/vault"
image="$base/etcd.sparseimage"
key="$base/vault.key"
mkdir -p "$vault"
if [[ ! -e "$image" ]]; then
  test -s "$key" || openssl rand -hex 32 >"$key"
  hdiutil create -quiet -type SPARSE -size 512m -fs APFS -volname m1km-etcd \
    -encryption AES-256 -stdinpass "$image" <"$key"
fi
if [[ $(stat -f %d "$vault") == "$(stat -f %d "$base")" ]]; then
  test -z "$(ls -A "$vault")"
  hdiutil attach -quiet -nobrowse -mountpoint "$vault" -stdinpass "$image" <"$key"
fi
test "$(stat -f %d "$vault")" != "$(stat -f %d "$base")"
hdiutil info -plist | plutil -convert json -o - - |
  jq -e --arg image "$image" --arg vault "$vault" '
    any(.images[]; .["image-path"]==$image and .["image-encrypted"]==true and
      any(.["system-entities"][]; .["mount-point"]==$vault))' >/dev/null
mkdir -p "$vault/artifacts"
chmod 700 "$vault/artifacts"
