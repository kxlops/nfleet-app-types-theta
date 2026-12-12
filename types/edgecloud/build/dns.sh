#!/bin/bash
# Preserve Docker/internal DNS; add bounded fallback for upstream timeouts.
set -euo pipefail
fallbacks=${EDGECLOUD_DNS_FALLBACKS-1.1.1.1 8.8.8.8}
[[ -n "$fallbacks" ]] || exit 0
for ip in $fallbacks; do
    [[ "$ip" =~ ^([0-9]{1,3}\.){3}[0-9]{1,3}$ ]] || { echo 'Invalid DNS fallback IPv4 address' >&2;exit 1; }
    IFS=. read -r a b c d <<< "$ip"
    for octet in "$a" "$b" "$c" "$d"; do ((10#$octet <= 255)) || exit 1; done
done
resolv=${EDGECLOUD_RESOLV_CONF:-/etc/resolv.conf}
runtime=${EDGECLOUD_RESOLVED_CONF:-/run/systemd/resolve/resolv.conf}
state_dir=${EDGECLOUD_RECOVERY_STATE_DIR:-/var/lib/edgecloud-experiment/recovery}
install -d -m 0700 "$state_dir"
# /run/systemd MUST be 0755 so non-root systemd services (such as dbus-daemon) can access /run/systemd/notify.
if [[ "$(dirname "$runtime")" == /run/systemd/* ]]; then
    install -d -m 0755 /run/systemd
fi
install -d -m 0755 "$(dirname "$runtime")"
if [[ ! -f "$state_dir/resolv.conf.before" ]]; then
    cp "$resolv" "$state_dir/resolv.conf.before"
    chmod 0600 "$state_dir/resolv.conf.before"
fi
tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT
awk -v fallbacks="$fallbacks" '
 /^nameserver / {if(!seen[$2]++) print;next}
 /^options / {for(i=2;i<=NF;i++) if($i !~ /^(timeout|attempts):/) options=options " " $i;next}
 {print}
 END {n=split(fallbacks,ips," ");for(i=1;i<=n;i++) if(ips[i]!="" && !seen[ips[i]]++) print "nameserver " ips[i];print "options" options " timeout:2 attempts:2"}
' "$resolv" > "$tmp"
# Docker bind-mounts resolv.conf: write its contents, do not rename the mount.
cat "$tmp" > "$resolv"
chmod 0644 "$resolv"
cp "$resolv" "$runtime"
chmod 0644 "$runtime"
printf 'edgecloud DNS: fallback resolvers configured\n'
