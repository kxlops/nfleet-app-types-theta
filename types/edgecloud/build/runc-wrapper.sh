#!/bin/bash
# Node-local Kubernetes-in-Docker adaptation; no provider API mutation.
set -euo pipefail
bundle=${PWD:-$(pwd)}
previous=
create=false
for argument in "$@"; do
    if [[ "$previous" == --bundle || "$previous" == -b ]]; then bundle=$argument; fi
    [[ "$argument" != --bundle=* ]] || bundle=${argument#--bundle=}
    [[ "$argument" != create ]] || create=true
    previous=$argument
done
spec=$bundle/config.json
rewrite_kube_proxy_config() {
    local source
    source=$(jq -er '.mounts[] | select(.destination == "/var/lib/kube-proxy") | .source' "$spec") || return 1
    [[ -f "$source/config.conf" ]] || return 1
    mkdir -p /run/edgecloud-kube-proxy
    # This global table cannot be resized from a nested network namespace.
    # Copy only the non-secret proxy config, leaving the shared ConfigMap intact.
    sed -E 's/^(  maxPerCore:).*/\1 0/; s/^(  min:).*/\1 0/' "$source/config.conf" > /run/edgecloud-kube-proxy/config.conf || return 1
    chmod 644 /run/edgecloud-kube-proxy/config.conf
    jq '.mounts |= (map(select(.destination != "/var/lib/kube-proxy/config.conf")) + [{destination: "/var/lib/kube-proxy/config.conf", source: "/run/edgecloud-kube-proxy/config.conf", type: "bind", options: ["rbind", "ro"]}])' "$spec" > "$spec.experiment" || return 1
    mv "$spec.experiment" "$spec"
}
if $create && [[ -f "$spec" ]] && jq -e '.process.args[0] == "/usr/local/bin/kube-proxy"' "$spec" >/dev/null 2>&1; then
    # Best effort: a failed rewrite must fall through to the unmodified bundle instead of failing
    # every kube-proxy sandbox creation under set -e.
    rewrite_kube_proxy_config || { rm -f "$spec.experiment"; echo "edgecloud-runc-wrapper: kube-proxy conntrack rewrite skipped" >&2; }
fi
exec /usr/local/libexec/edgecloud-runc-real "$@"
