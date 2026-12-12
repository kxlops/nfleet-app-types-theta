#!/bin/bash
# Bounded graceful shutdown. Runs as the ExecStop of edgecloud-shutdown.service, which is ordered
# After= kubelet/containerd/edgecloud, so systemd stops it FIRST on SIGRTMIN+3. It cordons the node,
# terminates kubelet so nothing is recreated, then stops every pod sandbox (customer namespaces first)
# so that cri-containerd-*.scope units are gone before containerd.service is stopped. Everything is
# bounded so the total stays inside Docker's stop_grace_period; previously every stop ended in SIGKILL.
set -uo pipefail
budget=${EDGECLOUD_SHUTDOWN_BUDGET_SECONDS:-75}
start=$(date +%s)
log() { printf 'edgecloud shutdown: %s\n' "$*"; }
remaining() { echo $(( budget - ($(date +%s) - start) )); }
crictl=(crictl --runtime-endpoint unix:///run/containerd/containerd.sock)

machine=$(cat "${EDGECLOUD_MACHINE_ID_FILE:-/var/lib/edgecloud-experiment/machine-id}" 2>/dev/null || true)
# Only cordon a schedulable node, and leave a marker so experiment-recovery uncordons it after the
# next boot. A cordon set by someone else (EdgeCloud control plane, operator) carries no marker and
# is left alone. Before 0.3.2 nothing uncordoned, so every recreate left the node unschedulable.
marker="${EDGECLOUD_RECOVERY_STATE_DIR:-/var/lib/edgecloud-experiment/recovery}/cordoned-by-shutdown"
kube=(kubectl --kubeconfig=/etc/kubernetes/kubelet.conf --request-timeout=8s)
if [[ "$machine" =~ ^[a-f0-9]{32}$ && -s /etc/kubernetes/kubelet.conf ]]; then
    if ! unsched=$(timeout 10s "${kube[@]}" get node "$machine" -o 'jsonpath={.spec.unschedulable}' 2>/dev/null); then
        log "cordon skipped (API unreachable)"
    elif [[ "$unsched" == true ]]; then
        log "node already cordoned; leaving it as is"
    else
        # Marker first: a stop that dies between the two steps must not strand an unmarked cordon.
        touch "$marker" 2>/dev/null || true
        if timeout 10s "${kube[@]}" cordon "$machine" >/dev/null 2>&1; then
            log "cordoned node"
        else
            rm -f "$marker"
            log "cordon skipped (API unreachable)"
        fi
    fi
fi

# kubelet would recreate DaemonSet sandboxes while we stop them; terminate it first. systemctl stop
# would deadlock on the shutdown ordering, so signal the unit directly and wait briefly.
if systemctl is-active --quiet kubelet.service; then
    systemctl kill -s SIGTERM kubelet.service >/dev/null 2>&1 || true
    for _ in $(seq 1 10); do
        systemctl is-active --quiet kubelet.service || break
        sleep 1
    done
    log "kubelet terminated"
fi

if pods=$(timeout 8s "${crictl[@]}" pods -o json 2>/dev/null) && jq -e '(.items|type)=="array"' <<< "$pods" >/dev/null 2>&1; then
    stopped=0
    for pass in customer platform; do
        if [[ "$pass" == customer ]]; then
            filter='select(.metadata.namespace!="kube-system" and .metadata.namespace!="gpu-operator")'
        else
            filter='select(.metadata.namespace=="kube-system" or .metadata.namespace=="gpu-operator")'
        fi
        while read -r sandbox; do
            [[ -n "$sandbox" ]] || continue
            left=$(remaining)
            if (( left <= 5 )); then log "budget exhausted after ${stopped} sandboxes"; exit 0; fi
            (( left > 20 )) && left=20
            timeout "${left}s" "${crictl[@]}" stopp "$sandbox" >/dev/null 2>&1 || true
            stopped=$(( stopped + 1 ))
        done < <(jq -r ".items[]|select(.state==\"SANDBOX_READY\")|${filter}|.id" <<< "$pods")
    done
    log "stopped ${stopped} sandboxes in $(( $(date +%s) - start ))s"
else
    log "containerd not answering; nothing to drain"
fi
exit 0
