#!/bin/bash
# Lift the cordon experiment-shutdown placed before the last stop as soon as the node is Ready again.
# Runs once per boot (edgecloud-uncordon.service, After=kubelet). Until 0.3.8 only the recovery timer
# did this, 3 minutes after boot (OnBootSec=3min): Theta's placement controller kept creating
# deployments for the Ready-but-cordoned node in that window, each one Pending, and on 2026-11-06
# that thrash ended with a deployment sized to zero that kubelet evicted every 30 s for 18 hours.
# Same marker contract as recovery.sh: a cordon without the marker was set by someone else and stays.
set -uo pipefail
state_dir=${EDGECLOUD_RECOVERY_STATE_DIR:-/var/lib/edgecloud-experiment/recovery}
marker="$state_dir/cordoned-by-shutdown"
wait_budget=${EDGECLOUD_UNCORDON_WAIT_SECONDS:-300}
log() { printf 'edgecloud uncordon: %s\n' "$*"; }
[[ -e "$marker" ]] || { log "no shutdown cordon marker; nothing to do"; exit 0; }
machine=$(cat "${EDGECLOUD_MACHINE_ID_FILE:-/var/lib/edgecloud-experiment/machine-id}" 2>/dev/null || true)
if [[ ! "$machine" =~ ^[a-f0-9]{32}$ || ! -s /etc/kubernetes/kubelet.conf ]]; then
    log "identity or kubeconfig missing; leaving the marker for recovery"
    exit 0
fi
kube=(kubectl --kubeconfig=/etc/kubernetes/kubelet.conf --request-timeout=8s)
boot=$(cut -d. -f1 /proc/uptime)
deadline=$(( $(date +%s) + wait_budget ))
while (( $(date +%s) < deadline )); do
    if node=$(timeout 10s "${kube[@]}" get node "$machine" -o json 2>/dev/null) && [[ -n "$node" ]]; then
        if ! jq -e '.spec.unschedulable == true' <<< "$node" >/dev/null 2>&1; then
            rm -f "$marker"
            log "node already schedulable; marker removed"
            exit 0
        fi
        if jq -e 'any(.status.conditions[]?; .type=="Ready" and .status=="True")' <<< "$node" >/dev/null 2>&1 \
            && timeout 10s "${kube[@]}" uncordon "$machine" >/dev/null 2>&1; then
            rm -f "$marker"
            added=$(jq -r '[.spec.taints[]?|select(.key=="node.kubernetes.io/unschedulable")|.timeAdded][0] // empty' <<< "$node")
            now=$(date +%s)
            cordoned_for=""
            if [[ -n "$added" ]] && added_s=$(date -d "$added" +%s 2>/dev/null); then cordoned_for=$(( now - added_s )); fi
            since_boot=$(( $(cut -d. -f1 /proc/uptime) - boot ))
            # The probe turns this into the node_uncordoned_after_restart event and restart_cordon_seconds.
            jq -n --arg at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" --arg added "$added" --arg by "uncordon-service" \
                --argjson cordoned_for "${cordoned_for:-null}" --argjson since_boot "$since_boot" \
                '{at:$at, cordoned_at:(if $added=="" then null else $added end), cordoned_seconds:$cordoned_for, seconds_after_boot:$since_boot, by:$by}' \
                > "$state_dir/last-uncordon.json.tmp" && mv "$state_dir/last-uncordon.json.tmp" "$state_dir/last-uncordon.json"
            log "uncordoned node ${since_boot}s after boot (cordoned for ${cordoned_for:-?}s)"
            exit 0
        fi
    fi
    sleep 2
done
log "node not Ready within ${wait_budget}s; leaving the marker for recovery"
exit 0
