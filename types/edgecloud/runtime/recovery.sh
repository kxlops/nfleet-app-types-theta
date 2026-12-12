#!/bin/bash
# Container-local registration recovery. Never enroll/reset/start another identity.
set -euo pipefail
umask 077
state_dir=${EDGECLOUD_RECOVERY_STATE_DIR:-/var/lib/edgecloud-experiment/recovery}
mkdir -p "$state_dir"
exec 9>"$state_dir/lock"
flock -n 9 || exit 0
now=$(date +%s)
state='{"missing_count":0,"attempts":[]}'
status='{}'
node='{}'
reason=healthy
action=none
emit() {
    # Project the Node object and GetStatus payload down to the handful of fields status.json needs.
    # Passing the raw documents via --argjson hit MAX_ARG_STRLEN on nodes with many images/managedFields,
    # which aborted emit under set -e and left status.json stale.
    local rpc_summary node_summary
    rpc_summary=$(jq -c '{result:{connection_status:(.result.connection_status // null),gpu_detected:(.result.gpu_detected // null),gpu_verified:(.result.gpu_verified // null),network_test:(.result.network_test // null)}}' <<< "$status" 2>/dev/null) || rpc_summary='{"result":{}}'
    node_summary=$(jq -c '{spec:(if .spec==null then null else {unschedulable:(.spec.unschedulable // false)} end),status:{conditions:[(.status.conditions // [])[]|{type,status}],allocatable:{"nvidia.com/gpu":(.status.allocatable["nvidia.com/gpu"] // null)}}}' <<< "$node" 2>/dev/null) || node_summary='{"spec":null,"status":{"conditions":[],"allocatable":{}}}'
    jq -n --arg reason "$reason" --arg action "$action" --argjson now "$now" \
        --argjson state "$state" --argjson rpc "$rpc_summary" --argjson node "$node_summary" \
        '{observed_unix:$now,reason:$reason,action:$action,missing_count:$state.missing_count,
          budget_used:($state.attempts|length),budget_limit:6,
          connection_status:($rpc.result.connection_status // "unknown"),
          gpu_detected:($rpc.result.gpu_detected // "unknown"),
          gpu_verified:($rpc.result.gpu_verified // "unknown"),
          network_test:($rpc.result.network_test // "unknown"),
          node_ready:([($node.status.conditions // [])[]|select(.type=="Ready" and .status=="True")]|length>0),
          disk_pressure:([($node.status.conditions // [])[]|select(.type=="DiskPressure" and .status=="True")]|length>0),
          schedulable:(if $node.spec == null then null else ($node.spec.unschedulable // false|not) end),
          gpu_allocatable:($node.status.allocatable["nvidia.com/gpu"] // null)}' > "$state_dir/status.json.tmp"
    mv "$state_dir/status.json.tmp" "$state_dir/status.json"
    printf '%s\n' "$state" > "$state_dir/state.json.tmp"
    mv "$state_dir/state.json.tmp" "$state_dir/state.json"
    # No identifiers, kubeconfigs, raw responses or credentials in journal/status.
    printf 'edgecloud recovery: %s (%s)\n' "$reason" "$action"
}
finish() { emit; exit 0; }
if [[ -f "$state_dir/state.json" ]]; then
    if ! state=$(jq -ce 'if type=="object" and (.action_epochs|type)=="array" and (.missing_count == null) then {missing_count:(.consecutive_node_missing // 0),attempts:[.action_epochs[]|select(type=="number" and .>=0 and floor==.)]} else . end | select(type=="object" and (.missing_count|type)=="number" and .missing_count>=0 and (.missing_count|floor)==.missing_count and (.attempts|type)=="array" and all(.attempts[];type=="number" and .>=0 and floor==.))' "$state_dir/state.json" 2>/dev/null); then
        # Preserve damaged state and budget; operator intervention is required.
        state='{"missing_count":0,"attempts":[0,0,0,0,0,0]}'
        reason=state_invalid
        jq -n --arg reason "$reason" '{reason:$reason,action:"none"}' > "$state_dir/status.json"
        printf 'edgecloud recovery: state_invalid (none)\n'
        exit 0
    fi
fi
state=$(jq -c --argjson now "$now" '.attempts |= map(select(. > $now-86400))' <<< "$state")
if [[ -e "$state_dir/disabled" ]]; then reason=intentionally_stopped; finish; fi
# A unit in "failed" (edgecloud.service hits StartLimitBurst=3/600s after three crashes) used to be
# reported as intentionally_stopped forever while the healthcheck trusted this fresh status file.
# Restart failed units under the same budget/cooldown as the other repairs; anything merely inactive
# or mid-restart is left alone.
failed_units=()
for unit in edgecloud.service kubelet.service; do
    unit_state=$(systemctl is-active "$unit" 2>/dev/null || true)
    case "$unit_state" in
        active) ;;
        failed) failed_units+=("$unit") ;;
        activating|deactivating|reloading) reason=service_restarting; finish ;;
        *) reason=intentionally_stopped; finish ;;
    esac
done
if (( ${#failed_units[@]} > 0 )); then
    reason=service_failed
    if (( $(jq '.attempts|length' <<< "$state") >= 6 )); then reason=budget_exhausted;finish; fi
    last=$(jq -r '.attempts|max // 0' <<< "$state")
    if (( now-last < 600 )); then reason=cooldown;finish; fi
    action=restart_failed_service
    state=$(jq -c --argjson now "$now" '.attempts += [$now]' <<< "$state")
    emit
    for unit in "${failed_units[@]}"; do
        systemctl reset-failed "$unit" >/dev/null 2>&1 || true
        if ! timeout 30s systemctl restart "$unit" >/dev/null 2>&1; then reason=restart_failed; fi
    done
    finish
fi
machine=$(cat "${EDGECLOUD_MACHINE_ID_FILE:-/var/lib/edgecloud-experiment/machine-id}")
if [[ ! "$machine" =~ ^[a-f0-9]{32}$ ]]; then reason=identity_invalid; finish; fi
obs_db=${EDGECLOUD_OBSERVATIONS_DB:-/var/lib/edgecloud-experiment/observations.sqlite3}
prev_rpc='{}'
if [[ -f "$state_dir/status.json" ]]; then
    prev_rpc=$(jq -ce --argjson now "$now" 'select((.observed_unix|type)=="number" and ($now-.observed_unix)>=0 and ($now-.observed_unix)<=180 and .connection_status!=null and .connection_status!="unknown")|{result:{connection_status,gpu_detected,gpu_verified,network_test}}' "$state_dir/status.json" 2>/dev/null) || prev_rpc='{}'
fi
# Newest GetStatus the probe stored, as {"result": ...}, if it is at most $1 seconds old.
cached_status() {
    local out
    [[ -f "$obs_db" ]] || return 1
    out=$(python3 -c '
import json, sqlite3, sys
from datetime import datetime, timezone
try:
    max_age = float(sys.argv[2])
    con = sqlite3.connect(sys.argv[1], timeout=2.0)
    row = con.execute("SELECT observed_at, payload_json FROM status_snapshots ORDER BY observed_at DESC LIMIT 1").fetchone()
    con.close()
    if row:
        obs = datetime.fromisoformat(row[0].replace("Z", "+00:00"))
        age = (datetime.now(timezone.utc) - obs).total_seconds()
        if 0 <= age <= max_age:
            payload = json.loads(row[1])
            if isinstance(payload, dict) and payload.get("connection_status"):
                print(json.dumps({"result": payload}))
except Exception:
    pass
' "$obs_db" "$1" 2>/dev/null) && [[ -n "$out" ]] && printf '%s' "$out"
}
if cached_rpc=$(cached_status 90); then
    status="$cached_rpc"
elif raw=$(flock -w 5 /run/lock/edgecloud-rpc.lock curl --noproxy '*' --max-time 15 --max-filesize 262144 --fail -sS -H 'Content-Type: application/json' \
    --data-binary '{"jsonrpc":"2.0","method":"edgecloud.GetStatus","params":[],"id":1}' http://127.0.0.1:9545/rpc 2>/dev/null); then
    status=$(jq -ce 'select(type=="object")' <<< "$raw" 2>/dev/null) || status='{}'
    if jq -e '.result.wallet_address and .result.machine_id and .result.connection_status' <<< "$status" >/dev/null 2>&1; then
        python3 -c '
import json, sys
from datetime import datetime, timezone
sys.path.insert(0, "/managed")
try:
    from observation_store import Store, iso_z
    res = json.loads(sys.argv[2]).get("result") or {}
    w = str(res.get("wallet_address") or "").strip().lower()
    m = str(res.get("machine_id") or "").strip().lower()
    if w and m:
        st = Store(sys.argv[1])
        st.save_status(f"{w}:{m}", iso_z(datetime.now(timezone.utc).replace(microsecond=0)), res)
        st.conn.commit()
        st.close()
except Exception:
    pass
' "$obs_db" "$status" 2>/dev/null || true
    fi
fi
if ! jq -e '.result.connection_status!=null and .result.connection_status!="unknown"' <<< "$status" >/dev/null 2>&1; then
    if fallback_rpc=$(cached_status 180); then
        status="$fallback_rpc"
    elif [[ "$prev_rpc" != '{}' ]]; then
        status="$prev_rpc"
    fi
fi
if ! raw_node=$(kubectl --kubeconfig=/etc/kubernetes/kubelet.conf --request-timeout=8s \
    get node "$machine" --ignore-not-found -o json 2>/dev/null); then
    state=$(jq -c '.missing_count=0' <<< "$state");reason=api_unavailable;finish
fi
if [[ -z "$raw_node" ]]; then
    state=$(jq -c '.missing_count += 1' <<< "$state")
    reason=node_missing
    if (( $(jq -r '.missing_count' <<< "$state") < 3 )); then finish; fi
else
    node=$(jq -ce 'select(type=="object" and (.spec|type)=="object" and (.status|type)=="object")' <<< "$raw_node" 2>/dev/null) || { reason=node_response_invalid;finish; }
    state=$(jq -c '.missing_count=0' <<< "$state")
    # Lift the cordon experiment-shutdown placed before the last stop once the node is Ready again.
    # A cordon without the marker was set outside nfleet and is never touched. Not a repair, so no
    # budget is used; skipped while this container is itself shutting down.
    cordon_marker="$state_dir/cordoned-by-shutdown"
    # Shutdowns before 0.3.2 left no marker. experiment-shutdown logs "cordoned node" in the same
    # second Kubernetes stamps the taint, and the journal survives recreates, so a matching line
    # identifies the cordon as ours. This lets the upgrade lift it without manual steps.
    if [[ ! -e "$cordon_marker" ]] && jq -e '.spec.unschedulable == true' <<< "$node" >/dev/null 2>&1; then
        added=$(jq -r '[.spec.taints[]?|select(.key=="node.kubernetes.io/unschedulable")|.timeAdded][0] // empty' <<< "$node")
        if [[ -n "$added" ]] && added_s=$(date -d "$added" +%s 2>/dev/null); then
            shutdown_log=$(journalctl -q --no-pager -t experiment-shutdown --since "@$((added_s - 5))" --until "@$((added_s + 5))" 2>/dev/null || true)
            if [[ "$shutdown_log" == *"edgecloud shutdown: cordoned node"* ]]; then touch "$cordon_marker"; fi
        fi
    fi
    if [[ -e "$cordon_marker" &&"$(systemctl is-system-running 2>/dev/null || true)" != stopping ]]; then
        if ! jq -e '.spec.unschedulable == true' <<< "$node" >/dev/null 2>&1; then
            rm -f "$cordon_marker"
        elif jq -e 'any(.status.conditions[]?; .type=="Ready" and .status=="True")' <<< "$node" >/dev/null 2>&1 && \
            timeout 10s kubectl --kubeconfig=/etc/kubernetes/kubelet.conf --request-timeout=8s uncordon "$machine" >/dev/null 2>&1; then
            rm -f "$cordon_marker"
            action=uncordon_after_restart
            # Same record experiment-uncordon writes (this is the fallback path); the probe emits it as an event.
            added=$(jq -r '[.spec.taints[]?|select(.key=="node.kubernetes.io/unschedulable")|.timeAdded][0] // empty' <<< "$node")
            cordoned_for=null
            if [[ -n "$added" ]] && added_s=$(date -d "$added" +%s 2>/dev/null); then cordoned_for=$(( now - added_s )); fi
            jq -n --arg at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" --arg added "$added" --argjson cordoned_for "$cordoned_for" \
                --argjson since_boot "$(cut -d. -f1 /proc/uptime)" \
                '{at:$at, cordoned_at:(if $added=="" then null else $added end), cordoned_seconds:$cordoned_for, seconds_after_boot:$since_boot, by:"recovery"}' \
                > "$state_dir/last-uncordon.json.tmp" 2>/dev/null && mv "$state_dir/last-uncordon.json.tmp" "$state_dir/last-uncordon.json" || true
            node=$(jq -c '.spec.unschedulable=false | .spec.taints=[(.spec.taints // [])[]|select(.key!="node.kubernetes.io/unschedulable")]' <<< "$node")
        fi
    fi
    # Never burn recovery attempts on kubelet restarts when the host filesystem is under DiskPressure.
    if jq -e 'any(.status.conditions[]?; .type=="DiskPressure" and .status=="True")' <<< "$node" >/dev/null 2>&1; then
        reason=disk_pressure;finish
    fi
    # An assigned subnet can change when the node object is recreated. Only
    # stop stale GPU discovery sandboxes, and only while customer work is idle.
    expected=$(jq -r '.spec.podCIDR // empty' <<< "$node")
    cni=${EDGECLOUD_CNI_FILE:-/etc/cni/net.d/10-kilo.conflist}
    if [[ -n "$expected" && -f "$cni" ]]; then
        actual=$(jq -r '([.plugins[]? | select(.type=="bridge") | .ipam.ranges[]?[]? | .subnet] | first) // empty' "$cni" 2>/dev/null) || { reason=cni_invalid;finish; }
        if [[ "$actual" != "$expected" ]]; then reason=cni_converging;finish; fi
    fi
    if jq -e '.result.connection_status=="complete" and .result.gpu_verified=="complete" and .result.network_test=="complete"' <<< "$status" >/dev/null && jq -e 'any(.status.conditions[]; .type=="Ready" and .status=="True") and (.spec.unschedulable // false|not) and ((.status.allocatable["nvidia.com/gpu"] // "0"|tonumber)>0)' <<< "$node" >/dev/null; then finish; fi
    reason=checks_pending
    [[ -n "$expected" ]] || finish
fi
# Runtime observation is a prerequisite: unknown data never means idle.
runtime_idle() {
    if ! running=$(timeout 8s crictl --runtime-endpoint unix:///run/containerd/containerd.sock ps -o json 2>/dev/null) || \
       ! jq -e '(.containers|type)=="array"' <<< "$running" >/dev/null || \
       ! pods=$(timeout 8s crictl --runtime-endpoint unix:///run/containerd/containerd.sock pods -o json 2>/dev/null) || \
       ! jq -e '(.items|type)=="array"' <<< "$pods" >/dev/null; then reason=runtime_unknown;return 1; fi
    # Platform pods and containers (not customer work) are defined once in /managed/workloads.json.
    local rules platform='def platform($ns; $name): any($rules.platform_namespaces[]; . == $ns) or ($ns == "community" and any($rules.community_platform_prefixes[]; . as $p | $name | startswith($p)));'
    rules=$(jq -ce . "${EDGECLOUD_WORKLOAD_RULES:-/managed/workloads.json}" 2>/dev/null) || { reason=runtime_unknown;return 1; }
    if ! jq -e --argjson rules "$rules" "$platform"'all(.containers[]; platform(.labels["io.kubernetes.pod.namespace"]//""; .metadata.name//""))' <<< "$running" >/dev/null || \
       ! jq -e --argjson rules "$rules" "$platform"'all(.items[]|select(.state=="SANDBOX_READY"); platform(.metadata.namespace//""; .metadata.name//""))' <<< "$pods" >/dev/null; then
        reason=active_workload;return 1
    fi
}
runtime_idle || finish
if (( $(jq '.attempts|length' <<< "$state") >= 6 )); then reason=budget_exhausted;finish; fi
last=$(jq -r '.attempts|max // 0' <<< "$state")
if (( now-last < 600 )); then reason=cooldown;finish; fi
consume() {
    # Recheck immediately before mutation; workload admission is not atomic.
    if ! runtime_idle; then action=none;finish;fi
    state=$(jq -c --argjson now "$now" '.attempts += [$now] | .missing_count=0' <<< "$state")
    # Persist BEFORE mutation, so crashes/restarts cannot refund an attempt.
    emit
}
if [[ -z "$raw_node" ]]; then
    action=restart_kubelet;consume
    if ! timeout 20s systemctl restart kubelet; then reason=restart_failed; fi
    finish
fi
# Inspect only the named infrastructure discovery pod; never mutate provider API.
if ! pods=$(timeout 8s crictl --runtime-endpoint unix:///run/containerd/containerd.sock pods -o json 2>/dev/null) || \
   ! jq -e '(.items|type)=="array"' <<< "$pods" >/dev/null; then reason=runtime_unknown;finish; fi
while read -r sandbox; do
    [[ -n "$sandbox" ]] || continue
    if ! inspected=$(timeout 8s crictl --runtime-endpoint unix:///run/containerd/containerd.sock inspectp -o json "$sandbox" 2>/dev/null); then reason=runtime_unknown;finish; fi
    ip=$(jq -r '.status.network.ip // empty' <<< "$inspected")
    [[ "$expected" =~ ^192\.168\.([0-9]{1,3})\.0/24$ ]] || { reason=subnet_unsupported;finish; }
    prefix="192.168.${BASH_REMATCH[1]}."
    if [[ "$ip" == 192.168.* && "$ip" != "$prefix"* ]]; then
        action=stop_stale_gpu_discovery;consume
        if ! timeout 8s crictl --runtime-endpoint unix:///run/containerd/containerd.sock stopp "$sandbox" >/dev/null 2>&1; then reason=sandbox_stop_failed;fi
        finish
    fi
done < <(jq -r '.items[]|select(.state=="SANDBOX_READY" and .metadata.namespace=="gpu-operator" and (.metadata.name|startswith("gpu-operator-node-feature-discovery-worker-")))|.id' <<< "$pods")
finish
