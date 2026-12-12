#!/bin/bash
# Read-only telemetry. Never restart services, stop pods, or alter recovery state.
set -euo pipefail
umask 077
record_dir=${EDGECLOUD_MONITOR_DIR:-/var/lib/edgecloud-experiment/monitor}
mkdir -p "$record_dir/incidents"
chmod 700 "$record_dir" "$record_dir/incidents"
exec 9>"$record_dir/lock"
flock -n 9 || exit 0
now=${EDGECLOUD_MONITOR_NOW:-$(date +%s)}
[[ "$now" =~ ^[0-9]+$ ]] || exit 64
day=$(date -u -d "@$now" +%Y%m%d)
iso=$(date -u -d "@$now" +%FT%TZ)
state='{"streak":0,"last_snapshot":0,"last_sample":0,"workloads":[]}'
state_valid=true
if [[ -f "$record_dir/state.json" ]]; then
    if parsed_state=$(jq -ce 'select((.streak|type)=="number" and .streak>=0 and (.streak|floor)==.streak and (.last_snapshot|type)=="number" and .last_snapshot>=0 and (.last_sample|type)=="number" and .last_sample>=0 and (.workloads|type)=="array")' "$record_dir/state.json" 2>/dev/null); then
        state="$parsed_state"
    else
        state_valid=false
    fi
fi
# Retain only monitor-owned dated records, never recovery/identity/runtime files.
cutoff=$(date -u -d "@$((now-13*86400))" +%Y%m%d)
for path in "$record_dir"/{samples,events}-*.jsonl* "$record_dir"/incidents/*.json; do
    [[ -f "$path" ]] || continue
    base=${path##*/}
    if [[ "$base" =~ ^(samples|events)-([0-9]{8})\.jsonl(\.[12]\.gz|\.gz)?$ ]]; then stamp=${BASH_REMATCH[2]};
    elif [[ "$base" =~ ^([0-9]{8})-[0-9]+\.json$ ]]; then stamp=${BASH_REMATCH[1]};else continue;fi
    if [[ "$stamp" < "$cutoff" ]]; then rm -- "$path";
    elif [[ "$stamp" < "$day" && "$path" == *.jsonl ]]; then gzip -f -- "$path";fi
done
append() {
    local path="$1" data="$2"
    if [[ -f "$path" ]] && (( $(stat -c %s "$path") >= 8388608 )); then
        [[ ! -f "$path.1.gz" ]] || mv -f "$path.1.gz" "$path.2.gz"
        gzip -c "$path" > "$path.1.gz.tmp"; mv "$path.1.gz.tmp" "$path.1.gz"; : > "$path"
    fi
    printf '%s\n' "$data" >> "$path"
}
event() { append "$record_dir/events-$day.jsonl" "$(jq -cn --arg time "$iso" --arg event "$1" --argjson details "$2" '{time:$time,event:$event,details:$details}')"; }
endpoint=${EDGECLOUD_MONITOR_ENDPOINT:-}
if [[ -z "$endpoint" ]]; then
    endpoint=$(timeout 4s kubectl --kubeconfig=/etc/kubernetes/kubelet.conf config view -o 'jsonpath={.clusters[0].cluster.server}' 2>/dev/null) || endpoint=''
fi
[[ -n "$endpoint" ]] || endpoint=$(cat "$record_dir/endpoint" 2>/dev/null || true)
if [[ "$endpoint" =~ ^https://([a-zA-Z0-9.-]+)(:443)?/?$ ]]; then
    hostname=${BASH_REMATCH[1]};printf '%s\n' "$endpoint" > "$record_dir/endpoint"
else hostname='';endpoint='';fi
start=$(date +%s%3N); dns_ok=false
if [[ -n "$hostname" ]] && timeout 4s getent ahostsv4 "$hostname" >/dev/null 2>&1; then dns_ok=true;fi
dns_ms=$(( $(date +%s%3N)-start ))
# Only the public cluster CA is extracted; no client certificates/keys are read.
ca_args=()
if [[ -n "$endpoint" ]];then
    ca=$(timeout 4s kubectl --kubeconfig=/etc/kubernetes/kubelet.conf config view --raw --flatten -o 'jsonpath={.clusters[0].cluster.certificate-authority-data}' 2>/dev/null) || ca=''
    if [[ -n "$ca" && ${#ca} -lt 65536 ]] && printf '%s' "$ca" | base64 -d > "$record_dir/ca.crt.tmp" 2>/dev/null;then
        mv "$record_dir/ca.crt.tmp" "$record_dir/ca.crt"
    else rm -f "$record_dir/ca.crt.tmp";fi
    [[ ! -s "$record_dir/ca.crt" ]] || ca_args=(--cacert "$record_dir/ca.crt")
fi
https='{"ok":false,"http_code":null,"curl_exit_code":null}'
if [[ -n "$endpoint" ]];then
    if timing=$(curl --noproxy '*' "${ca_args[@]}" --connect-timeout 3 --max-time 5 -sS --output /dev/null --write-out '%{http_code} %{time_namelookup} %{time_connect} %{time_total}' "$endpoint" 2>/dev/null);then curl_code=0;else curl_code=$?;fi
    https=$(jq -cn --arg timing "$timing" --argjson code "$curl_code" '$timing|split(" ")|{ok:($code==0 and (.[0]|tonumber)>=100 and (.[0]|tonumber)<500),curl_exit_code:$code,http_code:(.[0]|tonumber),dns_seconds:(.[1]|tonumber),connect_seconds:(.[2]|tonumber),total_seconds:(.[3]|tonumber)}' 2>/dev/null) || https='{"ok":false,"http_code":null,"curl_exit_code":null}'
fi
resolvers=$(awk '/^nameserver / {print $2}' /etc/resolv.conf | jq -Rsc 'split("\n")|map(select(length>0))')
# Classify service errors/events without retaining arbitrary log messages.
since=$(jq -r .last_sample <<< "$state")
(( since>0 && since>=now-600 && since<=now )) || since=$((now-120))
journal_events=$(timeout 4s journalctl -u kubelet.service -u containerd.service -u edgecloud-recovery.service --since "@$since" --until "@$now" -n 300 -o json --no-pager 2>/dev/null | jq -sc '
    [ .[] | select((.MESSAGE|type)=="string") |
      . as $entry | (.MESSAGE | ascii_downcase) as $m |
      (if ($m|test("lookup .*timeout|no such host|dns.*timeout")) then "dns_timeout"
       elif ($m|test("tls handshake timeout|connection refused|network is unreachable|i/o timeout|context deadline exceeded")) then "connectivity_error"
       elif ($m|test("node.*not found")) then "node_missing"
       elif ($m|test("successfully registered node")) then "node_registered"
       elif ($m|test("state change|connectivity.*change|link.*down|link.*up")) then "network_change"
       elif ($m|test("edgecloud recovery:")) then "recovery_check"
       else null end) as $event |
      select($event!=null)|{time_unix_us:$entry.__REALTIME_TIMESTAMP,unit:$entry._SYSTEMD_UNIT,event:$event} ]') || journal_events=null
health=null;node=null;recovery=null;gpu=null;workloads=null;workload_containers=null
# Platform pods and containers (not customer work) are defined once in /managed/workloads.json.
rules=$(jq -ce . "${EDGECLOUD_WORKLOAD_RULES:-/managed/workloads.json}" 2>/dev/null) || rules=''
platform='def platform($ns; $name): any($rules.platform_namespaces[]; . == $ns) or ($ns == "community" and any($rules.community_platform_prefixes[]; . as $p | $name | startswith($p)));'
obs_db=${EDGECLOUD_OBSERVATIONS_DB:-/var/lib/edgecloud-experiment/observations.sqlite3}
rec_file=${EDGECLOUD_MONITOR_RECOVERY:-/var/lib/edgecloud-experiment/recovery/status.json}
if [[ -f "$obs_db" ]] && cached_health=$(python3 -c '
import json, sqlite3, sys
from datetime import datetime, timezone
try:
    con = sqlite3.connect(sys.argv[1], timeout=2.0)
    row = con.execute("SELECT observed_at, payload_json FROM status_snapshots ORDER BY observed_at DESC LIMIT 1").fetchone()
    con.close()
    if row:
        obs = datetime.fromisoformat(row[0].replace("Z", "+00:00"))
        age = (datetime.now(timezone.utc) - obs).total_seconds()
        if 0 <= age <= 90:
            p = json.loads(row[1])
            if isinstance(p, dict) and p.get("connection_status"):
                print(json.dumps({k: p.get(k) for k in ("connection_status", "gpu_detected", "gpu_verified", "network_test")}))
except Exception:
    pass
' "$obs_db" 2>/dev/null) && [[ -n "$cached_health" ]]; then
    health="$cached_health"
elif [[ -f "$rec_file" ]] && cached_rec=$(jq -ce --argjson now "$now" 'select((.observed_unix|type)=="number" and ($now-.observed_unix)>=0 and ($now-.observed_unix)<=90 and .connection_status!=null and .connection_status!="unknown")|{connection_status,gpu_detected,gpu_verified,network_test}' "$rec_file" 2>/dev/null); then
    health="$cached_rec"
elif raw=$(flock -w 5 /run/lock/edgecloud-rpc.lock curl --noproxy '*' --max-time 15 --max-filesize 262144 --fail -sS -H 'Content-Type: application/json' --data-binary '{"jsonrpc":"2.0","method":"edgecloud.GetStatus","params":[],"id":1}' http://127.0.0.1:9545/rpc 2>/dev/null);then
    health=$(jq -ce '.result|select(type=="object")|{connection_status,gpu_detected,gpu_verified,network_test}' <<< "$raw" 2>/dev/null) || health=null
fi
if [[ "$health" == null && -f "$rec_file" ]] && fallback_rec=$(jq -ce --argjson now "$now" 'select((.observed_unix|type)=="number" and ($now-.observed_unix)>=0 and ($now-.observed_unix)<=180 and .connection_status!=null and .connection_status!="unknown")|{connection_status,gpu_detected,gpu_verified,network_test}' "$rec_file" 2>/dev/null); then
    health="$fallback_rec"
fi
machine=$(cat "${EDGECLOUD_MACHINE_ID_FILE:-/var/lib/edgecloud-experiment/machine-id}" 2>/dev/null || true)
if [[ "$machine" =~ ^[a-f0-9]{32}$ ]] && raw=$(kubectl --kubeconfig=/etc/kubernetes/kubelet.conf --request-timeout=5s get node "$machine" --ignore-not-found -o json 2>/dev/null);then
    if [[ -z "$raw" ]];then node='{"exists":false,"ready":false}';else
        node=$(jq -ce 'select((.status|type)=="object")|{exists:true,ready:any(.status.conditions[]?;.type=="Ready" and .status=="True"),schedulable:((.spec.unschedulable//false)|not),gpu_allocatable:(.status.allocatable["nvidia.com/gpu"]//"0"),allocatable:{cpu:(.status.allocatable.cpu//""),memory:(.status.allocatable.memory//""),ephemeral_storage:(.status.allocatable["ephemeral-storage"]//""),gpu:(.status.allocatable["nvidia.com/gpu"]//"0")},capacity:{cpu:(.status.capacity.cpu//""),memory:(.status.capacity.memory//""),ephemeral_storage:(.status.capacity["ephemeral-storage"]//""),gpu:(.status.capacity["nvidia.com/gpu"]//"0")},labels:((.metadata.labels//{})|with_entries(select(.key|startswith("nvidia.com/") or startswith("onthetaedgecloud.com/") or . == "kubernetes.io/arch" or . == "kubernetes.io/os"))),pressure:[.status.conditions[]?|select(.type|endswith("Pressure"))|{type,status}],taints:(.spec.taints//[])}' <<< "$raw" 2>/dev/null) || node=null
    fi
fi
recovery=$(jq -ce '{reason,action,budget_used,budget_limit,observed_unix}' "${EDGECLOUD_MONITOR_RECOVERY:-/var/lib/edgecloud-experiment/recovery/status.json}" 2>/dev/null) || recovery=null
if raw=$(timeout 4s nvidia-smi --query-gpu=utilization.gpu,memory.used,memory.total,temperature.gpu --format=csv,noheader,nounits 2>/dev/null);then
    gpu=$(jq -Rsc 'split("\n")[0]|split(",")|map(tonumber)|{utilization_percent:.[0],memory_used_mib:.[1],memory_total_mib:.[2],temperature_c:.[3]}' <<< "$raw" 2>/dev/null) || gpu=null
fi
if [[ -n "$rules" ]] && raw=$(timeout 5s crictl --runtime-endpoint unix:///run/containerd/containerd.sock pods -o json 2>/dev/null);then
    workloads=$(jq -ce --argjson rules "$rules" "$platform"'select((.items|type)=="array")|[.items[]|select(.state=="SANDBOX_READY")|select(platform(.metadata.namespace//""; .metadata.name//"")|not)|{uid:.metadata.uid,namespace:.metadata.namespace,created_unix:((.createdAt|tonumber)/1000000000|floor)}]' <<< "$raw" 2>/dev/null) || workloads=null
fi
if [[ -n "$rules" ]] && raw=$(timeout 5s crictl --runtime-endpoint unix:///run/containerd/containerd.sock ps -a -o json 2>/dev/null);then
    workload_containers=$(jq -ce --argjson rules "$rules" "$platform"'select((.containers|type)=="array")|[.containers[]|select(platform(.labels["io.kubernetes.pod.namespace"]//""; .metadata.name//"")|not)|{uid:.labels["io.kubernetes.pod.uid"],namespace:.labels["io.kubernetes.pod.namespace"],state,attempt:.metadata.attempt,created_unix:((.createdAt|tonumber)/1000000000|floor)}]|sort_by(.created_unix)|reverse|.[0:20]' <<< "$raw" 2>/dev/null) || workload_containers=null
    # Inspect up to three recent customer containers for termination status only.
    inspections='[]'
    while read -r cid;do
        [[ "$cid" =~ ^[a-f0-9]{64}$ ]] || continue
        if inspected=$(timeout 3s crictl --runtime-endpoint unix:///run/containerd/containerd.sock inspect -o json "$cid" 2>/dev/null);then
            details=$(jq -ce '.status|select(type=="object")|{uid:.labels["io.kubernetes.pod.uid"],state,exit_code:(if .state=="CONTAINER_EXITED" then .exitCode else null end),reason,started_at:.startedAt,finished_at:(if .state=="CONTAINER_EXITED" then .finishedAt else null end)}' <<< "$inspected" 2>/dev/null) || continue
            inspections=$(jq -c --argjson item "$details" '.+[$item]' <<< "$inspections")
        fi
    done < <(jq -r '[.containers[]|select(.labels["io.kubernetes.pod.namespace"]=="ondemand")]|sort_by(.createdAt)|reverse|.[0:3][]|.id' <<< "$raw" 2>/dev/null)
    if [[ "$workload_containers" != null ]];then
        workload_containers=$(jq -cn --argjson containers "$workload_containers" --argjson status "$inspections" '{containers:$containers,recent_status:$status}')
    fi
fi
sample=$(jq -cn --arg time "$iso" --argjson now "$now" --arg target "$hostname" --argjson dns "$dns_ok" --argjson ms "$dns_ms" --argjson https "$https" --argjson resolvers "$resolvers" --argjson health "$health" --argjson node "$node" --argjson recovery "$recovery" --argjson gpu "$gpu" --argjson workloads "$workloads" --argjson journal "$journal_events" --argjson containers "$workload_containers" \
    '{time:$time,observed_unix:$now,target:$target,dns:{ok:$dns,elapsed_ms:$ms,resolvers:$resolvers},https:$https,health:$health,node:$node,recovery:$recovery,gpu:$gpu,workloads:$workloads,workload_containers:$containers,journal_events:$journal,healthy:($dns and $https.ok and $health.connection_status=="complete" and $health.gpu_detected=="complete" and $health.gpu_verified=="complete" and $health.network_test=="complete" and $node.ready==true and $node.schedulable==true and (($node.gpu_allocatable//"0"|tonumber)>0) and $workloads!=null and $gpu!=null),alerts:[]}')
streak=0
if ! jq -e '.healthy' <<< "$sample" >/dev/null; then streak=$(( $(jq -r .streak <<< "$state") + 1 ));fi
sample=$(jq -c --argjson streak "$streak" --argjson valid "$state_valid" '.unhealthy_streak=$streak | .recovery_age_seconds=(if .recovery.observed_unix!=null then .observed_unix-.recovery.observed_unix else null end) | if (.recovery_age_seconds==null or .recovery_age_seconds>180 or .recovery_age_seconds<0) then .alerts += ["recovery_status_stale"] else . end | if $streak>=3 then .alerts += ["prolonged_unhealthy"] else . end | if .recovery.budget_used!=null and .recovery.budget_used>=.recovery.budget_limit then .alerts += ["recovery_budget_exhausted"] else . end | if $valid==false then .alerts += ["monitor_state_invalid"] else . end' <<< "$sample")
if [[ "$workloads" != null ]];then
    old=$(jq -c .workloads <<< "$state")
    while read -r item;do [[ -z "$item" ]] || event workload_seen "$item";done < <(jq -cn --argjson old "$old" --argjson new "$workloads" '$new[]|select(.uid as $uid|all($old[];.uid!=$uid))')
    while read -r item;do [[ -z "$item" ]] || event workload_absent "$item";done < <(jq -cn --argjson old "$old" --argjson new "$workloads" '$old[]|select(.uid as $uid|all($new[];.uid!=$uid))')
fi
if (( $(jq -r .last_sample <<< "$state")>0 && now-$(jq -r .last_sample <<< "$state")>120 ));then
    event observation_gap "$(jq -cn --argjson seconds "$((now-$(jq -r .last_sample <<< "$state")))" '{seconds:$seconds}')"
fi
previous=$(jq -c 'if has("healthy") then .healthy else null end' "$record_dir/status.json" 2>/dev/null || echo null)
current=$(jq -c .healthy <<< "$sample")
[[ "$previous" == "$current" ]] || event readiness_change "$(jq -c '{healthy,alerts}' <<< "$sample")"
# Readiness and event records exclude wallet, kubeconfig, pod arguments and payloads.
append "$record_dir/samples-$day.jsonl" "$sample"
last_snapshot=$(jq -r .last_snapshot <<< "$state")
if [[ "$state_valid" == true ]] && (( streak>=3 && now-last_snapshot>=3600 ));then
    # Snapshots preserve structured recent evidence; journal contents are deliberately
    # excluded because arbitrary log messages can carry credentials or customer data.
    # Use --slurpfile instead of --argjson so 120 JSONL samples never exceed Linux MAX_ARG_STRLEN.
    tail -n 120 "$record_dir/samples-$day.jsonl" | jq -sc . > "$record_dir/incidents/.recent.tmp" 2>/dev/null || printf '[]\n' > "$record_dir/incidents/.recent.tmp"
    tail -n 120 "$record_dir/events-$day.jsonl" 2>/dev/null | jq -sc . > "$record_dir/incidents/.events.tmp" 2>/dev/null || printf '[]\n' > "$record_dir/incidents/.events.tmp"
    if jq -n --argjson sample "$sample" --slurpfile recent "$record_dir/incidents/.recent.tmp" --slurpfile events "$record_dir/incidents/.events.tmp" \
        '{trigger:$sample,recent_samples:($recent[0]//[]),recent_events:($events[0]//[])}' > "$record_dir/incidents/$day-$now.json.tmp" 2>/dev/null; then
        mv "$record_dir/incidents/$day-$now.json.tmp" "$record_dir/incidents/$day-$now.json"
        last_snapshot=$now;event incident_snapshot "$(jq -cn --arg file "$day-$now.json" '{file:$file}')"
    else
        rm -f "$record_dir/incidents/$day-$now.json.tmp"
    fi
    rm -f "$record_dir/incidents/.recent.tmp" "$record_dir/incidents/.events.tmp"
fi
if [[ "$state_valid" == true ]];then
    jq -cn --argjson streak "$streak" --argjson snapshot "$last_snapshot" --argjson now "$now" --argjson old "$state" --argjson workloads "$workloads" '{streak:$streak,last_snapshot:$snapshot,last_sample:$now,workloads:(if $workloads==null then $old.workloads else $workloads end)}' > "$record_dir/state.json.tmp"
    mv "$record_dir/state.json.tmp" "$record_dir/state.json"
fi
printf '%s\n' "$sample" > "$record_dir/status.json.tmp";mv "$record_dir/status.json.tmp" "$record_dir/status.json"
# An additional 128 MiB ceiling may shorten retention during sustained incidents.
mapfile -t owned < <(find "$record_dir" -maxdepth 2 -type f \( -name 'samples-*.jsonl*' -o -name 'events-*.jsonl*' -o -path '*/incidents/*.json' \) -printf '%T@ %p\n' | sort -n | cut -d' ' -f2-)
total=0;for path in "${owned[@]}";do total=$((total+$(stat -c %s "$path")));done
for path in "${owned[@]}";do
    (( total>134217728 )) || break
    [[ "$path" != "$record_dir/samples-$day.jsonl" && "$path" != "$record_dir/events-$day.jsonl" ]] || continue
    size=$(stat -c %s "$path");rm -- "$path";total=$((total-size))
done
printf 'edgecloud monitor: healthy=%s alerts=%s\n' "$current" "$(jq -c .alerts <<< "$sample")"
