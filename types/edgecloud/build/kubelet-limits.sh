#!/bin/bash
# Reserve resources outside this experiment; do not advertise the whole host.
set -euo pipefail

reconcile_live=0
if [[ "${1:-}" == "--reconcile-live" ]]; then
    reconcile_live=1
fi

if [[ -z "${EDGECLOUD_ADVERTISED_CPUS:-}" || -z "${EDGECLOUD_ADVERTISED_MEM_KIB:-}" || -z "${EDGECLOUD_ADVERTISED_STORAGE_KIB:-}" ]] && [[ -f /nfleet-node.json ]]; then
    read -r json_cpus json_mem_kib json_storage_kib < <(python3 -c '
import json
try:
    d = json.load(open("/nfleet-node.json"))
    app = d["application"]
    cpus = max(1, int(round(float(app.get("cpus", 8)))))
    mem_kib = max(4194304, int(app.get("memory_bytes", 17179869184)) // 1024)
    storage_kib = max(20971520, int(app.get("ephemeral_storage_gib", 256)) * 1024 * 1024)
    print(f"{cpus} {mem_kib} {storage_kib}")
except Exception:
    print("8 16777216 268435456")
' 2>/dev/null || echo "8 16777216 268435456")
    EDGECLOUD_ADVERTISED_CPUS="${EDGECLOUD_ADVERTISED_CPUS:-$json_cpus}"
    EDGECLOUD_ADVERTISED_MEM_KIB="${EDGECLOUD_ADVERTISED_MEM_KIB:-$json_mem_kib}"
    EDGECLOUD_ADVERTISED_STORAGE_KIB="${EDGECLOUD_ADVERTISED_STORAGE_KIB:-$json_storage_kib}"
fi

target_cpus="${EDGECLOUD_ADVERTISED_CPUS:-8}"
target_mem_kib="${EDGECLOUD_ADVERTISED_MEM_KIB:-16777216}"
target_storage_kib="${EDGECLOUD_ADVERTISED_STORAGE_KIB:-268435456}"

# Reserve 1 CPU and 1 GiB RAM inside the container budget for kube/system overhead
# (e.g. 8 CPU / 16 GiB container advertises 7 CPUs and 15 GiB allocatable RAM).
alloc_cpus=$(( target_cpus > 1 ? target_cpus - 1 : 1 ))
alloc_mem_kib=$(( target_mem_kib > 2097152 ? target_mem_kib - 1048576 : target_mem_kib ))

host_cpus=$(getconf _NPROCESSORS_ONLN)
mem_total=$(awk '/^MemTotal:/ {print $2}' /proc/meminfo)
# /proc/meminfo and nproc show the whole host. When Docker applies cpus/mem_limit to this container
# its private cgroup root carries them; use those so kube-reserved and eviction-hard reflect the real
# ceiling instead of a 62 GiB host figure that the pool OOM killer never lets kubelet reach.
cg_mem=$(cat /sys/fs/cgroup/memory.max 2>/dev/null || echo max)
if [[ "$cg_mem" =~ ^[0-9]+$ ]] && (( cg_mem / 1024 < mem_total )); then
    mem_total=$(( cg_mem / 1024 ))
fi
cg_quota=max; cg_period=100000
read -r cg_quota cg_period < <(cat /sys/fs/cgroup/cpu.max 2>/dev/null || echo "max 100000")
if [[ "$cg_quota" =~ ^[0-9]+$ && "$cg_period" =~ ^[0-9]+$ ]] && (( cg_period > 0 )); then
    cg_cpus=$(( (cg_quota + cg_period - 1) / cg_period ))
    if (( cg_cpus > 0 && cg_cpus < host_cpus )); then host_cpus=$cg_cpus; fi
fi
disk_total=$(df -Pk /var/lib/containerd | awk 'NR == 2 {print $2}')

cpu_reserve=$(( host_cpus > alloc_cpus ? host_cpus - alloc_cpus : 0 ))
mem_reserve=$(( mem_total > alloc_mem_kib ? mem_total - alloc_mem_kib : 0 ))
disk_reserve=$(( disk_total > target_storage_kib ? disk_total - target_storage_kib : 0 ))

# Override Kubelet's default percentage-based eviction thresholds (nodefs.available<10%,
# imagefs.available<15%) with absolute byte thresholds (10 GiB nodefs, 15 GiB imagefs)
# so multi-TB host disks do not trigger premature DiskPressure when >100 GiB is still free.
eviction_kib=$(( 10 * 1024 * 1024 ))
ten_pct_kib=$(( (disk_total + 9) / 10 ))
if (( ten_pct_kib < eviction_kib )); then
    eviction_kib=$ten_pct_kib
fi
min_alloc_kib=$(( 20 * 1024 * 1024 ))
max_disk_reserve=$(( disk_total > eviction_kib + min_alloc_kib ? disk_total - eviction_kib - min_alloc_kib : 0 ))
if (( disk_reserve > max_disk_reserve )); then
    disk_reserve=$max_disk_reserve
fi

# Reconcile Kubelet image GC thresholds based on ~35 GiB free space (clamped to 85..95% high, 80..90% low)
# instead of EdgeCloud's hardcoded 75%/70% (which triggers at 500 GB free on a 2 TB drive).
gc_high_free_kib=$(( 35 * 1024 * 1024 ))
if (( disk_total > gc_high_free_kib )); then
    gc_high_pct=$(( (disk_total - gc_high_free_kib) * 100 / disk_total ))
else
    gc_high_pct=85
fi
if (( gc_high_pct < 85 )); then gc_high_pct=85; fi
if (( gc_high_pct > 95 )); then gc_high_pct=95; fi
gc_low_pct=$(( gc_high_pct - 5 ))

before_hash=$(sha256sum /etc/default/kubelet /root/.edgecloud/00-kubelet.conf /var/lib/kubelet/config.yaml 2>/dev/null || true)

for kcfg in /root/.edgecloud/00-kubelet.conf /var/lib/kubelet/config.yaml; do
    if [[ -f "$kcfg" ]] && grep -q 'imageGCHighThresholdPercent:' "$kcfg" 2>/dev/null; then
        sed -i -E \
            -e "s/^([[:space:]]*imageGCHighThresholdPercent:[[:space:]]*)[0-9]+/\1${gc_high_pct}/" \
            -e "s/^([[:space:]]*imageGCLowThresholdPercent:[[:space:]]*)[0-9]+/\1${gc_low_pct}/" \
            "$kcfg" || true
    fi
done

eviction_hard="memory.available<100Mi,nodefs.available<10Gi,imagefs.available<15Gi,nodefs.inodesFree<5%,imagefs.inodesFree<5%"
rm -f /etc/systemd/system/kubelet.service.d/20-experiment-limits.conf /var/lib/edgecloud-experiment/kubelet-limits.env
printf 'KUBELET_EXTRA_ARGS="--fail-swap-on=false --kube-reserved=cpu=%s,memory=%sKi,ephemeral-storage=%sKi --eviction-hard=%s"\n' \
    "$cpu_reserve" "$mem_reserve" "$disk_reserve" "$eviction_hard" > /etc/default/kubelet

after_hash=$(sha256sum /etc/default/kubelet /root/.edgecloud/00-kubelet.conf /var/lib/kubelet/config.yaml 2>/dev/null || true)
if (( reconcile_live == 1 )) && [[ "$before_hash" != "$after_hash" ]]; then
    if systemctl is-active --quiet kubelet.service 2>/dev/null; then
        timeout 20s systemctl restart kubelet.service >/dev/null 2>&1 || true
    fi
fi
