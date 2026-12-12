#!/bin/bash
set -euo pipefail

install -d -m 0755 /run /run/lock /run/systemd /run/systemd/resolve /var/lib/edgecloud-experiment /var/lib/dbus /etc/kubernetes/manifests /etc/kubernetes/node-feature-discovery/features.d /var/log/journal
chmod 1777 /tmp 2>/dev/null || true

boot_log=/var/lib/edgecloud-experiment/boot.log
log_boot() {
    printf '[%s] %s\n' "$(date -u +%FT%TZ)" "$*" >> "$boot_log"
}
log_boot "experiment-boot starting"

# This mount is rooted at the container's PRIVATE cgroup namespace.
# No host cgroup path is bind-mounted.
mount -o remount,rw /sys/fs/cgroup 2>/dev/null || true
if [ ! -s /var/lib/edgecloud-experiment/machine-id ]; then
    tr -d '-' < /proc/sys/kernel/random/uuid > /var/lib/edgecloud-experiment/machine-id
fi
id_value="$(tr -cd '0-9a-f' < /var/lib/edgecloud-experiment/machine-id | head -c 32)"
if [ "${#id_value}" -ne 32 ]; then
    log_boot "ERROR: invalid machine-id length (${#id_value})"
    echo "Refusing to boot without a 32-hex experiment machine-id." >&2
    exit 1
fi
printf '%s\n' "${id_value}" > /var/lib/edgecloud-experiment/machine-id
chmod 0600 /var/lib/edgecloud-experiment/machine-id
cp /var/lib/edgecloud-experiment/machine-id /etc/machine-id
chmod 0444 /etc/machine-id
cp /var/lib/edgecloud-experiment/machine-id /var/lib/dbus/machine-id
chmod 0444 /var/lib/dbus/machine-id
install -d -m 0700 /root/.edgecloud
# Share mounts only among descendants of this private mount namespace.
mount --make-rshared /
# Vendor route discovery accepts DHCP/kernel metadata; gateway is unchanged.
gateway=""; interface=""
read -r _ _ gateway _ interface _ < <(ip -4 route show default 2>/dev/null || true) || true
if [ -n "${gateway}" ] && [ -n "${interface}" ]; then
    ip route replace default via "$gateway" dev "$interface" proto dhcp || log_boot "WARN: could not re-add default route via ${gateway} dev ${interface}"
else
    log_boot "WARN: no default route at boot; leaving routing untouched"
fi
/usr/local/sbin/experiment-dns
install -d -m 0755 /run/systemd /run/systemd/resolve
cp /etc/resolv.conf /run/systemd/resolve/resolv.conf
chmod 0644 /run/systemd/resolve/resolv.conf
# Kubelet's kernel-log reader has no isolated kernel stream. OOM log events
# are unavailable; cgroup enforcement and runtime termination status remain.
if [ ! -e /dev/kmsg ]; then ln -s /dev/null /dev/kmsg; fi
# Private compatibility values, NOT changes to actual global kernel behavior.
# Keep the host's kernel settings read-only and unchanged.
install -d -m 0755 /run/edgecloud-kernel-view
for item in vm/overcommit_memory:1 kernel/panic:10 kernel/panic_on_oops:1; do
    path=${item%:*}; value=${item#*:}; name=${path//\//_}
    printf '%s\n' "$value" > "/run/edgecloud-kernel-view/$name"
    chmod 0444 "/run/edgecloud-kernel-view/$name"
    umount "/proc/sys/$path" 2>/dev/null || true
    mount --bind "/run/edgecloud-kernel-view/$name" "/proc/sys/$path"
    mount -o remount,bind,ro "/proc/sys/$path"
done
# Kubeadm SystemVerification preflight reads /boot/config-$(uname -r) inside the container.
target_kconfig="/boot/config-$(uname -r)"
if [ ! -r "${target_kconfig}" ]; then
    install -d -m 0755 /boot
    cat > "${target_kconfig}" <<'EOF'
CONFIG_NAMESPACES=y
CONFIG_NET_NS=y
CONFIG_PID_NS=y
CONFIG_IPC_NS=y
CONFIG_UTS_NS=y
CONFIG_CGROUPS=y
CONFIG_CGROUP_CPUACCT=y
CONFIG_CGROUP_DEVICE=y
CONFIG_CGROUP_FREEZER=y
CONFIG_CGROUP_PIDS=y
CONFIG_CGROUP_SCHED=y
CONFIG_CPUSETS=y
CONFIG_MEMCG=y
CONFIG_INET=y
CONFIG_EXT4_FS=y
CONFIG_PROC_FS=y
CONFIG_NETFILTER_XT_TARGET_REDIRECT=m
CONFIG_NETFILTER_XT_MATCH_COMMENT=m
CONFIG_NETFILTER_XT_MATCH_MULTIPORT=m
CONFIG_NETFILTER_XT_TARGET_MASQUERADE=m
CONFIG_FAIR_GROUP_SCHED=y
CONFIG_CFS_BANDWIDTH=y
CONFIG_OVERLAY_FS=m
CONFIG_BLK_DEV_DM=y
CONFIG_SECCOMP=y
CONFIG_SECCOMP_FILTER=y
CONFIG_BPF=y
CONFIG_CGROUP_BPF=y
CONFIG_BPF_SYSCALL=y
EOF
    chmod 0644 "${target_kconfig}"
fi
# Preserve vendor-generated service credentials across deliberate recreation.
if [ -s /root/.edgecloud/experiment-service-script.sh ]; then
    install -m 0700 /root/.edgecloud/experiment-service-script.sh /usr/local/sbin/edgecloud-service-script.sh
    systemctl enable edgecloud.service
    log_boot "restored experiment-service-script.sh"
fi
if [ -s /root/.edgecloud/experiment-containerd.toml ]; then
    install -m 0600 /root/.edgecloud/experiment-containerd.toml /etc/containerd/config.toml
    log_boot "restored experiment-containerd.toml"
fi
if [ -s /root/.edgecloud/config.yaml ] && grep -qE "^[[:space:]]*address:[[:space:]]*[\"']?0\\.0\\.0\\.0[\"']?[[:space:]]*$" /root/.edgecloud/config.yaml; then
    sed -i -E "s/^([[:space:]]*address:[[:space:]]*)[\"']?0\\.0\\.0\\.0[\"']?[[:space:]]*$/\\1127.0.0.1/" /root/.edgecloud/config.yaml
    log_boot "reconciled /root/.edgecloud/config.yaml rpc.address -> 127.0.0.1"
fi
# Reconcile kubelet node-ip, hostname-override, and client cert symlink when booting a recreated/migrated container.
primary_ip="$(ip -4 route show default | awk '{for (i = 1; i <= NF; i++) if ($i == "src") {print $(i+1); exit}}' | head -n 1 || true)"
if [ -z "${primary_ip}" ]; then
    primary_ip="$(hostname -I 2>/dev/null | awk '{print $1}' || true)"
fi
if [ -n "${primary_ip}" ] && [ -s /var/lib/kubelet/kubeadm-flags.env ]; then
    sed -i -E "s/--node-ip=[^ \"']+/--node-ip=${primary_ip}/g; s/--hostname-override=[^ \"']+/--hostname-override=${id_value}/g" /var/lib/kubelet/kubeadm-flags.env || true
fi
if [ -n "${primary_ip}" ] && [ -s /root/.edgecloud/kubeadm_join_config.yaml ]; then
    sed -i -E "s/(node-ip:[[:space:]]*\")[^\"]+(\")/\1${primary_ip}\2/g" /root/.edgecloud/kubeadm_join_config.yaml || true
fi
if [ -d /var/lib/kubelet/pki ] && [ ! -e /var/lib/kubelet/pki/kubelet-client-current.pem ]; then
    latest_pem="$(ls -1 /var/lib/kubelet/pki/kubelet-client-*.pem 2>/dev/null | grep -v 'kubelet-client-current.pem' | sort | tail -n 1 || true)"
    if [ -n "${latest_pem}" ]; then
        ln -sf "${latest_pem}" /var/lib/kubelet/pki/kubelet-client-current.pem
        log_boot "repaired kubelet-client-current.pem -> ${latest_pem}"
    fi
fi
rm -f /etc/systemd/system/kubelet.service.d/20-experiment-limits.conf /var/lib/edgecloud-experiment/kubelet-limits.env
/usr/local/sbin/experiment-kubelet-limits
log_boot "ready for /sbin/init: machine_id=${id_value} primary_ip=${primary_ip:-unknown} kubelet_args=$(cat /etc/default/kubelet 2>/dev/null || true)"
exec /sbin/init
