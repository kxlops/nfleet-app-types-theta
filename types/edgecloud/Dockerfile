FROM ubuntu@sha256:496754492fb28b4d3049432f2ca787449331e23fb14f0dd3fffea86bf5a93eb4

ARG DEBIAN_FRONTEND=noninteractive
ARG EDGECLOUD_DEB_URL=https://us-apt.pkg.dev/projects/theta-edge-cloud-releases/pool/network/edgecloud_0.1.30_amd64_6f63676cfaa76f2a6651254b2384141a.deb
ARG EDGECLOUD_DEB_SHA256=1d157013fa47808d2513030fb116100f2b3ece5e2b0b85ab02dbefd40a815ec4
ARG EDGECLOUD_BINARY_SHA256=4756d23f178ff181899adab4ed94d6c9aa65ec9b27eb8ffc5886bad4e54370be
ARG KUBE_VERSION=1.30.13-1.1
ARG CRI_TOOLS_VERSION=1.30.1-1.1
ARG KUBE_CNI_VERSION=1.4.0-1.1
ARG NVIDIA_TOOLKIT_VERSION=1.19.0-1

ENV container=docker \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN printf '#!/bin/sh\nexit 101\n' > /usr/sbin/policy-rc.d && chmod 0755 /usr/sbin/policy-rc.d

# gnupg stays: the edgecloud .deb Pre-Depends on it (with apt-transport-https, ca-certificates, curl).
# sudo stays although everything runs as root: when the edgecloud binary resets a node it shells out to
# 'sudo swapoff -a; sudo kubeadm reset --force; sudo systemctl restart containerd; ...'.
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    gnupg \
    jq \
    iproute2 \
    iptables \
    kmod \
    conntrack \
    ethtool \
    socat \
    ebtables \
    util-linux \
    procps \
    systemd \
    systemd-sysv \
    dbus \
    containerd \
    sudo \
    python3 \
    python3-yaml \
    python3-pexpect \
    logrotate \
    && rm -rf /var/lib/apt/lists/*

RUN install -d -m 0755 /etc/apt/keyrings \
    && curl -fsSL https://pkgs.k8s.io/core:/stable:/v1.30/deb/Release.key | gpg --dearmor -o /etc/apt/keyrings/kubernetes-apt-keyring.gpg \
    && curl -fsSL https://nvidia.github.io/libnvidia-container/gpgkey | gpg --dearmor -o /etc/apt/keyrings/nvidia-container-toolkit.gpg \
    && printf 'deb [signed-by=/etc/apt/keyrings/kubernetes-apt-keyring.gpg] https://pkgs.k8s.io/core:/stable:/v1.30/deb/ /\n' > /etc/apt/sources.list.d/kubernetes.list \
    && curl -fsSL https://nvidia.github.io/libnvidia-container/stable/deb/nvidia-container-toolkit.list \
      | sed 's#deb https://#deb [signed-by=/etc/apt/keyrings/nvidia-container-toolkit.gpg] https://#g' \
      > /etc/apt/sources.list.d/nvidia-container-toolkit.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends \
      cri-tools="${CRI_TOOLS_VERSION}" \
      kubeadm="${KUBE_VERSION}" \
      kubectl="${KUBE_VERSION}" \
      kubelet="${KUBE_VERSION}" \
      kubernetes-cni="${KUBE_CNI_VERSION}" \
      nvidia-container-toolkit-base="${NVIDIA_TOOLKIT_VERSION}" \
      libnvidia-container-tools="${NVIDIA_TOOLKIT_VERSION}" \
      libnvidia-container1="${NVIDIA_TOOLKIT_VERSION}" \
      nvidia-container-toolkit="${NVIDIA_TOOLKIT_VERSION}" \
    && rm -rf /var/lib/apt/lists/*

# The .deb's postinst/postrm only daemon-reload when systemd is running, so nothing needs masking here.
RUN curl -fsSL "${EDGECLOUD_DEB_URL}" -o /tmp/edgecloud.deb \
    && echo "${EDGECLOUD_DEB_SHA256}  /tmp/edgecloud.deb" | sha256sum -c - \
    && dpkg -i /tmp/edgecloud.deb \
    && rm -f /tmp/edgecloud.deb \
    && echo "${EDGECLOUD_BINARY_SHA256}  /usr/local/bin/edgecloud" | sha256sum -c - \
    && mkdir -p /etc/systemd/system/edgecloud.service.d /etc/systemd/system/kubelet.service.d /etc/containerd \
    && printf '[Service]\nRestart=on-failure\nRestartSec=30\n[Unit]\nStartLimitIntervalSec=600\nStartLimitBurst=3\n' > /etc/systemd/system/edgecloud.service.d/experiment.conf \
    && containerd config default > /etc/containerd/config.toml \
    && sed -i 's/SystemdCgroup = false/SystemdCgroup = true/g' /etc/containerd/config.toml \
    && nvidia-ctk runtime configure --runtime=containerd --set-as-default \
    && printf 'KUBELET_EXTRA_ARGS=--fail-swap-on=false\n' > /etc/default/kubelet

# Shutdown budget: every unit must finish stopping well inside Docker's stop_grace_period (180s), so
# the inner default is 30s and the three long-running services get an explicit 30s each. The journal
# and the vendor log were unbounded (2.6 GB / 39 MB observed on one host after 17 days).
RUN mkdir -p /etc/systemd/system.conf.d /etc/systemd/journald.conf.d /etc/systemd/system/containerd.service.d /etc/logrotate.d \
    && printf '[Manager]\nDefaultTimeoutStopSec=30s\n' > /etc/systemd/system.conf.d/10-nfleet-shutdown.conf \
    && printf '[Service]\nTimeoutStopSec=30s\n' > /etc/systemd/system/containerd.service.d/10-nfleet-shutdown.conf \
    && printf '[Service]\nTimeoutStopSec=30s\n' > /etc/systemd/system/kubelet.service.d/10-nfleet-shutdown.conf \
    && printf '[Service]\nTimeoutStopSec=30s\n' > /etc/systemd/system/edgecloud.service.d/10-nfleet-shutdown.conf \
    && printf '[Journal]\nStorage=persistent\nSystemMaxUse=256M\nSystemMaxFileSize=32M\nMaxRetentionSec=30day\n' > /etc/systemd/journald.conf.d/10-nfleet.conf \
    && printf '/var/log/edgecloud.log {\n  size 20M\n  rotate 4\n  compress\n  delaycompress\n  missingok\n  notifempty\n  copytruncate\n}\n' > /etc/logrotate.d/edgecloud

COPY boot.sh /usr/local/sbin/experiment-boot
COPY runc-wrapper.sh /usr/local/sbin/edgecloud-runc-wrapper
COPY kubelet-limits.sh /usr/local/sbin/experiment-kubelet-limits
COPY dns.sh /usr/local/sbin/experiment-dns
COPY recovery.sh /usr/local/sbin/experiment-recovery
COPY recovery.service /etc/systemd/system/edgecloud-recovery.service
COPY recovery.timer /etc/systemd/system/edgecloud-recovery.timer
COPY monitor.sh /usr/local/sbin/experiment-monitor
COPY monitor.service /etc/systemd/system/edgecloud-monitor.service
COPY monitor.timer /etc/systemd/system/edgecloud-monitor.timer
COPY shutdown.sh /usr/local/sbin/experiment-shutdown
COPY shutdown.service /etc/systemd/system/edgecloud-shutdown.service
COPY uncordon.sh /usr/local/sbin/experiment-uncordon
COPY uncordon.service /etc/systemd/system/edgecloud-uncordon.service

RUN chmod 0755 \
      /usr/local/sbin/experiment-boot \
      /usr/local/sbin/edgecloud-runc-wrapper \
      /usr/local/sbin/experiment-kubelet-limits \
      /usr/local/sbin/experiment-dns \
      /usr/local/sbin/experiment-recovery \
      /usr/local/sbin/experiment-monitor \
      /usr/local/sbin/experiment-shutdown \
      /usr/local/sbin/experiment-uncordon \
    && ln -sf /usr/local/sbin/experiment-recovery /usr/local/sbin/edgecloud-recovery \
    && ln -sf /usr/local/sbin/experiment-monitor /usr/local/sbin/edgecloud-monitor \
    && chmod 0644 \
      /etc/systemd/system/edgecloud-recovery.service \
      /etc/systemd/system/edgecloud-recovery.timer \
      /etc/systemd/system/edgecloud-monitor.service \
      /etc/systemd/system/edgecloud-monitor.timer \
      /etc/systemd/system/edgecloud-shutdown.service \
      /etc/systemd/system/edgecloud-uncordon.service \
    && install -d -m 0755 /usr/local/libexec /etc/systemd/system/timers.target.wants /etc/systemd/system/multi-user.target.wants \
    && if [ ! -e /usr/local/libexec/edgecloud-runc-real ]; then mv /usr/bin/runc /usr/local/libexec/edgecloud-runc-real; fi \
    && cp /usr/local/sbin/edgecloud-runc-wrapper /usr/bin/runc \
    && cp /usr/local/sbin/edgecloud-runc-wrapper /usr/sbin/runc \
    && chmod 0755 /usr/bin/runc /usr/sbin/runc \
    && for unit in \
      systemd-remount-fs.service \
      systemd-modules-load.service \
      systemd-sysctl.service \
      systemd-udevd.service \
      systemd-udev-trigger.service \
      systemd-resolved.service \
      systemd-timesyncd.service \
      systemd-networkd.service \
      systemd-firstboot.service \
      getty.target \
      console-getty.service \
      swap.target; do \
      ln -sf /dev/null "/etc/systemd/system/${unit}"; \
    done \
    && ln -sf /lib/systemd/system/containerd.service /etc/systemd/system/multi-user.target.wants/containerd.service \
    && ln -sf /lib/systemd/system/kubelet.service /etc/systemd/system/multi-user.target.wants/kubelet.service \
    && ln -sf /lib/systemd/system/edgecloud.service /etc/systemd/system/multi-user.target.wants/edgecloud.service \
    && ln -sf /etc/systemd/system/edgecloud-recovery.timer /etc/systemd/system/timers.target.wants/edgecloud-recovery.timer \
    && ln -sf /etc/systemd/system/edgecloud-monitor.timer /etc/systemd/system/timers.target.wants/edgecloud-monitor.timer \
    && ln -sf /etc/systemd/system/edgecloud-shutdown.service /etc/systemd/system/multi-user.target.wants/edgecloud-shutdown.service \
    && ln -sf /etc/systemd/system/edgecloud-uncordon.service /etc/systemd/system/multi-user.target.wants/edgecloud-uncordon.service \
    && ln -sf /lib/systemd/system/logrotate.timer /etc/systemd/system/timers.target.wants/logrotate.timer

STOPSIGNAL SIGRTMIN+3
ENTRYPOINT ["/usr/local/sbin/experiment-boot"]

