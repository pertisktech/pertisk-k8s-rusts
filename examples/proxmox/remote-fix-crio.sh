#!/usr/bin/env bash
# Run on each node: install/configure CRI-O + systemd units for pertisk-k8s-rusts.
set -euo pipefail

CRIO_VER=${CRIO_VER:-1.37}

sudo mkdir -p /var/log/k8s-rust /etc/kubernetes /etc/cni/net.d /opt/cni/bin /etc/crio/crio.conf.d

sudo tee /etc/yum.repos.d/cri-o.repo >/dev/null <<EOF
[isv_cri-o_stable_v${CRIO_VER}]
name=CRI-O v${CRIO_VER} stable
baseurl=https://download.opensuse.org/repositories/isv:/cri-o:/stable:/v${CRIO_VER}/rpm/
enabled=1
gpgcheck=1
gpgkey=https://download.opensuse.org/repositories/isv:/cri-o:/stable:/v${CRIO_VER}/rpm/repodata/repomd.xml.key
EOF

sudo rpm --import \
  "https://download.opensuse.org/repositories/isv:/cri-o:/stable:/v${CRIO_VER}/rpm/repodata/repomd.xml.key" \
  2>/dev/null || true

sudo dnf install -y cri-o 2>&1 | tail -n 8
sudo dnf install -y containernetworking-plugins 2>&1 | tail -n 5 || true

# Empty until Cilium writes its conflist (avoid default bridge race).
sudo rm -f /etc/cni/net.d/* 2>/dev/null || true

# AlmaLinux 10 is unified cgroup2 — use systemd (cgroupfs breaks pause → exit 255).
# drop_infra_ctr=false: with drop_infra_ctr, hostNetwork sandboxes go NotReady and
# CreateContainer fails with "sandbox was stopped".
sudo tee /etc/crio/crio.conf.d/99-pertisk.conf >/dev/null <<'EOF'
[crio.runtime]
cgroup_manager = "systemd"
conmon_cgroup = "system.slice"
default_runtime = "runc"
drop_infra_ctr = false
[crio.network]
network_dir = "/etc/cni/net.d/"
plugin_dirs = ["/opt/cni/bin/", "/usr/libexec/cni/"]
EOF
# CRI-O + pause on these Alma images currently needs permissive during bootstrap.
sudo setenforce 0 2>/dev/null || true
sudo sed -i 's/^SELINUX=enforcing/SELINUX=permissive/' /etc/selinux/config 2>/dev/null || true

sudo systemctl disable --now containerd 2>/dev/null || true
sudo systemctl enable --now crio

sudo tee /etc/crictl.yaml >/dev/null <<'EOF'
runtime-endpoint: unix:///var/run/crio/crio.sock
image-endpoint: unix:///var/run/crio/crio.sock
timeout: 20
pull-image-on-create: false
EOF

sudo tee /etc/systemd/system/kube-apiserver.service >/dev/null <<'EOF'
[Unit]
Description=Kubernetes API Server (pertisk-k8s-rusts)
After=network-online.target
Wants=network-online.target
[Service]
ExecStart=/usr/local/bin/kube-apiserver --root-dir /etc/kubernetes --bind [::]:6443 --allow-tcp
Restart=always
RestartSec=2
CPUQuota=200%
MemoryMax=3G
MemoryHigh=2500M
StandardOutput=append:/var/log/k8s-rust/kube-apiserver.log
StandardError=append:/var/log/k8s-rust/kube-apiserver.log
[Install]
WantedBy=multi-user.target
EOF

sudo tee /etc/systemd/system/kube-api-gateway.service >/dev/null <<'EOF'
[Unit]
Description=Kubernetes API TCP gateway (HTTP/2 to HTTP/3) — DISABLED by default
After=kube-apiserver.service
Wants=kube-apiserver.service
[Service]
ExecStart=/usr/local/bin/kube-api-gateway --root-dir /etc/kubernetes --listen [::]:6443 --upstream 127.0.0.1:6443 --kubeconfig /etc/kubernetes/admin.conf
Restart=always
RestartSec=2
CPUQuota=100%
MemoryMax=1G
StandardOutput=append:/var/log/k8s-rust/kube-api-gateway.log
StandardError=append:/var/log/k8s-rust/kube-api-gateway.log
[Install]
WantedBy=multi-user.target
EOF
sudo systemctl disable kube-api-gateway 2>/dev/null || true

sudo tee /etc/systemd/system/kube-controller-manager.service >/dev/null <<'EOF'
[Unit]
Description=Kubernetes Controller Manager (pertisk-k8s-rusts)
After=kube-apiserver.service
Wants=kube-apiserver.service
[Service]
ExecStart=/usr/local/bin/kube-controller-manager --kubeconfig /etc/kubernetes/controller-manager.conf
Restart=always
RestartSec=2
StandardOutput=append:/var/log/k8s-rust/kube-controller-manager.log
StandardError=append:/var/log/k8s-rust/kube-controller-manager.log
[Install]
WantedBy=multi-user.target
EOF

sudo tee /etc/systemd/system/kube-scheduler.service >/dev/null <<'EOF'
[Unit]
Description=Kubernetes Scheduler (pertisk-k8s-rusts)
After=kube-apiserver.service
Wants=kube-apiserver.service
[Service]
ExecStart=/usr/local/bin/kube-scheduler --kubeconfig /etc/kubernetes/scheduler.conf
Restart=always
RestartSec=2
StandardOutput=append:/var/log/k8s-rust/kube-scheduler.log
StandardError=append:/var/log/k8s-rust/kube-scheduler.log
[Install]
WantedBy=multi-user.target
EOF

sudo tee /etc/systemd/system/kubelet.service >/dev/null <<'EOF'
[Unit]
Description=Kubernetes Kubelet (pertisk-k8s-rusts)
After=network-online.target crio.service
Wants=network-online.target crio.service
[Service]
Environment=PERTISK_CRI=cri-o
Environment=PATH=/usr/local/bin:/usr/bin:/bin
ExecStart=/usr/local/bin/kubelet --root-dir /etc/kubernetes
Restart=always
RestartSec=2
StandardOutput=append:/var/log/k8s-rust/kubelet.log
StandardError=append:/var/log/k8s-rust/kubelet.log
[Install]
WantedBy=multi-user.target
EOF

sudo systemctl daemon-reload
sudo systemctl restart crio
sleep 2
systemctl is-active crio
rpm -q cri-o
crio --version | head -1
sudo /usr/local/bin/crictl info >/dev/null

sudo tee /etc/sysctl.d/99-pertisk-k8s.conf >/dev/null <<'EOF'
net.ipv4.ip_forward = 1
net.ipv6.conf.all.forwarding = 1
net.bridge.bridge-nf-call-iptables = 1
net.bridge.bridge-nf-call-ip6tables = 1
EOF
sudo sysctl --system >/dev/null 2>&1 || true
for m in br_netfilter overlay; do sudo modprobe "$m" 2>/dev/null || true; done
echo ok
