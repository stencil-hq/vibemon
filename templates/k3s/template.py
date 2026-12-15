"""`k3s`: a single-node Kubernetes cluster that is already up when a sandbox starts.

The build boots k3s with its packaged add-ons (CoreDNS, local-path-provisioner,
metrics-server, Traefik behind ServiceLB) and snapshots the VM once the node is
Ready and every add-on is up, so `Sandbox.create("k3s")` forks a running
cluster instead of starting one (k3s alone needs tens of seconds to get there).

- Ubuntu 24.04 with systemd as PID 1; k3s (version and sha256 pinned below) at
  `/usr/local/bin/k3s`, with `kubectl`, `crictl` and `ctr` linked to it, run by
  the enabled `k3s.service`. The start command starts it, so cold boots
  (volume mounts) bring the cluster back as well.
- `/etc/rancher/k3s/config.yaml` pins the node name `k3s` and the node IP
  `192.0.2.1` (TEST-NET-1, never routed) on the dummy interface `k3s0`, which
  `k3s.service` creates. A sandbox's eth0 address is not the build's (Linux
  forks get their own TAP lease), but the API server's advertised address,
  the `kubernetes` service endpoint, kubelet and flannel all live on `k3s0`,
  so the cluster keeps working in every fork.
- The kubeconfig `/etc/rancher/k3s/k3s.yaml` (`https://127.0.0.1:6443`) is
  world-readable and is the template's `KUBECONFIG`: `kubectl` works as `user`
  from `sandbox.commands.run`.

Every sandbox of one build shares the cluster CA, its keys and the node token
captured in the snapshot: the clusters are disposable dev clusters, not
separate trust domains. k3s issues its leaf certificates for 365 days from the
build and renews them only on restart, so rebuild the template within a year.

Needs the `kernel/` guest kernel (netfilter, VXLAN, bridge, cgroup v2).
"""

from pathlib import Path

from e2b import Template

CPU_COUNT = 2
MEMORY_MB = 2048

# https://github.com/k3s-io/k3s/releases (sha256 from the release's
# sha256sum-<arch>.txt).
K3S_VERSION = "v1.37.2+k3s1"
K3S_SHA256 = {
    "amd64": "265b3ee6a3198ef14033c63ef46cbb32370d83795199fb6d1b01f21575eddbda",
    "arm64": "a779ccf1e5e2e33a62f5a29c2f1c0bbf99431e100579d4c10f0aa0742a6aa84b",
}
KUBECONFIG = "/etc/rancher/k3s/k3s.yaml"

INSTALL_K3S = rf"""set -eu
arch="$(dpkg --print-architecture)"
case "$arch" in
  amd64) asset=k3s; sum={K3S_SHA256["amd64"]} ;;
  arm64) asset=k3s-arm64; sum={K3S_SHA256["arm64"]} ;;
  *) echo "unsupported architecture: $arch" >&2; exit 1 ;;
esac
apt-get update
apt-get install -y --no-install-recommends ca-certificates curl iproute2
rm -rf /var/lib/apt/lists/*
curl -fsSL -o /usr/local/bin/k3s \
  "https://github.com/k3s-io/k3s/releases/download/{K3S_VERSION.replace("+", "%2B")}/$asset"
echo "$sum  /usr/local/bin/k3s" | sha256sum -c -
chmod 0755 /usr/local/bin/k3s
for tool in kubectl crictl ctr; do ln -sf k3s /usr/local/bin/$tool; done

mkdir -p /etc/rancher/k3s
cat > /etc/rancher/k3s/config.yaml <<'EOF'
node-name: k3s
node-ip: 192.0.2.1
flannel-iface: k3s0
write-kubeconfig-mode: "0644"
EOF

cat > /usr/local/bin/k3s-iface <<'EOF'
#!/bin/sh
# ExecStartPre of k3s.service: the dummy interface k3s0 with the node IP, which
# stays put when the sandbox's eth0 address changes.
set -eu
ip link show k3s0 >/dev/null 2>&1 || ip link add k3s0 type dummy
ip addr replace 192.0.2.1/32 dev k3s0
ip link set k3s0 up
EOF
chmod 0755 /usr/local/bin/k3s-iface

cat > /etc/systemd/system/k3s.service <<'EOF'
[Unit]
Description=Lightweight Kubernetes
Documentation=https://k3s.io

[Service]
Type=notify
KillMode=process
Delegate=yes
LimitNOFILE=1048576
LimitNPROC=infinity
LimitCORE=infinity
TasksMax=infinity
TimeoutStartSec=0
Restart=always
RestartSec=5s
ExecStartPre=/usr/local/bin/k3s-iface
ExecStart=/usr/local/bin/k3s server

[Install]
WantedBy=multi-user.target
EOF
systemctl enable k3s.service
"""

# Ready command: the node is Ready and every packaged add-on is up. Resources
# are named, not `--all`: Traefik's deployment appears only once its Helm job
# has run, and ServiceLB's pods once Traefik's service exists; until then
# `kubectl wait` fails and the snapshot waits.
INSTALL_READY = rf"""set -eu
cat > /usr/local/bin/k3s-ready <<'EOF'
#!/bin/sh
set -eu
export KUBECONFIG={KUBECONFIG}
kubectl wait --timeout=1s --for=condition=Ready node/k3s >/dev/null
kubectl -n kube-system wait --timeout=1s --for=condition=Available \
  deploy/coredns deploy/local-path-provisioner deploy/metrics-server deploy/traefik >/dev/null
kubectl -n kube-system wait --timeout=1s --for=condition=Ready pod \
  -l svccontroller.k3s.cattle.io/svcname=traefik >/dev/null
EOF
chmod 0755 /usr/local/bin/k3s-ready
"""


def make_template():
    return (
        Template(file_context_path=Path(__file__).parent)
        .from_image("ubuntu:24.04")
        .run_cmd(INSTALL_K3S, user="root")
        .run_cmd(INSTALL_READY, user="root")
        .set_envs({"KUBECONFIG": KUBECONFIG})
        .set_user("user")
        .set_workdir("/home/user")
        # The template snapshot is taken with the cluster up.
        .set_start_cmd("sudo systemctl start k3s.service", "/usr/local/bin/k3s-ready")
    )
