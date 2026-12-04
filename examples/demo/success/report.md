# Kubernetes Upgrade Report

> **SIMULATION** — this report was produced against a simulated cluster. It is not evidence of a real upgrade.

- **Cluster:** rtd-k8s
- **Stage:** 1.33.13 -> 1.34.13
- **From / To:** 1.33.13 → 1.34.13
- **Status:** COMPLETED
- **Started:** 2026-12-04T10:20:21Z
- **Finished:** 2026-12-04T10:20:24Z

## Control Plane

| Node | Previous | Current (kubelet) | Status |
|---|---|---|---|
| rtd-project-01 | 1.33.13 | 1.34.13 | Succeeded |
| rtd-project-02 | 1.33.13 | 1.34.13 | Succeeded |
| rtd-project-03 | 1.33.13 | 1.34.13 | Succeeded |

## Workers

| Node | Previous | Current (kubelet) | Status |
|---|---|---|---|
| rtd-project-04 | 1.33.13 | 1.34.13 | Succeeded |
| rtd-project-05 | 1.33.13 | 1.34.13 | Succeeded |

## Health Checks

| Check | Status | Detail |
|---|---|---|
| kube-proxy addon | PASS | absent and addon/kube-proxy is skipped |
| Cilium agents | PASS | 5/5 agents ready |
| Cilium datapath status | PASS | cilium-00000 |
| CiliumNode objects | PASS | 5 objects |
| Cilium operator | PASS | 1/1 ready |
| Cilium compatibility | PASS | Cilium 1.18.2 >= 1.18.0 (built-in compatibility table) |
| CoreDNS pods | PASS | 1/1 ready |
| CoreDNS service | PASS | kube-dns service exists |
| DNS resolution | NOT_CHECKED | DNS_PROBE_IMAGE is not configured; run the DNS check manually |
| Kubeconfig endpoint | PASS | https://10.0.0.100:6443 |
| etcd health | PASS | 3/3 members healthy, quorum 2, leader 1 |
| Gateway | PASS | 1 object(s) with expected conditions |
| GatewayClass | PASS | 1 object(s) with expected conditions |
| HTTPRoute | PASS | 1 object(s) with expected conditions |
| Inventory node (rtd-project-01) | PASS | 10.10.111.214 |
| Inventory node (rtd-project-02) | PASS | 10.10.111.215 |
| Inventory node (rtd-project-03) | PASS | 10.10.111.216 |
| Inventory node (rtd-project-04) | PASS | 10.10.111.217 |
| Inventory node (rtd-project-05) | PASS | 10.10.111.218 |
| kube-system pods | PASS | all pods ready |
| API server readyz | PASS | 3 checks passed |
| Node ready (rtd-project-01) | PASS | Ready, kubelet v1.34.13 |
| Node ready (rtd-project-02) | PASS | Ready, kubelet v1.34.13 |
| Node ready (rtd-project-03) | PASS | Ready, kubelet v1.34.13 |
| Node ready (rtd-project-04) | PASS | Ready, kubelet v1.34.13 |
| Node ready (rtd-project-05) | PASS | Ready, kubelet v1.34.13 |
| Preflight: current API server version | PASS | 1.33.13 |
| Package availability (rtd-project-01) | PASS | kubeadm=1.34.13-1.1, kubectl=1.34.13-1.1, kubelet=1.34.13-1.1 |
| Package availability (rtd-project-02) | PASS | kubeadm=1.34.13-1.1, kubectl=1.34.13-1.1, kubelet=1.34.13-1.1 |
| Package availability (rtd-project-03) | PASS | kubeadm=1.34.13-1.1, kubectl=1.34.13-1.1, kubelet=1.34.13-1.1 |
| Package availability (rtd-project-04) | PASS | kubeadm=1.34.13-1.1, kubectl=1.34.13-1.1, kubelet=1.34.13-1.1 |
| Package availability (rtd-project-05) | PASS | kubeadm=1.34.13-1.1, kubectl=1.34.13-1.1, kubelet=1.34.13-1.1 |
| CPU architecture (rtd-project-01) | PASS | x86_64 |
| cgroup (rtd-project-01) | PASS | cgroup2fs |
| Container runtime (rtd-project-01) | PASS | containerd active, CRI responsive |
| Disk space (rtd-project-01) | PASS | 50.0 GiB available |
| Time synchronization (rtd-project-01) | PASS | NTP synchronized |
| OS support (rtd-project-01) | PASS | ubuntu 22.04 (EOL 2027-04-30) |
| CPU architecture (rtd-project-02) | PASS | x86_64 |
| cgroup (rtd-project-02) | PASS | cgroup2fs |
| Container runtime (rtd-project-02) | PASS | containerd active, CRI responsive |
| Disk space (rtd-project-02) | PASS | 50.0 GiB available |
| Time synchronization (rtd-project-02) | PASS | NTP synchronized |
| OS support (rtd-project-02) | PASS | ubuntu 22.04 (EOL 2027-04-30) |
| CPU architecture (rtd-project-03) | PASS | x86_64 |
| cgroup (rtd-project-03) | PASS | cgroup2fs |
| Container runtime (rtd-project-03) | PASS | containerd active, CRI responsive |
| Disk space (rtd-project-03) | PASS | 50.0 GiB available |
| Time synchronization (rtd-project-03) | PASS | NTP synchronized |
| OS support (rtd-project-03) | PASS | ubuntu 22.04 (EOL 2027-04-30) |
| CPU architecture (rtd-project-04) | PASS | x86_64 |
| cgroup (rtd-project-04) | PASS | cgroup2fs |
| Container runtime (rtd-project-04) | PASS | containerd active, CRI responsive |
| Disk space (rtd-project-04) | PASS | 50.0 GiB available |
| Time synchronization (rtd-project-04) | PASS | NTP synchronized |
| OS support (rtd-project-04) | PASS | ubuntu 22.04 (EOL 2027-04-30) |
| CPU architecture (rtd-project-05) | PASS | x86_64 |
| cgroup (rtd-project-05) | PASS | cgroup2fs |
| Container runtime (rtd-project-05) | PASS | containerd active, CRI responsive |
| Disk space (rtd-project-05) | PASS | 50.0 GiB available |
| Time synchronization (rtd-project-05) | PASS | NTP synchronized |
| OS support (rtd-project-05) | PASS | ubuntu 22.04 (EOL 2027-04-30) |
| API server version (rtd-project-01) | PASS | v1.34.13 |
| API server version (rtd-project-02) | PASS | v1.34.13 |
| API server version (rtd-project-03) | PASS | v1.34.13 |
| HA API server skew | PASS | 3 API servers within one minor |
| Local kubectl skew | PASS | 1.33.13 |
| kubelet version (rtd-project-01) | PASS | 1.34.13 |
| kubelet version (rtd-project-02) | PASS | 1.34.13 |
| kubelet version (rtd-project-03) | PASS | 1.34.13 |
| kubelet version (rtd-project-04) | PASS | 1.34.13 |
| kubelet version (rtd-project-05) | PASS | 1.34.13 |
| Workloads in monitoring | PASS | 2/2 pods ready |

## etcd Backup

- Path: `examples\demo\success\backups\rtd-k8s\1.34.13\etcd-1_33_13-1_34_13-20261204T102022Z.db`
- SHA256: `177e953d185b6856dcb38e09884cfcbdacd99b9373dbc4e67e90104246b6466a`
- Size: 41 bytes
- Taken at: 2026-12-04T10:20:22Z
- Node: rtd-project-01
- Verified: true

## Result

All nodes successfully upgraded.
