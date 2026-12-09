# k8s-upgrade

一个轻量、配置驱动、可恢复的 Kubernetes kubeadm 升级编排 CLI。

它不重新实现 Kubernetes：升级动作仍然由 `kubeadm`、`kubectl`、`kubelet`、`apt-get`、`etcdctl` 完成。本工具负责：

- 版本链与升级路径校验（单 Minor 推进，禁止跨 Minor）。
- 多 Master / Worker 的执行顺序与故障停止。
- APT 国内源切换、精确包版本解析、安装与 hold 管理。
- etcd 健康检查与快照（helper Pod，自带校验）。
- drain / uncordon、kubelet 升级与 Ready 等待。
- 四态健康检查（PASS / FAIL / SKIPPED / NOT_CHECKED）。
- 磁盘状态持久化、文件锁、断点续跑。
- Markdown / JSON 升级报告。

> 第一版只支持 Ubuntu / Debian、软件包方式安装的 kubelet、`kubeadm` 集群、root SSH、串行 Worker。

---

## 1. 安全模型

设计上宁可停下来，也不猜：

| 场景 | 行为 |
|---|---|
| 任一预检阻断项失败 | 不进入执行，退出码 3 |
| 多 Master 集群直连单台 Master 的 API endpoint | 默认阻断；仅设置 `KUBECONFIG_ENDPOINT_POLICY=allow-direct-control-plane` 才降为明确警告，不提供自动故障转移 |
| etcd 不满足 quorum / 全员健康策略 | 阻断 |
| etcd 快照失败或校验失败 | 阻断，未修改任何节点 |
| APT 仓库在审批后发生变化 | 停止，不采用新版本 |
| drain 失败（含 PDB） | 停止，不绕过 PDB、不自动 uncordon |
| kubelet 重启失败 / Node 未 Ready | 保持节点封锁，停止后续节点 |
| 真实状态无法判定（例如节点被外部 cordon） | 停止并标记 `NeedsAttention`，绝不猜测 |
| 中断（Ctrl+C / SSH 断开） | 持久化当前步骤，不 uncordon |
| 任意失败 | 不自动降级 Kubernetes，不自动恢复 etcd |

`kubectl drain` 始终使用 eviction API，默认不加 `--force`、不删除 EmptyDir 数据。

---

## 2. 环境要求

- 运行主机：Linux 或 macOS（Windows 可用于开发与交叉编译）。
- 本机安装 `kubectl`，版本与集群 API Server 相差不超过 1 个 Minor。
- 本机安装 `ssh`。
- 所有节点允许 root 用密钥登录，且主机密钥已写入 `known_hosts`。
  - 工具始终使用 `StrictHostKeyChecking=yes`，不会自动信任未知主机。
  - 未知主机密钥时会输出 `ssh-keyscan` / `ssh-keygen` 指纹核验命令；必须通过服务器控制台、资产系统等可信渠道独立比对后，才可将已核验的候选 key 加入配置的 `known_hosts`。不能仅凭网络扫描结果建立信任。
- kubeconfig 的 server 默认应使用稳定 VIP / 负载均衡地址。
  - 对没有稳定入口的存量多 Master 集群，可显式设置 `KUBECONFIG_ENDPOINT_POLICY=allow-direct-control-plane`；预检会输出降级风险和执行建议，但 kup 不会自动切换 API Server，也不提供 API 高可用。
- 每个节点已存在 Kubernetes APT keyring（工具不会自动下载 GPG key）。
- operator 的 kubeconfig 需要能在 `kube-system` 创建/删除 Pod 并 exec（用于 etcd 快照 helper Pod）。
- 节点需要 `/var/backups/k8s-upgrade` 可写（不存在时 helper Pod 会创建，类型 `DirectoryOrCreate`）。

---

## 3. 构建

```bash
go build ./...
make build              # bin/k8s-upgrade
make build-linux        # bin/k8s-upgrade-linux-amd64
make test
```

Go 版本：1.24+。直接依赖仅有 `cobra`、`godotenv`、`yaml.v3`。

---

## 4. 快速开始

```bash
cp .env.example .env
$EDITOR .env
$EDITOR configs/inventory.yaml

k8s-upgrade config validate
k8s-upgrade cluster info
k8s-upgrade preflight
k8s-upgrade plan --version 1.34.13

# 仅演练，不产生任何修改
k8s-upgrade run --version 1.34.13 --dry-run

# 正式执行（需要 .env 中 EXECUTION_MODE=run 或显式 --execute）
k8s-upgrade run --version 1.34.13 --execute
```

执行前会展示完整计划，并要求手工输入目标版本号确认（`--yes` 可跳过，`REQUIRE_STAGE_APPROVAL=false` 可全局关闭）。

完成一个 Minor 后，工具不会自动进入下一个 Minor。需要人工再次执行：

```bash
k8s-upgrade run --version 1.35.11
```

`EXPECTED_CURRENT_VERSION` 始终填写版本链的原始起点（例如 `1.33.13`），
第二个阶段的起始版本由 `UPGRADE_VERSIONS` 自动推导为 `1.34.13`，无需修改 `.env`。

---

## 5. 命令

| 命令 | 说明 | 是否修改集群 |
|---|---|---|
| `config validate` | 校验 `.env` 与 `inventory.yaml` | 否 |
| `cluster info` | 展示 API Server、节点、Cilium 状态 | 否 |
| `preflight` | 完整只读预检（操作系统、版本、APT、etcd、Cilium 等） | 否（APT 使用隔离缓存） |
| `plan --version X` | 预检并输出升级计划（节点顺序、精确包版本、风险） | 否 |
| `run --version X --dry-run` | 等价于预检 + 计划 | 否 |
| `run --version X` | 按 `EXECUTION_MODE` 执行；preflight 模式下只做计划 | 取决于模式 |
| `run --version X --execute` | 正式执行 | 是 |
| `resume --version X` | 对账真实状态后继续；只读观测遇到瞬时错误时自动有界重试 | 是 |
| `reconcile --version X --node N --step S ...` | 人工核对远程变更结果后解除不确定步骤的恢复阻断 | 仅修改本地状态 |
| `status` | 当前阶段、步骤证据与人工协调记录 | 否 |
| `history` | 历史阶段列表 | 否 |
| `report --version X` | 重新生成 Markdown / JSON 报告 | 否 |

全局参数：`--env-file`、`--inventory`、`--state-dir`、`--log-dir`、`--kubeconfig`、`--context`、`--yes`、`-v`。

退出码：

| 码 | 含义 |
|---|---|
| 0 | 成功 |
| 1 | 执行失败 |
| 2 | 用法 / 配置错误 |
| 3 | 预检阻断 |
| 4 | 被中断 |
| 5 | 锁 / 状态冲突 |
| 6 | 状态未知，需要人工介入 |

---

## 6. 升级流程（单个 Minor）

```text
预检（只读；降级 API 入口模式会额外输出执行建议）
  ↓
计划 + 人工确认
  ↓
etcd 快照 + etcdutl 校验 + SHA256
  ↓
所有节点切换到目标 Minor 的 APT 源，解析精确包版本
  ↓
Master-1：kubeadm upgrade apply
Master-2..n：kubeadm upgrade node
  ↓
断言所有 kube-apiserver 均为目标版本 + etcd/readyz 健康
  ↓
逐个 Master：drain → 升级 kubelet/kubectl → 重启 → Ready → 健康门禁 → uncordon → 连续健康观察窗口
  ↓
逐个 Worker：安装 kubeadm → kubeadm upgrade node → drain → 升级 kubelet/kubectl → 重启 → Ready → 健康门禁 → uncordon → 更长的连续健康观察窗口
  ↓
全局验收（API、节点、CNI、CoreDNS、Gateway、工作负载、可选 DNS 探针）
  ↓
报告
```

要点：

- 只有第一个 Control Plane 执行 `kubeadm upgrade apply`。
- 所有 apiserver 升级完成前不升级 kubelet（符合 Version Skew Policy）。
- 同一时刻只有一个 Master 处于升级状态；同一时刻只有一个 etcd 成员被操作。
- Worker 严格串行，上一台通过全部验收和连续健康观察窗口后才开始下一台。
- 每台控制面节点操作后默认要求 2 分钟持续健康；每台 Worker drain/驱逐 Pod 后默认要求 5 分钟持续健康。
- 稳定窗口每 15 秒复查一次 API Server、etcd、Node Ready、CNI Agent、CoreDNS 和配置的 `HEALTH_NAMESPACES` 工作负载；任一阻断检查回退都会重置稳定窗口。
- 健康状态无法在 `NODE_RECOVERY_TIMEOUT` 内恢复时，阶段停止，不会继续操作下一台节点。默认恢复上限为 20 分钟。
- 原本就处于 `SchedulingDisabled` 的节点不会被 uncordon。

---

## 7. 状态与续跑

```text
state/<cluster>/
├── upgrade.lock
├── current.json
└── stages/<target>.json
```

每个节点记录步骤状态：`RepoConfigured → PackagesVerified → KubeadmInstalled → KubeadmUpgraded → Drained → KubeletInstalled → KubeletRestarted → NodeReady → Verified → Uncordoned`。

`resume` 不按“上次执行到哪”续跑，而是：

1. 读取状态文件；
2. 重新查询集群真实状态（节点版本、可调度状态、etcd、readyz）；
3. 对每个步骤执行只读 `Verify`：
   - 已满足 → 跳过；
   - 记录成功但现实不符 → 使该步骤及后续失效，重新执行；
   - 未知 → 停止，退出码 6；
   - 只读查询出现 TLS handshake timeout、连接重置、429/5xx 等瞬时故障 → 指数退避重试（最多 5 次、总计不超过 75 秒）；Forbidden、NotFound、解析错误等确定性错误不重试。
4. 只读查询允许自动重试；APT、kubeadm、drain、restart、uncordon 等变更命令不自动重放。若变更步骤在 kup 退出时仍为 `Running`，续跑将按不确定结果阻断，而不是猜测操作已经完成。

对于 SSH 断连或进程异常退出导致的变更结果不确定，必须先在节点上确认远程进程已退出、检查实际包/集群状态，再显式记录协调：

```bash
k8s-upgrade reconcile --version 1.34.13 \\
  --node cp-1 --step KubeadmInstalled \\
  --confirm-remote-complete \\
  --note "确认 apt/dpkg 已退出，目标包版本与 hold 状态已核对"
k8s-upgrade resume --version 1.34.13
```

`reconcile` 不会把步骤直接标记成功；它只清除该步骤及后续步骤的旧状态，下一次 `resume` 仍必须先验证真实后置条件。此命令只用于已经完成人工核对的不确定操作，普通失败不能借此绕过。

APT 只临时解除本次安装目标包中当前已 hold 的包；安装结束后按 `K8S_HOLD_MODE` 恢复并验证 hold 策略。非目标包不会被更改。若 SSH 结果不确定，工具不会在远端 apt 可能仍运行时追加 hold 命令。

状态文件采用原子写入（临时文件 + fsync + rename），保留 `.bak`；主文件损坏时自动回退，双损坏则拒绝恢复。

进程级锁使用 `flock`（Linux/macOS，进程退出自动释放）；Windows 开发环境使用 `O_EXCL` 兜底。

---

## 8. 日志与报告

```text
logs/<cluster>/<date>-<target>/
├── run.log
├── <node>.log
├── report.md
└── report.json
```

- 控制台使用本地时分秒 + 日志级别 + 消息 + 关键上下文，不输出 slog 的原始 `time=...` / `level=...` / `msg=...` 键值格式。
- `step starting/completed/already satisfied` 等事件保持一行展示；健康检查失败原因拆分为独立条目。
- `kubeadm upgrade plan` 的输出在控制台以缩进多行块展示；`kubeadm upgrade apply/node` 的长输出仅提示行数和对应节点日志文件，避免刷屏。
- 完整结构化事件仍保存为 JSON Lines：全局事件写入 `run.log`，节点事件和完整命令输出写入 `<node>.log`，控制台摘要不会丢弃排障证据。
- 每条命令记录 op、argv、退出码、耗时、stdout/stderr 尾部。
- 只读观测记录重试次数、退避等待与最终恢复/失败结果；变更操作不会自动重试。
- 自动脱敏 token / password / secret / 私钥块 / kubeconfig 内容。
- Markdown / JSON 报告包含节点步骤时间线、观测 evidence、错误和人工协调记录。

报告中的检查状态严格区分 `PASS`、`FAIL`、`SKIPPED`、`NOT_CHECKED`、`MANUAL`。未执行的检查永远不会显示为 PASS。

示例报告（**模拟集群**，不是真实升级证据）：

- [examples/demo/success/report.md](examples/demo/success/report.md)
- [examples/demo/resume/report.md](examples/demo/resume/report.md)
- [examples/demo/resume/failure/report.md](examples/demo/resume/failure/report.md)

生成方式：

```bash
make demo   # 运行模拟升级，写入 examples/demo/
```

---

## 9. 配置说明

完整字段见 [.env.example](.env.example) 与 [configs/inventory.yaml](configs/inventory.yaml)。

关键项：

| 变量 | 说明 |
|---|---|
| `EXPECTED_CURRENT_VERSION` | 版本链的原始起点（只在第一次升级时等于集群版本）；后续阶段的起点由版本链自动推导，与实际 API Server 不一致时阻断 |
| `UPGRADE_VERSIONS` | 目标链，严格递增、Minor 连续；每次只推进一个 |
| `SSH_KNOWN_HOSTS` | 严格主机密钥校验的 known_hosts 路径 |
| `KUBECONFIG_ENDPOINT_POLICY` | `ha-required`（默认）或 `allow-direct-control-plane`；后者仅允许已识别的 Master 直连并打印降级执行建议 |
| `K8S_APT_KEYRING` | 节点上已存在的 keyring，工具不自动下载 |
| `KUBEADM_SKIP_PHASES` | Cilium kube-proxy replacement 集群必须包含 `addon/kube-proxy` |
| `ETCD_REQUIRE_ALL_HEALTHY` | 默认 true；false 时降级为 quorum + leader |
| `ETCD_SNAPSHOT_METHOD` | `auto` / `helper-pod` / `host-etcdctl` |
| `K8S_HOLD_MODE` | `enforce`（默认）或 `restore` |
| `DRAIN_DELETE_EMPTYDIR_DATA` | 默认 false，EmptyDir 数据不会被删除 |
| `CONTROL_PLANE_COOLDOWN` | 控制面节点升级后的持续健康窗口，默认 2m |
| `WORKER_COOLDOWN` | Worker 驱逐 Pod 后的持续健康窗口，默认 5m |
| `NODE_RECOVERY_TIMEOUT` | 等待集群/工作负载恢复的上限，默认 20m |
| `NODE_RECOVERY_CHECK_INTERVAL` | 恢复检查间隔，默认 15s |
| `DNS_PROBE_IMAGE` | 未配置时 DNS 检查为 `NOT_CHECKED` |
| `HEALTH_NAMESPACES` | 升级后检查的监控/日志命名空间 |

Inventory 校验包括：节点名/地址唯一、至少一个 Control Plane、首个必须是 `first-control-plane`、节点名符合 DNS-1123、节点必须真实存在于集群、角色标签一致、允许节点级 SSH/drain 覆盖。

---


### 多 Master 单 API 入口的降级模式

如果当前有多个 control-plane 节点，但 kubeconfig 的 `server` 仍然指向某一台 Master（例如 `https://master01:6443`），默认预检会阻断。只有确认暂时无法配置 VIP / 负载均衡器，并接受单入口故障域后，才在 `.env` 中显式设置：

```bash
KUBECONFIG_ENDPOINT_POLICY=allow-direct-control-plane
```

该策略只放宽“kubeconfig 直连已识别 control-plane 节点”这一项。Inventory 与集群控制面身份不一致、endpoint 无法解析、URL 格式错误等情况仍然阻断。预检输出会明确列出：

- kubectl/API 请求仍然依赖同一个 endpoint，不会自动切换到其他 Master；
- endpoint 对应节点重启 kube-apiserver 时，API 操作可能暂时不可用；
- 应确保其他 Master 的 SSH / 带外访问可用，并将经过验证的 etcd 快照保存在集群外；
- 如果 endpoint 在 `NODE_RECOVERY_TIMEOUT` 内无法恢复，kup 会停止；人工恢复访问并确认 TLS SAN / 连通性后再执行 `resume`。

该模式是对存量拓扑的兼容，不代表集群具备 HA。长期建议仍然是增加稳定 API VIP / 负载均衡器，并让 kubeadm `controlPlaneEndpoint` 与 kubeconfig 使用同一个入口。

## 10. 已知限制（第一版）

- 只支持 root SSH；不支持 sudo 交互。
- 只支持串行 Worker（`WORKER_PARALLELISM=1`）。
- 不自动升级 containerd、Cilium、CoreDNS 版本、Prometheus、Envoy Gateway。
- 不自动回滚 Kubernetes，不自动恢复 etcd。
- 外部 etcd 模式要求 operator 主机安装 `etcdctl`/`etcdutl` 并提供证书路径。
- 快照 helper Pod 使用固定的节点目录 `/var/backups/k8s-upgrade`。
- DNS 探针需要预先准备一个包含 `nslookup` 的镜像；否则结果为 `NOT_CHECKED`。
- 主机名形式的 kubeconfig endpoint 无法与节点 IP 自动比对，需人工确认它指向 LB。
- Cilium 兼容表是内置静态数据；未知的 Kubernetes/Cilium 组合会报告 `NOT_CHECKED`，而不是猜测通过。

---

## 11. 测试

```bash
go test ./...
```

覆盖：

- 版本解析、版本链连续性、单步推进、Version Skew。
- 配置与 Inventory 校验（重复、角色、版本链、SSH、仓库 URL、跳过阶段白名单）。
- POSIX 命令转义、SSH 参数（严格主机密钥）、本地超时与退出码。
- `apt-cache policy` 解析与精确版本选择；held target package 的模拟放行、hold 还原与最终状态验证。
- 瞬时只读观测重试、Permanent 错误不重试。
- 状态原子写、损坏恢复、文件锁冲突、不确定步骤人工协调。
- 基于 FakeExecutor/FakeCluster 的完整编排：
  - 正常升级（3 Master + 2 Worker）；
  - drain 失败不 uncordon；
  - kubelet 重启失败后续跑；
  - 原本 cordon 的节点保持封锁；
  - 未知状态触发 `NeedsAttention`；
  - 快照失败在任何修改之前阻断；
  - etcd 不健康阻断预检；
  - 审批后仓库漂移阻断。

测试不会执行真实的 `drain`、`apt-get install` 或 `kubeadm upgrade`。

---

## 12. 目录结构

```text
cmd/k8s-upgrade/        CLI 入口
internal/cli/           命令、审批、退出码
internal/config/        .env + inventory 加载与校验
internal/version/       版本、版本链、skew
internal/executor/      本地 / SSH 执行器、POSIX 转义
internal/cluster/       kubectl 访问层
internal/repository/    APT 源与包管理
internal/etcd/          etcd 健康检查与快照
internal/health/        四态健康检查
internal/upgrade/       计划、预检、步骤、编排、对账
internal/state/         状态模型、原子存储、锁
internal/report/        Markdown / JSON 报告
internal/logger/        日志与脱敏
internal/fake/          确定性测试与演示替身
tools/demo/             模拟升级演示
docs/DESIGN.md          设计文档
```

---

## 13. 定位

**一个轻量、可靠、配置驱动、可恢复的 Kubernetes kubeadm 升级编排 CLI。**

它不试图成为通用运维平台，也不伪造成功：无法确定的状态会停止，无法执行的检查会标记为 `NOT_CHECKED`。