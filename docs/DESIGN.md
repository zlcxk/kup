# k8s-upgrade 设计文档

> 版本：v0.1（设计评审稿）  
> 依据：`Technical PRD & AI Coding Implementation Specification`  
> 目标平台：Linux（operator 主机可运行于 Linux/macOS；Windows 仅用于开发与交叉编译）  
> 集群目标：Ubuntu/Debian + APT + kubeadm + 多 Master HA + Worker

---

## 0. 结论摘要

本工具是一个**升级编排器**，不是 Kubernetes 的替代实现。核心设计围绕三件事：

1. **版本链驱动的单 Minor 阶段**：每次 `run` 只推进一个 Minor 或一个 Patch，禁止跨 Minor。
2. **步骤级可验证状态机**：每个节点操作都抽象为 `Step{ Verify, Execute }`，续跑时先对真实状态求值，再决定是否执行。
3. **失败即停 + 不自动回滚**：任何阻断性检查失败都停止，不自动 uncordon、不自动降级、不自动恢复 etcd。

工具不引入 client-go、Ansible、数据库、消息队列。集群读取统一通过本机 `kubectl`（JSON 输出），远程写操作统一通过系统 `ssh`。

---

## 1. 技术拆解与关键决策

### 1.1 组件分层

| 层 | 包 | 职责 | 依赖方向 |
|---|---|---|---|
| 入口 | `internal/cli` | Cobra 命令、参数、交互确认、退出码 | → 所有下层 |
| 编排 | `internal/upgrade` | Plan 生成、阶段推进、节点步骤执行、续跑协调 | → state/cluster/executor/repository/etcd/health |
| 领域 | `internal/version` | 版本解析、版本链、skew 策略 | 无 |
| 执行 | `internal/executor` | 本地/SSH 命令执行、超时、输出采集 | 无 |
| 远端仓库 | `internal/repository` | APT 源渲染、包版本解析、安装、hold 管理 | → executor |
| 集群读取 | `internal/cluster` | kubectl 查询封装（Node/Pod/readyz）、drain/uncordon | → executor |
| etcd | `internal/etcd` | stacked/external 健康检查、快照、校验 | → executor/cluster |
| 健康 | `internal/health` | 检查注册表、K8s/Cilium/CoreDNS/Gateway/工作负载/DNS | → cluster/executor |
| 状态 | `internal/state` | 状态模型、原子存储、文件锁、阶段状态 | 无 |
| 报告 | `internal/report` | Markdown/JSON 报告渲染 | → state/cluster |
| 日志 | `internal/logger` | 结构化日志、分级、脱敏、节点分流 | 无 |
| 配置 | `internal/config` | `.env` + inventory 加载与校验 | → version |
| 测试替身 | `internal/fake` | FakeExecutor / FakeCluster / FakeHost（仅测试与 demo 工具引用） | → executor/cluster |

### 1.2 关键决策

**D1. 集群访问用 `kubectl` 子进程，不引入 client-go。**
理由：读取面小（nodes/pods/readyz/CRD），kubectl 输出稳定；避免 client-go 版本与目标集群版本耦合；便于用 FakeCluster 做确定性测试。代价：解析 JSON 需要自建精简结构体（只解析用到的字段）。

**D2. SSH 使用系统客户端，构造 argv 后做 POSIX 单引号转义，不拼接裸 shell 字符串。**
所有插值（版本、节点名、IP、端口、路径）先通过白名单正则校验，再转义。禁止 `StrictHostKeyChecking=no`。

**D3. etcd 快照优先使用 helper Pod（hostNetwork + hostPath），不依赖宿主机安装 etcdctl。**
kubeadm 的 etcd 镜像是 distroless，`kubectl cp` 不可用，所以采用 helper Pod 写宿主机目录 → `etcdutl snapshot status` 校验 → `ssh cat` 回传 operator 主机 → 本地 SHA256。宿主机已有 etcdctl/etcdutl 时可配置为直接使用。

**D4. APT 预检使用“隔离缓存”而不是修改真实源。**
preflight 阶段以 `-o Dir::Etc::sourcelist=<tmp> -o Dir::Etc::sourceparts=/dev/null -o Dir::State::Lists=<tmp>` 执行 update/policy，只写临时目录；真正的 `/etc/apt/sources.list.d/kubernetes.list` 只在审批后改写。

**D5. 包版本在“预检 → 计划”阶段解析为精确版本并写入状态，执行阶段按精确版本安装。**
避免仓库在预检与执行之间刷新导致版本漂移；解析结果同时写入 plan hash 与状态文件。

**D6. 每个 Step 必须提供幂等 Execute 和可判定的 Verify。**
续跑不依赖“上次执行到哪”，而依赖“现在真实状态是什么”。

**D7. 全局阶段状态与节点状态都由步骤状态派生，不单独维护第二套真相。**
写入状态文件时同时持久化派生结果，便于 `status` 快速展示。

**D8. 默认只允许 `root` SSH 用户。**
非 root + sudo 的密码/权限交互会显著扩大安全面，第一版明确拒绝并在配置校验时报错。

### 1.3 规格中的冲突点与处理（需评审确认）

| # | 冲突/模糊点 | 处理 |
|---|---|---|
| C1 | §12.1 要求“所有 etcd 成员健康”，§10.4 允许“Quorum 未丢失即可继续” | 默认 `ETCD_REQUIRE_ALL_HEALTHY=true`（严格）；`false` 时降级为 quorum + leader 检查。无论哪种模式，**被 drain 的那个成员**必须健康。 |
| C2 | §9.1 要求“恢复预期的 Hold 状态”，§10/§11 伪代码要求安装后 `apt-mark hold` | 配置 `K8S_HOLD_MODE=enforce|restore`，默认 `enforce`（安装后 hold），并记录每个包升级前的 hold 状态；失败时按记录恢复，进程退出前有 defer 兜底。 |
| C3 | `EXPECTED_CURRENT_VERSION` 与实际不一致即阻断 | 它是版本链的原始起点。第 N 阶段的起点由链推导（第 N-1 个目标），并与 API Server 严格比对；所有节点 kubelet 的 Minor 必须与该阶段起点一致（混 Minor 视为上一次升级未完成，必须走 `resume` 或人工处理）；Patch 差异允许但告警。 |
| C4 | dry-run 允许“读取已有 APT 缓存进行模拟安装” | `run --dry-run` 只做隔离缓存预检 + 计划输出，不写任何持久化配置；`apt-get -s` 结果标注为“模拟，不保证成功”。 |
| C5 | Cilium 使用 kubeProxyReplacement，但 `kubeadm upgrade apply` 的 addon 阶段可能重新下发 kube-proxy/CoreDNS | 预检检测 `kube-system/kube-proxy` 是否存在：不存在则强制要求 `KUBEADM_SKIP_PHASES` 包含 `addon/kube-proxy`；CoreDNS 同理（`addon/coredns`），可配置。 |
| C6 | “不依赖正在被升级的 Master” | 预检要求 kubeconfig 的 server 不是任一 control-plane 节点 IP（应为 VIP/LB 域名）。否则阻断并给出说明。 |
| C7 | kubeadm 自身会升级 static pod 中的 etcd 与 CoreDNS | 这是 kubeadm 的既定行为，不是本工具的“组件升级”。在 plan/风险提示中显式列出，并强制先完成快照。 |
| C8 | `kubectl` 本机版本约束 | 预检校验本机 kubectl 与 API Server 偏差 ≤ 1 Minor；不升级 operator 主机的 kubectl。 |
| C9 | 开发机 Windows，运行机 Linux | 文件锁使用 build tag：Unix 用 `flock(2)`（进程退出自动释放），Windows 用 `O_EXCL` + PID 存活检测（仅开发环境）。路径做 `~` 展开；构建目标默认 `linux/amd64`。 |

---

## 2. 最终 Go 模块结构

```text
k8s-upgrade/
├── cmd/
│   └── k8s-upgrade/
│       └── main.go                 # 仅解析全局 flag 并调用 cli.Execute
├── internal/
│   ├── cli/
│   │   ├── root.go                 # Cobra root、全局 flag、退出码映射
│   │   ├── config_cmd.go           # config validate
│   │   ├── cluster_cmd.go          # cluster info
│   │   ├── preflight_cmd.go        # preflight
│   │   ├── plan_cmd.go             # plan
│   │   ├── run_cmd.go              # run / resume / status / history
│   │   ├── report_cmd.go           # report
│   │   ├── confirm.go              # 交互确认（输入版本号）
│   │   └── exit.go                 # 退出码常量与错误分类
│   │
│   ├── config/
│   │   ├── config.go               # Config 结构、Load、派生字段、~ 展开
│   │   ├── env.go                  # godotenv + 类型化解析 + 默认值
│   │   ├── inventory.go            # YAML 结构与加载
│   │   ├── validate.go             # 全部校验规则，聚合错误
│   │   └── config_test.go
│   │
│   ├── version/
│   │   ├── semver.go               # Version 解析/比较/格式化
│   │   ├── chain.go                # 版本链连续性、单步推进校验
│   │   ├── skew.go                 # Version Skew Policy 校验
│   │   └── *_test.go
│   │
│   ├── executor/
│   │   ├── executor.go             # Executor 接口、Command/Result
│   │   ├── local.go                # os/exec + context 超时
│   │   ├── ssh.go                  # ssh argv 构造、BatchMode、known_hosts
│   │   ├── quoteposix.go           # POSIX shell quoting
│   │   └── *_test.go
│   │
│   ├── cluster/
│   │   ├── client.go               # Client 接口
│   │   ├── kubectl.go              # kubectl 实现（JSON 解析）
│   │   ├── types.go                # 精简 Node/Pod/Status 结构体
│   │   ├── nodes.go                # 节点查询、Ready 等待、drain/uncordon
│   │   ├── health.go               # readyz、组件 Pod 状态
│   │   ├── version.go              # server/kubelet/apiserver 版本
│   │   └── *_test.go
│   │
│   ├── repository/
│   │   ├── apt.go                  # 源文件渲染、隔离预检、update
│   │   ├── package.go              # 版本解析、精确安装、hold 管理
│   │   ├── parse.go                # apt-cache policy 输出解析
│   │   └── *_test.go
│   │
│   ├── upgrade/
│   │   ├── planner.go              # 计划构建、命令模板、风险
│   │   ├── orchestrator.go         # 阶段循环、步骤调度、失败停止
│   │   ├── controlplane.go         # CP 阶段 A/B 编排
│   │   ├── worker.go               # Worker 编排
│   │   ├── steps.go                # Step 定义、注册表、Verify/Execute
│   │   ├── reconcile.go            # 续跑状态对账算法
│   │   ├── node.go                 # NodeContext、执行辅助
│   │   └── *_test.go
│   │
│   ├── etcd/
│   │   ├── checker.go              # Checker 接口、成员/quorum 模型
│   │   ├── stacked.go              # 通过 kubectl exec / helper pod 检查
│   │   ├── external.go             # 远程 etcdctl + 证书配置
│   │   ├── backup.go               # 快照、etcdutl 校验、SHA256
│   │   └── *_test.go
│   │
│   ├── health/
│   │   ├── checker.go              # 检查注册表、状态枚举、聚合
│   │   ├── kubernetes.go           # readyz、组件 Pod、events
│   │   ├── node.go                 # Ready/版本/可调度/条件
│   │   ├── cilium.go               # agent/operator/CiliumNode/兼容表
│   │   ├── coredns.go              # Pod/SVC/可选 DNS 查询
│   │   ├── gateway.go              # GatewayClass/Gateway/HTTPRoute 条件
│   │   ├── workloads.go            # 监控/日志组件就绪情况
│   │   └── *_test.go
│   │
│   ├── state/
│   │   ├── model.go                # Stage/Node/Step/Backup/Check 状态
│   │   ├── store.go                # 原子写、备份、损坏检测
│   │   ├── manager.go              # 阶段生命周期、派生状态、锁
│   │   ├── lock_unix.go            # flock
│   │   ├── lock_windows.go         # O_EXCL 兜底
│   │   └── *_test.go
│   │
│   ├── report/
│   │   ├── report.go               # 报告模型（从状态投影）
│   │   ├── markdown.go
│   │   ├── json.go
│   │   └── *_test.go
│   │
│   ├── logger/
│   │   ├── logger.go               # slog 多路输出、节点文件分流
│   │   ├── redact.go               # 脱敏
│   │   └── *_test.go
│   │
│   └── fake/
│       ├── host.go                 # 模拟节点（包版本、hold、kubelet、可调度）
│       ├── executor.go             # 解析命令并驱动 FakeHost
│       ├── cluster.go              # FakeCluster
│       └── scenario.go             # 可编排的故障注入场景
│
├── tools/
│   └── demo/main.go                # 用 fake 跑完整流程，产出 examples/demo/*
├── configs/inventory.yaml
├── state/                          # 运行时生成（gitignore）
├── logs/                           # 运行时生成（gitignore）
├── backups/                        # 运行时生成（gitignore）
├── docs/DESIGN.md
├── examples/demo/
├── .env.example
├── .gitignore
├── go.mod
├── Makefile
└── README.md
```

依赖：`cobra`、`godotenv`、`yaml.v3` 三个直接依赖，其余为标准库。

---

## 3. 配置数据结构

### 3.1 内存模型

```go
type Config struct {
    Cluster   ClusterConfig
    SSH       SSHSection
    Repo      RepoSection
    Etcd      EtcdSection
    Drain     DrainSection
    Worker    WorkerSection
    Exec      ExecSection
    Paths     PathsSection
}

type ClusterConfig struct {
    Name           string
    ExpectedCurrent version.Version
    UpgradeVersions []version.Version   // 必须严格递增且 Minor 连续
    Kubeconfig     string
    KubeContext    string
}

type SSHSection struct {
    User            string        // 仅允许 root（v1）
    Port            int
    PrivateKey      string        // 路径，不读入日志
    KnownHostsFile  string        // 默认 ~/.ssh/known_hosts
    ConnectTimeout  time.Duration
    CommandTimeout  time.Duration
    ReuseConnection bool          // ControlMaster
}

type RepoSection struct {
    BaseURL         string        // .../core/stable
    KeyringPath     string
    SourceFilePath  string
    AllowedKeyFingerprints []string
    APTUpdateRetries int
    APTConfig       string        // 额外 apt 参数（仅白名单键）
}

type EtcdSection struct {
    Type                EtcdType  // stacked | external
    EtcdctlBin          string
    HealthcheckRequired bool
    SnapshotRequired    bool
    SnapshotDir         string
    RequireAllHealthy   bool
    SnapshotMethod      string    // auto | helper-pod | host-etcdctl
    External            ExternalEtcd
}

type ExternalEtcd struct {
    Endpoints []string
    CAFile, CertFile, KeyFile string
    SnapshotTimeout time.Duration
}

type DrainSection struct {
    IgnoreDaemonSets bool
    DeleteEmptyDir   bool
    Timeout          time.Duration
    NodeReadyTimeout time.Duration
    Force            bool         // 默认 false
}

type WorkerSection struct {
    Parallelism        int         // v1 仅支持 1
    InstallKubectl     bool
}

type ExecSection struct {
    Mode               Mode       // preflight | run | dry-run
    RequireApproval    bool
    StateDir, LogDir, BackupDir string
    HoldMode           HoldMode   // enforce | restore
    KubeadmSkipPhases  []string
    KubeadmExtraArgs   []string
    CgroupV2FromMinor  int        // 默认 37
    DiskMinFreeBytes   int64
    SkipDNSCheck       bool
    DNSProbeImage      string
}
```

节点级覆盖：

```go
type Node struct {
    Name    string
    Address string
    Role    Role            // first-control-plane | control-plane | worker
    SSH     *SSHOverride    // user/port/key/known_hosts
    Drain   *DrainOverride  // ignoreDaemonSets/deleteEmptyDir/timeout
    Labels  map[string]string
}
```

### 3.2 校验规则（`config validate` 全部输出）

配置类：

- 必填项：`CLUSTER_NAME`、`EXPECTED_CURRENT_VERSION`、`UPGRADE_VERSIONS`、`K8S_REPO_BASE`、`SSH_USER`。
- `SSH_USER` 必须为 `root`；端口 1–65535；私钥路径存在且非空；known_hosts 路径存在（严格校验模式）。
- `K8S_REPO_BASE` 必须是 `https://` 且不含空白/引号/反引号。
- 时长字段可解析；`WORKER_PARALLELISM` 必须为 1（v1）；`ETCD_TYPE` 枚举；`HOLD_MODE` 枚举。
- `KUBEADM_SKIP_PHASES` 仅允许 `addon/kube-proxy`、`addon/coredns`、`upload-config`、`bootstrap-token` 等白名单值（防止任意 kubeadm 参数）。

Inventory 类：

1. 节点名唯一、地址唯一。
2. 至少 1 个 control-plane；首个必须是 `first-control-plane` 且只能有一个。
3. 节点名符合 DNS-1123；地址为 IPv4/IPv6/主机名。
4. 地址不能重复（master/worker 之间也算）。
5. 节点名不能与 `first-control-plane` 重复角色冲突。
6. 每条节点级 SSH 覆盖合法。
7. 允许 Inventory 只覆盖部分节点，但必须显式 `ALLOW_PARTIAL_INVENTORY=true`；默认要求覆盖集群全部节点（preflight 时与真实 Node 列表比对）。

版本类：

1. 版本格式 `v?X.Y.Z[-pre]`。
2. 链严格递增。
3. Minor 连续（`n, n+1, n+2...`）。
4. 链首必须与 `EXPECTED_CURRENT_VERSION` 相同或在同一 Minor 内递增（Patch 阶段）。
5. 目标版本必须是“从当前版本单步可达”：同 Minor 的更高 Patch，或 Minor+1 的任意 Patch。
6. 禁止目标版本低于当前版本。

---

## 4. 版本与计划模型

### 4.1 版本链

```go
type Version struct { Major, Minor, Patch int; Pre string }

func (c Chain) ResolveStep(current Version, target Version) (Step, error)
// Step = { From, To, Kind: Patch | Minor }
```

- `1.33.13 → 1.34.13`：Minor 阶段。
- `1.34.8 → 1.34.13`：Patch 阶段，流程相同但风险提示不同（无需 kubeadm 镜像大版本变更）。
- `1.33.13 → 1.35.x`：直接拒绝。

### 4.2 预检版本观测

每个节点采集：

| 项 | 来源 |
|---|---|
| API Server 版本 | `kubectl get --raw /version`（经 LB，仅作总览） |
| 每节点 apiserver 版本 | `kube-apiserver-<node>` Pod 的容器镜像 tag |
| kubeletVersion | Node.status.nodeInfo.kubeletVersion |
| kubelet 包版本 | `dpkg-query -W -f='${Version}' kubelet` |
| kubeadm 包版本 | 同上 |
| kubectl 包版本 | 同上（若安装） |
| 本机 kubectl 版本 | `kubectl version --client -o json` |
| 是否有更高版本组件 | 上述与 target 比较 |

`EXPECTED_CURRENT_VERSION` 与实际不一致 → 阻断。节点 kubelet Minor 不一致 → 阻断并提示使用 `resume`（若存在未完成阶段）或人工修复。

### 4.3 Skew 校验（`internal/version/skew.go`）

- 每节点：`kubelet.Minor <= apiserver.Minor` 且差值 ≤ 3。
- HA：所有 apiserver Minor 的 `max-min <= 1`。
- 本机 kubectl 与 apiserver 差值 ≤ 1。
- 阶段开始时允许 kubelet 为旧版本（升级过程中必然如此），但**禁止在新 apiserver 就绪前升级 kubelet**。
- 阶段结束断言：所有 apiserver、kubelet、kubectl 包版本均为 target。

### 4.4 计划结构

```go
type Plan struct {
    Cluster        string
    Stage          string            // "1.33.13 -> 1.34.13"
    From, Target   version.Version
    RepoURL        string
    Packages       map[string]ResolvedPackages // node -> exact apt versions
    ControlPlaneA  []NodePlan        // apiserver 阶段
    ControlPlaneB  []NodePlan        // kubelet 阶段
    Workers        []NodePlan
    Backup         BackupPlan
    Checks         []CheckSpec
    Risks          []Risk
    PlanHash       string            // 审批与状态绑定
}
```

`plan` 输出内容：目标版本、节点顺序、每步将执行的命令（脱敏后的 argv）、APT URL 与解析出的精确包版本、etcd 备份方式、addon skip 阶段、风险提示、预计停机影响。

计划里的“精确包版本”来自隔离缓存预检；若某节点无法解析 → 计划失败，不进入审批。

---

## 5. 升级状态机设计

### 5.1 全局阶段

```go
type StageStatus string
const (
    StatusPending    StageStatus = "Pending"
    StatusPreflight  StageStatus = "Preflight"
    StatusPlanned    StageStatus = "Planned"
    StatusApproved   StageStatus = "Approved"
    StatusBackingUp  StageStatus = "BackingUp"
    StatusRunning    StageStatus = "Running"
    StatusPaused     StageStatus = "Paused"      // 等待下一阶段人工确认
    StatusFailed     StageStatus = "Failed"
    StatusInterrupted StageStatus = "Interrupted"
    StatusAttention  StageStatus = "NeedsAttention" // 真实状态无法判定
    StatusCompleted  StageStatus = "Completed"
)
```

阶段内子阶段：

```go
type Phase string
const (
    PhasePreflight Phase = "Preflight"
    PhaseSnapshot  Phase = "EtcdSnapshot"
    PhaseRepo      Phase = "RepoConfigured"
    PhaseCPPods    Phase = "ControlPlaneApiserver"
    PhaseCPKubelet Phase = "ControlPlaneKubelet"
    PhaseWorkers   Phase = "Workers"
    PhaseVerify    Phase = "Verify"
    PhaseReport    Phase = "Report"
)
```

合法迁移（新阶段只能从 `Pending` 开始，不允许从 `Completed/Failed` 直接 run）：

```text
Pending → Preflight → Planned → Approved → BackingUp → Running
Running → Completed | Failed | Interrupted | NeedsAttention
Running → Paused（阶段完成，等待下一 Minor 人工触发）
Interrupted/Failed → (resume) → Running | NeedsAttention | Failed
```

### 5.2 节点步骤

| 步骤 ID | 适用角色 | 说明 |
|---|---|---|
| `RepoConfigured` | 全部 | 目标 Minor 源文件已写入并 `apt-get update` 成功 |
| `PackagesVerified` | 全部 | 三个包的目标精确版本存在且模拟安装通过 |
| `KubeadmInstalled` | 全部 | kubeadm 包已为目标版本 |
| `KubeadmUpgraded` | CP-1 | `kubeadm upgrade apply` 完成 |
| `KubeadmUpgraded` | 其他 CP/Worker | `kubeadm upgrade node` 完成 |
| `Drained` | 全部（kubelet 阶段） | 节点已 cordon 且驱逐完成（或原本不可调度） |
| `KubeletInstalled` | 全部 | kubelet/kubectl 包已为目标版本 |
| `KubeletRestarted` | 全部 | `systemctl daemon-reload && restart` 成功，服务 active |
| `NodeReady` | 全部 | Node Ready 且 kubeletVersion 匹配目标 |
| `Uncordoned` | 非原始封锁节点 | 已解除封锁 |
| `Verified` | 全部 | 阶段末验收（版本、条件、健康） |

每个 Step：

```go
type Step interface {
    ID() StepID
    AppliesTo(ctx *NodeContext) bool
    Verify(ctx context.Context) (Verdict, string) // Satisfied/NotSatisfied/Unknown + 证据
    Execute(ctx context.Context) error
}
```

`Verify` 必须只读，且能在任意时刻调用。

### 5.3 节点状态

```go
type NodeState struct {
    Name, Role, Address string
    FromVersion, TargetVersion string
    Status NodeStatus            // Pending/Running/Succeeded/Failed/Interrupted/Skipped
    CurrentStep StepID
    Steps map[StepID]StepState   // status, startedAt, endedAt, error, evidence
    OriginallyUnschedulable bool
    DrainedByTool           bool
    HoldBefore              map[string]bool // kubeadm/kubelet/kubectl
    Observed                ObservedVersions
    StartedAt, EndedAt      time.Time
    LastError               string
}
```

### 5.4 续跑对账算法（`reconcile.go`）

```text
输入：持久化 StageState + 真实集群/节点观测
对每个节点，按规范步骤顺序：
  for step in steps:
    v := step.Verify()
    recorded := state.Steps[step].Status

    if v == Satisfied:
        if recorded != Succeeded:
            mark Succeeded, note "reconciled"
        continue

    if v == Unknown:
        // 无法判定（例：节点 unschedulable 但非本工具所为）
        halt(node, NeedsAttention, evidence)
        return

    // v == NotSatisfied
    if recorded == Succeeded:
        invalidate(step 及其后续步骤)   // 现实与记录不符，以现实为准
    // 重新执行该步骤及之后
    executeFrom(step)
    return
```

规则：

1. **已成功且仍然成立** → 跳过。
2. **已成功但已不成立** → 记录告警，从该步重新开始。
3. **未知状态** → 停止，人工介入，绝不猜测。
4. **失败节点不自动 uncordon**：`Uncordoned` 只在 `NodeReady` 通过后才可能 Satisfied。
5. `Drained` 的 Verify 特判：
   - `unschedulable == true` 且 (`DrainedByTool == true` 或 `OriginallyUnschedulable == true`) → Satisfied。
   - `unschedulable == true` 但两者皆否 → Unknown（外部操作）。
   - `unschedulable == false` 且 `DrainedByTool == true` → NotSatisfied（有人手动 uncordon，重新 drain）。
6. 目标版本已达成但状态缺失（例如人工提前升级）→ 标记为 reconciled，不重复执行破坏性步骤。

`resume` 前置条件：

- 锁可用。
- 请求版本与状态文件的目标版本一致。
- 状态文件 schema 版本兼容；JSON 损坏时读取 `.bak`，二者都坏 → 拒绝恢复。
- 若状态为 `Completed` → 提示无需恢复。
- 重新跑一遍只读预检（版本、etcd、节点），但跳过“所有节点 kubelet Minor 必须等于 EXPECTED”这类仅适用于全新阶段的检查，改为 skew 检查。

### 5.5 中断处理

注册 `os.Signal`（SIGINT/SIGTERM）：

1. 设置 `cancel`，不再启动新步骤。
2. 当前远程命令：本地 `ssh` 进程被取消，但远端可能继续。当前步骤标记 `Interrupted`，节点标记 `Interrupted`。
3. 持久化状态（含“最后已下发命令”）。
4. 不 uncordon。
5. 输出恢复指引（节点、步骤、建议命令）。
6. 退出码 4。

对可能长时间运行的破坏性命令（apt/kubeadm）**不**用远端 `timeout` 强杀（避免 dpkg 半安装态）；对只读探针使用远端 `timeout` 包裹。

### 5.6 并发锁

- 路径：`state/<cluster>/upgrade.lock`。
- Unix：`flock(LOCK_EX|LOCK_NB)`，进程退出 OS 自动释放；锁文件内容写 PID/主机/时间仅用于诊断。
- Windows：`O_CREATE|O_EXCL`，内容含 PID，获取前检查 PID 是否存活，过期允许接管。
- `run`/`resume` 必须持锁；`plan`/`preflight`/`status` 不持锁（只读）。
- 锁获取失败 → 退出码 5，输出持有者信息。

### 5.7 状态文件布局

```text
state/<cluster>/
├── upgrade.lock
├── current.json                 # 当前阶段指针 + 最近一次结果
└── stages/
    └── <targetVersion>.json     # 该阶段完整状态
```

`current.json` 内容：cluster、currentVersion、targetVersion、status、stage 文件路径、updatedAt。  
写入采用：同目录临时文件 → `fsync` → `rename` → （Unix）`fsync` 目录。每次写前保留 `.bak`。

---

## 6. 各阶段执行顺序

### 6.1 单阶段总时序

```text
1  获取锁
2  加载配置 + inventory
3  只读预检（不修改任何节点）
     - 配置/版本链/单步可达
     - kubectl 连通、context、server endpoint 非 CP IP
     - 节点集合与 inventory 对账
     - 每节点 OS/arch/cgroup/磁盘/时间同步/containerd/CRI
     - 版本一致性 + skew
     - etcd 健康（按配置）
     - Cilium/CoreDNS/Gateway 现状与兼容性
     - 隔离 APT 缓存预检（源可达、三个包目标版本存在）
     - kubeadm 镜像仓库可达性（读取 kubeadm-config 的 imageRepository）
4  生成计划 + 计划哈希
5  交互审批（输入目标版本；`--yes` 跳过；REQUIRE_STAGE_APPROVAL=false 可关闭）
6  etcd 快照 + etcdutl 校验 + SHA256 + 回传（失败即停）
7  所有节点：写入目标 Minor APT 源 + apt-get update + 精确版本解析/模拟安装
8  CP-1：unhold → 安装 kubeadm → kubeadm version → kubeadm upgrade plan
        → kubeadm upgrade apply v<target>（含配置的 skip-phases）
        → 等待本节点 apiserver Pod Ready 且镜像为 target
9  CP-2..n（串行）：安装 kubeadm → kubeadm upgrade node
        → 等待该节点 apiserver 就绪（版本 target）
        → 每步后检查 etcd 健康 + readyz
10 断言：全部 apiserver = target；etcd 健康；readyz 通过
11 CP kubelet 阶段（串行，与 CP 顺序一致）：
     drain → 安装 kubelet/kubectl → daemon-reload + restart
     → 服务 active → kubelet 版本 → Node Ready
     → etcd/readyz 复检 → uncordon（原本封锁则跳过）
12 Worker 阶段（串行）：
     安装 kubeadm → kubeadm upgrade node → drain
     → 安装 kubelet/kubectl → restart → Ready → uncordon
13 阶段验收：全节点 target、Ready、readyz、Cilium/CoreDNS/Gateway/工作负载
14 写报告、标记 Completed、释放锁
```

关键约束：

- 阶段 8 之前不允许任何节点升级 kubelet。
- 阶段 8/9 中，CP 节点不 drain（apiserver 静态 Pod 会被 kubelet 重启），kubelet 升级留到阶段 11。
- 每完成一个 CP 节点，必须 etcd 健康 + readyz 通过才能进行下一个。
- Worker 完成全部验收（含 uncordon）才进入下一台。

### 6.2 CP-1 命令序列

```bash
apt-mark unhold kubeadm
apt-get -o DPkg::Lock::Timeout=<n> install -y kubeadm=<exact>
apt-mark hold kubeadm
kubeadm version -o short
kubeadm upgrade plan
kubeadm upgrade apply v<target> --yes [--skip-phases=...]
```

`kubeadm upgrade plan` 作为信息步骤记录输出；其非零退出视为失败（除已知“无可用升级”提示）。

### 6.3 其他 CP / Worker 命令序列

```bash
# CP-2..n
apt-mark unhold kubeadm
apt-get install -y kubeadm=<exact>
apt-mark hold kubeadm
kubeadm upgrade node [--skip-phases=...]

# Worker 前缀相同，然后：
kubeadm upgrade node
kubectl drain <node> --ignore-daemonsets [--delete-emptydir-data] --timeout=<d>
apt-mark unhold kubelet kubectl
apt-get install -y kubelet=<exact> kubectl=<exact>
apt-mark hold kubelet kubectl
systemctl daemon-reload
systemctl restart kubelet
# 等待 Ready + 版本
kubectl uncordon <node>
```

Drain 由 operator 主机执行；其余由 SSH 在节点执行。

### 6.4 阶段间

- 阶段完成后状态为 `Paused`，需人工执行下一 `run --version <next>`。
- 不允许自动跨越 Minor。
- `run` 时若存在未完成阶段（current.json 非 Completed/Paused）→ 拒绝，提示 `resume`。

---

## 7. 命令执行与安全设计

### 7.1 Executor 接口

```go
type Command struct {
    Path    string
    Args    []string
    Stdin   []byte
    Env     map[string]string
    Dir     string
    Timeout time.Duration
    KillRemote bool // 只读探针才为 true
}

type Result struct {
    Command  string        // 脱敏后的展示形式
    Stdout, Stderr string
    ExitCode int
    Duration time.Duration
    TimedOut bool
}

type Executor interface {
    Run(ctx context.Context, cmd Command) (*Result, error)
}
```

### 7.2 SSH 参数

```text
ssh
  -p <port>
  -i <key>
  -o BatchMode=yes
  -o StrictHostKeyChecking=yes
  -o UserKnownHostsFile=<path>
  -o ConnectTimeout=<sec>
  -o ServerAliveInterval=15
  -o ServerAliveCountMax=3
  -o ControlMaster=auto -o ControlPath=<state>/ssh-%C -o ControlPersist=60
  root@<address>
  -- <posix-quoted argv>
```

- 主机密钥不在 known_hosts → 明确报错并打印该节点指纹获取方式（不自动 `ssh-keyscan` 写入，避免 TOFU 降级；可选 `--trust-host-key` 显式交互）。
- 远端命令字符串由 `quoteposix` 生成；含 `set -euo pipefail` 的复合脚本只由工具内部常量模板拼接。
- 所有插值先在 Go 侧校验（版本正则、节点名 DNS-1123、地址正则、路径白名单字符），再转义。

### 7.3 日志与脱敏

- 控制台：人类可读。
- 文件：JSON lines，按角色分流到 `logs/<cluster>/<date>-<target>/`。
- 每条命令记录：节点、角色、阶段、步骤、argv（脱敏）、退出码、耗时、stdout/stderr 尾部（可配置上限）。
- 脱敏规则：`token|password|secret|client-key-data|BEGIN .*PRIVATE KEY` 匹配内容替换为 `***`；etcd 证书只记录路径和 SHA256；kubeconfig 内容永不打印。

### 7.4 退出码

| 码 | 含义 |
|---|---|
| 0 | 成功 |
| 1 | 执行失败 |
| 2 | 用法/配置错误 |
| 3 | 预检阻断 |
| 4 | 被中断 |
| 5 | 锁/状态冲突 |
| 6 | 状态未知需人工介入 |

---

## 8. 健康检查矩阵

| 检查 | 方式 | 阶段 | 缺失时 |
|---|---|---|---|
| API Server readyz | `kubectl get --raw '/readyz?verbose'` | 前后、每 CP 后 | FAIL（阻断） |
| Node Ready/版本 | `kubectl get nodes -o json` | 全程 | FAIL |
| 组件 Pod | `kube-system` Pod 状态 | 前后 | FAIL（apiserver/etcd/controller/scheduler） |
| etcd 健康 | etcdctl endpoint health/status（helper pod 或外部端点） | 前后、每 CP 前后 | FAIL（阻断） |
| etcd 快照 | helper pod + etcdutl status + SHA256 | 阶段开始 | FAIL（阻断） |
| Cilium | agent Pod `cilium-dbg status --verbose`；CiliumNode；版本兼容表 | 前后 | SKIPPED/NOT_CHECKED（不虚报） |
| CoreDNS | Pod/SVC 就绪；可选 DNS 探针 Pod | 前后 | Pod/SVC FAIL；DNS 未配置 → NOT_CHECKED |
| Gateway API | GatewayClass/Gateway/HTTPRoute conditions | 前后 | 无 CRD → NOT_CHECKED |
| 监控/日志 | 命名空间内工作负载 ready 比例 | 前后 | NOT_CHECKED/MANUAL |
| DNS 解析 | 临时 Pod `nslookup kubernetes.default` | 阶段后 | 未启用 → NOT_CHECKED |
| OS/cgroup/arch | `/etc/os-release`、`stat -fc %T /sys/fs/cgroup`、`uname -m` | 预检 | FAIL |
| 磁盘/时间同步 | `df -B1`、`timedatectl` | 预检 | FAIL/WARN |
| containerd/CRI | `systemctl is-active`、`crictl info` | 预检 | FAIL |
| kube-proxy 缺失 | `kubectl get ds -n kube-system kube-proxy` | 预检 | 强制 skip addon/kube-proxy |

检查结果四态：`PASS | FAIL | SKIPPED | NOT_CHECKED`。报告与状态文件中严格保留四态，`NOT_CHECKED` 永不显示为 PASS。

---

## 9. 报告

`report` 从状态投影，不重新执行破坏性操作。可选 `--verify` 重跑只读检查并更新结果。

Markdown 结构：

```markdown
# Kubernetes Upgrade Report
Cluster / Stage / Status / Started / Finished

## Version Path
## Control Plane
| Node | Previous | Current (apiserver) | kubelet | Status |
## Workers
## Step Timeline (optional, --verbose)
## Health Checks
| Check | Status | Evidence |
## etcd Backup
Path / SHA256 / Verified / TakenAt
## Risks & Manual Items
## Result
```

JSON 报告为状态 + 检查的稳定 schema（`schemaVersion`），供后续审计。

---

## 10. 主要风险与缓解

| # | 风险 | 影响 | 缓解 |
|---|---|---|---|
| R1 | Cilium kube-proxy replacement 下 kubeadm 重新下发 kube-proxy | 网络行为异常 | 预检检测并强制 `--skip-phases=addon/kube-proxy`；CoreDNS 同理可配 |
| R2 | kubeadm 升级 etcd/CoreDNS 静态 Pod | 非预期组件变更 | 快照先行；风险在 plan 中显式列出；不允许自动 restore |
| R3 | etcd 镜像无 tar，`kubectl cp` 不可用 | 备份失败或假成功 | helper Pod + hostPath；etcdutl status 校验 + SHA256；失败即阻断 |
| R4 | kubeconfig 指向被升级的 CP 节点 | 升级中 API 不可达 | 预检要求 server 非 CP IP（VIP/LB），否则阻断 |
| R5 | 远端命令超时后仍在执行 | 状态与记录不一致 | 破坏性命令不强杀；恢复时以 Verify 对账；Unknown → 停止 |
| R6 | APT 仓库在预检后刷新 | 安装版本与计划不符 | 解析精确版本并写入状态；安装时版本不存在即停 |
| R7 | PDB 阻止 drain | 升级卡住 | 停止并提示，绝不 `--disable-eviction` / 绕过 |
| R8 | EmptyDir 数据 | 数据丢失 | 默认 `--delete-emptydir-data=false`，失败即停 |
| R9 | Worker 单副本业务被驱逐 | 业务中断 | plan 中列出裸 Pod/单副本工作负载风险；不自动 `--force` |
| R10 | 节点原本 cordoned | 被错误 uncordon | 记录 `OriginallyUnschedulable`，`Uncordoned` 步骤 Skipped |
| R11 | 本机 kubectl 版本偏差 | 命令不兼容 | 预检校验 ≤1 Minor |
| R12 | 镜像仓库不可达（国内网络） | apply 卡住/失败 | 预检读取 kubeadm-config `imageRepository`，检查 registry 可达性并告警/阻断 |
| R13 | cgroup v1（目标 ≥1.37） | kubelet 无法启动 | 预检阻断，阈值可配 |
| R14 | OS EOL | 不再受支持 | 内置 Ubuntu/Debian EOL 表，EOL 阻断 |
| R15 | 升级时证书/令牌过期 | kubeadm 失败 | 预检检查证书剩余时间与 bootstrap token |
| R16 | 状态文件损坏 | 无法续跑 | 原子写 + `.bak` + schema 校验；双损坏拒绝恢复 |
| R17 | 两次执行并发 | 状态互相覆盖 | flock；Windows 兜底 |
| R18 | 日志泄漏敏感信息 | 安全事件 | 脱敏层 + 不打印 stdin 私钥内容 |
| R19 | Windows 开发环境的路径/锁差异 | 开发不可用 | 路径抽象 + build tag 锁实现；CI 以 Linux 编译 |
| R20 | kubeadm 版本与目标不一致 | 升级失败 | 安装后强制 `kubeadm version` 精确匹配 |

---

## 11. 测试方案

### 11.1 单元测试

| 包 | 覆盖 |
|---|---|
| config | 缺 `.env`、缺必填、非法 duration、非法镜像源、inventory 重复/缺失/角色错误、节点级覆盖、~~ 展开 |
| version | 正常链、跳 Minor、降级、Patch 升级、非连续、全版本 skew 组合 |
| executor | 引号转义表（含 `'`、空格、`$`、反引号、换行）、SSH argv 构造、超时、退出码、stdout/stderr、BatchMode/StrictHostKeyChecking |
| repository | `apt-cache policy` 解析（多版本/多源）、精确版本选择、hold 状态解析、失败恢复 hold |
| state | 原子写、损坏 JSON、`.bak` 回退、锁冲突、派生状态 |
| upgrade | 计划顺序、CP-1 apply/其他 node、drain→kubelet→restart→ready→uncordon 顺序、失败即停、originally cordoned |
| reconcile | 每类步骤的 Satisfied/NotSatisfied/Unknown 组合、记录成功但现实不符、失败后重跑、未知停止 |
| etcd | quorum 计算、成员健康解析、快照校验失败阻断、external 未配置明确报错 |
| health | 四态聚合、Cilium 缺失 → NOT_CHECKED、版本兼容表 |
| report | PASS/FAIL/NOT_CHECKED 渲染、JSON schema |

### 11.2 故障注入（FakeExecutor + FakeCluster）

每个步骤注入一次失败，运行完整编排，断言：

- 失败后不再执行后续节点/步骤。
- 状态文件记录失败步骤与错误。
- 节点未 uncordon（除非失败发生在 uncordon 之后）。
- `resume` 后从正确步骤继续，已满足步骤不重复执行。
- `kubeadm upgrade apply` 只执行一次（除非 Verify 判定未完成）。
- 锁冲突、Ctrl+C 模拟（context cancel）、SSH 断连模拟。

### 11.3 端到端演示

`tools/demo` 使用假集群跑 `1.33.13 → 1.34.13`，包含一次 kubelet 重启失败 + resume 成功，生成：

- `examples/demo/report.md`
- `examples/demo/report.json`
- `examples/demo/run.log`

报告显著标注 **SIMULATION**，不作为真实集群验收。

### 11.4 不做的测试

不使用真实生产集群；不在单元测试中执行 drain/apt/kubeadm。

---

## 12. 交付阶段（对应 PRD 六阶段）

| 阶段 | 内容 | 验收 |
|---|---|---|
| M1 | 骨架：module、CLI、config、inventory、logger、错误、`config validate` | config 测试通过，CLI 可运行 |
| M2 | executor：local/ssh/quote/timeout、fake executor | executor 测试通过 |
| M3 | cluster：kubectl client、版本、readyz、etcd 检查、cilium | FakeCluster 测试通过 |
| M4 | repository + upgrade 编排 + drain/uncordon + steps | 顺序与失败注入测试通过 |
| M5 | state/resume/lock/etcd backup/report | 断点续跑与故障注入测试通过 |
| M6 | README、.env.example、inventory、Makefile、demo | 构建、测试、dry-run、演示报告 |

---

## 13. 已确认决策

评审后确认：

1. 集群访问层使用 **kubectl 子进程**，不引入 client-go。
2. etcd 快照使用 **helper Pod 优先**（hostNetwork + hostPath），并支持 `host-etcdctl` 作为配置项。
3. SSH 登录模型 **仅 root**；非 root 在配置校验阶段直接拒绝。
4. 实现节奏为 **M1–M6 全量实现**，每个阶段保持可编译、可测试。

实现与本文档的对应关系：

| 文档章节 | 代码位置 |
|---|---|
| 配置 | `internal/config` |
| 版本链 / skew | `internal/version` |
| 执行器 | `internal/executor` |
| 集群访问 | `internal/cluster` |
| APT | `internal/repository` |
| etcd | `internal/etcd` |
| 健康检查 | `internal/health` |
| 状态机 / 对账 | `internal/state`、`internal/upgrade` |
| 报告 | `internal/report` |
| CLI | `internal/cli` |
| 测试替身 / 演示 | `internal/fake`、`tools/demo` |

新增的实现细节：

- 节点步骤增加了 `Verified`（uncordon 前的 etcd + readyz 门禁）。
- `NodeState` 记录 `CordonedByTool` 与 `DrainedByTool` 两个独立标志，用于区分“drain 开始但失败”和“drain 完成”。
- 已完成的节点在 resume 时整体跳过，避免对瞬时步骤（Drained/Uncordoned）重复执行。
- 远端路径统一使用 POSIX `path.Join`，避免 Windows 开发机生成反斜杠路径。
