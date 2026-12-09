// Package state stores durable upgrade stage and node execution state.
package state

import "time"

type StageStatus string

const (
	StatusPending     StageStatus = "Pending"
	StatusPreflight   StageStatus = "Preflight"
	StatusPlanned     StageStatus = "Planned"
	StatusApproved    StageStatus = "Approved"
	StatusBackingUp   StageStatus = "BackingUp"
	StatusRunning     StageStatus = "Running"
	StatusPaused      StageStatus = "Paused"
	StatusFailed      StageStatus = "Failed"
	StatusInterrupted StageStatus = "Interrupted"
	StatusAttention   StageStatus = "NeedsAttention"
	StatusCompleted   StageStatus = "Completed"
)

type NodeStatus string

const (
	NodePending     NodeStatus = "Pending"
	NodeRunning     NodeStatus = "Running"
	NodeSucceeded   NodeStatus = "Succeeded"
	NodeFailed      NodeStatus = "Failed"
	NodeInterrupted NodeStatus = "Interrupted"
	NodeSkipped     NodeStatus = "Skipped"
)

type StepID string

const (
	StepRepoConfigured   StepID = "RepoConfigured"
	StepPackagesVerified StepID = "PackagesVerified"
	StepKubeadmInstalled StepID = "KubeadmInstalled"
	StepKubeadmUpgraded  StepID = "KubeadmUpgraded"
	StepDrained          StepID = "Drained"
	StepKubeletInstalled StepID = "KubeletInstalled"
	StepKubeletRestarted StepID = "KubeletRestarted"
	StepNodeReady        StepID = "NodeReady"
	StepVerified         StepID = "Verified"
	StepUncordoned       StepID = "Uncordoned"
)

var AllSteps = []StepID{
	StepRepoConfigured, StepPackagesVerified, StepKubeadmInstalled,
	StepKubeadmUpgraded, StepDrained, StepKubeletInstalled,
	StepKubeletRestarted, StepNodeReady, StepVerified, StepUncordoned,
}

 // MutationSteps is the authoritative set of steps whose Execute phase may
 // change remote node or cluster state and therefore may require reconciliation.
var MutationSteps = []StepID{
	StepRepoConfigured, StepPackagesVerified, StepKubeadmInstalled,
	StepKubeadmUpgraded, StepDrained, StepKubeletInstalled,
	StepKubeletRestarted, StepUncordoned,
}

func IsMutationStep(id StepID) bool {
	for _, candidate := range MutationSteps {
		if candidate == id {
			return true
		}
	}
	return false
}

type StepStatus string

const (
	StepPending     StepStatus = "Pending"
	StepRunning     StepStatus = "Running"
	StepSucceeded   StepStatus = "Succeeded"
	StepFailed      StepStatus = "Failed"
	StepInterrupted StepStatus = "Interrupted"
	StepSkipped     StepStatus = "Skipped"
)

type Verdict string

const (
	Satisfied    Verdict = "Satisfied"
	NotSatisfied Verdict = "NotSatisfied"
	Unknown      Verdict = "Unknown"
)

type StepState struct {
	Status    StepStatus  `json:"status"`
	StartedAt *time.Time  `json:"startedAt,omitempty"`
	EndedAt   *time.Time  `json:"endedAt,omitempty"`
	Error     string      `json:"error,omitempty"`
	Evidence  string      `json:"evidence,omitempty"`
	ReconciledAt *time.Time `json:"reconciledAt,omitempty"`
	ReconciliationNote string `json:"reconciliationNote,omitempty"`
}

type NodeState struct {
	Name                    string               `json:"name"`
	Role                    string               `json:"role"`
	Address                 string               `json:"address"`
	FromVersion             string               `json:"fromVersion"`
	TargetVersion           string               `json:"targetVersion"`
	Status                  NodeStatus           `json:"status"`
	CurrentStep             StepID               `json:"currentStep,omitempty"`
	Steps                   map[StepID]*StepState `json:"steps"`
	OriginallyUnschedulable bool                 `json:"originallyUnschedulable,omitempty"`
	CordonedByTool          bool                 `json:"cordonedByTool,omitempty"`
	DrainedByTool           bool                 `json:"drainedByTool,omitempty"`
	KubeletVersion          string               `json:"kubeletVersion,omitempty"`
	Packages                map[string]string    `json:"packages,omitempty"`
	// PackageHolds records the pre-upgrade hold state for managed packages.
	// A nil map means the baseline was not captured; false values are meaningful.
	PackageHolds            map[string]bool       `json:"packageHolds,omitempty"`
	LastError               string               `json:"lastError,omitempty"`
	StartedAt               *time.Time           `json:"startedAt,omitempty"`
	EndedAt                 *time.Time           `json:"endedAt,omitempty"`
}

func NewNodeState(name, role, address, fromVersion, targetVersion string) NodeState {
	steps := make(map[StepID]*StepState, len(AllSteps))
	for _, id := range AllSteps {
		steps[id] = &StepState{Status: StepPending}
	}
	return NodeState{
		Name: name, Role: role, Address: address,
		FromVersion: fromVersion, TargetVersion: targetVersion,
		Status: NodePending, Steps: steps, Packages: map[string]string{},
	}
}

func (n NodeState) IsControlPlaneRole() bool {
	return n.Role == "control-plane" || n.Role == "first-control-plane"
}

func (n *NodeState) ensureSteps() {
	if n.Steps == nil {
		n.Steps = make(map[StepID]*StepState, len(AllSteps))
	}
	for _, id := range AllSteps {
		if n.Steps[id] == nil {
			n.Steps[id] = &StepState{Status: StepPending}
		}
	}
}

func DeriveNodeStatus(n *NodeState) NodeStatus {
	if n == nil {
		return NodePending
	}
	n.ensureSteps()
	allDone := true
	for _, id := range AllSteps {
		s := n.Steps[id]
		switch s.Status {
		case StepFailed:
			return NodeFailed
		case StepInterrupted:
			return NodeInterrupted
		case StepRunning:
			return NodeRunning
		case StepPending:
			allDone = false
		case StepSucceeded, StepSkipped:
		default:
			allDone = false
		}
	}
	if allDone {
		return NodeSucceeded
	}
	if n.Status == NodeSkipped {
		return NodeSkipped
	}
	return NodePending
}

type BackupRecord struct {
	Path     string    `json:"path"`
	SHA256   string    `json:"sha256"`
	Size     int64     `json:"size"`
	TakenAt  time.Time `json:"takenAt"`
	Node     string    `json:"node,omitempty"`
	Verified bool      `json:"verified"`
	Tool     string    `json:"tool,omitempty"`
}

type CheckRecord struct {
	ID        string    `json:"id"`
	Title     string    `json:"title"`
	Status    string    `json:"status"`
	Severity  string    `json:"severity,omitempty"`
	Detail    string    `json:"detail,omitempty"`
	Evidence  []string  `json:"evidence,omitempty"`
	CheckedAt time.Time `json:"checkedAt"`
}

type StageState struct {
	SchemaVersion int           `json:"schemaVersion"`
	Cluster       string        `json:"cluster"`
	Stage         string        `json:"stage"`
	FromVersion   string        `json:"fromVersion"`
	TargetVersion string        `json:"targetVersion"`
	Status        StageStatus   `json:"status"`
	Phase         string        `json:"phase,omitempty"`
	StartedAt     time.Time     `json:"startedAt"`
	UpdatedAt     time.Time     `json:"updatedAt"`
	ApprovedAt    *time.Time    `json:"approvedAt,omitempty"`
	ToolVersion   string        `json:"toolVersion,omitempty"`
	ExecutionHost string        `json:"executionHost,omitempty"`
	KubeContext   string        `json:"kubeContext,omitempty"`
	PlanHash      string        `json:"planHash,omitempty"`
	RunDir        string        `json:"runDir,omitempty"`
	ResumeCount   int           `json:"resumeCount,omitempty"`
	LastError     string        `json:"lastError,omitempty"`
	Nodes         []NodeState   `json:"nodes"`
	Checks        []CheckRecord `json:"checks,omitempty"`
	EtcdBackup    *BackupRecord `json:"etcdBackup,omitempty"`
}

func NewStage(cluster, fromVersion, targetVersion string, nodes []NodeState, toolVersion, executionHost, kubeContext string) *StageState {
	now := time.Now().UTC()
	return &StageState{
		SchemaVersion: 1, Cluster: cluster,
		Stage: fromVersion + " -> " + targetVersion,
		FromVersion: fromVersion, TargetVersion: targetVersion,
		Status: StatusPending, StartedAt: now, UpdatedAt: now,
		ToolVersion: toolVersion, ExecutionHost: executionHost,
		KubeContext: kubeContext, Nodes: nodes,
	}
}

func (s *StageState) Node(name string) *NodeState {
	if s == nil {
		return nil
	}
	for i := range s.Nodes {
		if s.Nodes[i].Name == name {
			s.Nodes[i].ensureSteps()
			return &s.Nodes[i]
		}
	}
	return nil
}
