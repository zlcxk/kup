package cluster

import (
	"context"
	"time"

	"k8s-upgrade/internal/executor"
)

// Client is the cluster access surface used by the upgrade orchestrator.
type Client interface {
	ServerVersion(ctx context.Context) (string, error)
	LocalVersion(ctx context.Context) (string, error)
	ServerEndpoint(ctx context.Context) (string, error)

	Nodes(ctx context.Context) ([]Node, error)
	Node(ctx context.Context, name string) (*Node, error)
	ReadyZ(ctx context.Context) ([]ReadyCheck, error)
	Pods(ctx context.Context, namespace string) ([]Pod, error)
	Pod(ctx context.Context, namespace, name string) (*Pod, error)
	PodImage(ctx context.Context, namespace, pod string) (string, error)
	PodLogs(ctx context.Context, namespace, pod, container string) (string, error)
	GetJSON(ctx context.Context, resource string, extra ...string) ([]byte, error)

	Drain(ctx context.Context, node string, opts DrainOptions) error
	Uncordon(ctx context.Context, node string) error

	Apply(ctx context.Context, manifest []byte) error
	DeletePod(ctx context.Context, namespace, pod string) error
	WaitPodPhase(ctx context.Context, namespace, pod, phase string, timeout time.Duration) error
	ExecInPod(ctx context.Context, namespace, pod string, argv []string) (*executor.Result, error)
}
