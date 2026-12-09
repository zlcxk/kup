// Package cluster provides read access to the Kubernetes API through kubectl
// plus the few mutating operations the upgrade needs (drain/uncordon and
// short-lived helper pods).
package cluster

import (
	"strings"
	"time"
)

type Node struct {
	Name           string
	Unschedulable  bool
	Ready          bool
	KubeletVersion string
	OSImage        string
	Architecture   string
	RuntimeVersion string
	InternalIP     string
	IsControlPlane bool
	Conditions     map[string]NodeCondition
}

type NodeCondition struct {
	Type    string
	Status  string
	Reason  string
	Message string
}

type Pod struct {
	Name              string
	Namespace         string
	NodeName          string
	Phase             string
	Labels            map[string]string
	Images            []string
	Ready             bool
	Restarts          int
	Deleting          bool
	DeletionTimestamp string
	ContainerIssues   []string
}

type ReadyCheck struct {
	Name   string
	OK     bool
	Detail string
}

type DrainOptions struct {
	IgnoreDaemonSets   bool
	DeleteEmptyDirData bool
	Force              bool
	Timeout            time.Duration
}

func (n Node) Condition(typ string) (NodeCondition, bool) {
	c, ok := n.Conditions[typ]
	return c, ok
}

// ImageTag extracts the tag from an image reference such as
// registry.k8s.io/kube-apiserver:v1.34.13.
func ImageTag(image string) string {
	image = strings.TrimSpace(image)
	if image == "" || strings.Contains(image, "@") {
		return ""
	}
	last := image
	if i := strings.LastIndex(last, "/"); i >= 0 {
		last = last[i+1:]
	}
	if i := strings.LastIndex(last, ":"); i >= 0 {
		return last[i+1:]
	}
	return ""
}
