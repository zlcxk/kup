// Package etcd provides etcd health checks and verified snapshots.
package etcd

import (
	"context"
	"fmt"
	"time"
)

type Type string

const (
	TypeStacked  Type = "stacked"
	TypeExternal Type = "external"
)

type Member struct {
	ID       uint64
	Name     string
	Endpoint string
	Healthy  bool
	IsLeader bool
	Version  string
	DBSize   int64
	Error    string
}

type Health struct {
	Type       Type
	Members    []Member
	Quorum     int
	LeaderID   uint64
	RequireAll bool
}

func (h *Health) HealthyCount() int {
	n := 0
	for _, m := range h.Members {
		if m.Healthy {
			n++
		}
	}
	return n
}

// Ready enforces quorum, leader presence and (when configured) full member
// health before any control plane operation is allowed.
func (h *Health) Ready() error {
	if len(h.Members) == 0 {
		return fmt.Errorf("no etcd members were discovered")
	}
	if h.Quorum <= 0 {
		return fmt.Errorf("etcd quorum is unknown")
	}
	if got := h.HealthyCount(); got < h.Quorum {
		return fmt.Errorf("etcd quorum is not satisfied: %d/%d members healthy, quorum is %d", got, len(h.Members), h.Quorum)
	}
	if h.LeaderID == 0 {
		return fmt.Errorf("etcd has no elected leader")
	}
	if h.RequireAll && h.HealthyCount() != len(h.Members) {
		var bad []string
		for _, m := range h.Members {
			if !m.Healthy {
				bad = append(bad, fmt.Sprintf("%s (%s): %s", m.Name, m.Endpoint, m.Error))
			}
		}
		return fmt.Errorf("ETCD_REQUIRE_ALL_HEALTHY is enabled but %d member(s) are unhealthy: %v", len(bad), bad)
	}
	return nil
}

func (h *Health) MemberByEndpoint(endpoint string) (Member, bool) {
	for _, m := range h.Members {
		if m.Endpoint == endpoint {
			return m, true
		}
	}
	return Member{}, false
}

// MemberOnNode reports whether the member mapping exists. The boolean is
// deliberately independent from Member.Healthy so callers cannot confuse an
// unhealthy member with a missing lookup result.
func (h *Health) MemberOnNode(node string) (Member, bool) {
	for _, m := range h.Members {
		if m.Name == node {
			return m, true
		}
	}
	return Member{}, false
}

// HealthyOnNode is retained for callers that specifically need the historic
// healthy-only result. Use MemberOnNode when absence must be distinguished
// from an unhealthy member.
func (h *Health) HealthyOnNode(node string) (Member, bool) {
	m, found := h.MemberOnNode(node)
	return m, found && m.Healthy
}

func NewHealth(members []Member, requireAll bool) *Health {
	return &Health{
		Members:    members,
		Quorum:     len(members)/2 + 1,
		RequireAll: requireAll,
	}
}

type Snapshot struct {
	Path     string
	SHA256   string
	Size     int64
	TakenAt  time.Time
	Node     string
	Verified bool
	Tool     string
}

type Checker interface {
	Type() Type
	Health(ctx context.Context) (*Health, error)
	Snapshot(ctx context.Context, destDir, stage string) (*Snapshot, error)
}
