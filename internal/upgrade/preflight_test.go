package upgrade

import (
	"context"
	"strings"
	"testing"

	"k8s-upgrade/internal/cluster"
	"k8s-upgrade/internal/config"
	"k8s-upgrade/internal/fake"
	"k8s-upgrade/internal/health"
	"k8s-upgrade/internal/version"
)

func TestEndpointChecksFailClosed(t *testing.T) {
	rt := &config.Runtime{
		Config: &config.Config{},
		Nodes: []config.Node{
			{Name: "cp-1", Address: "10.0.0.11", Role: config.RoleFirstControlPlane},
			{Name: "cp-2", Address: "10.0.0.12", Role: config.RoleControlPlane},
		},
	}
	nodes := []cluster.Node{
		{Name: "cp-1", InternalIP: "10.0.0.11", IsControlPlane: true},
		{Name: "cp-2", InternalIP: "10.0.0.12", IsControlPlane: true},
	}
	tests := []struct {
		name, endpoint, readErr string
		want health.Status
	}{
		{name: "missing endpoint", want: health.NOT_CHECKED},
		{name: "read error", endpoint: "https://10.0.0.100:6443", readErr: "kubeconfig unreadable", want: health.NOT_CHECKED},
		{name: "direct control plane IP in HA", endpoint: "https://10.0.0.11:6443", want: health.FAIL},
		{name: "direct control plane name in HA", endpoint: "https://cp-2:6443", want: health.FAIL},
		{name: "invalid scheme", endpoint: "http://10.0.0.100:6443", want: health.FAIL},
		{name: "VIP", endpoint: "https://10.0.0.100:6443", want: health.PASS},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			results := endpointChecks(context.Background(), rt, nodes, tt.endpoint, tt.readErr, config.EndpointPolicyHARequired)
			if len(results) != 1 { t.Fatalf("got %d checks, want 1", len(results)) }
			if results[0].Status != tt.want { t.Fatalf("status=%s, want %s (%s)", results[0].Status, tt.want, results[0].Detail) }
			if tt.want != health.PASS && !results[0].Blocking() {
				t.Fatalf("unsafe endpoint result must block: %+v", results[0])
			}
		})
	}

	singleRT := &config.Runtime{Config: &config.Config{}, Nodes: []config.Node{
		{Name: "master01", Address: "172.30.170.254", Role: config.RoleFirstControlPlane},
	}}
	singleNodes := []cluster.Node{{Name: "master01", InternalIP: "172.30.170.254", IsControlPlane: true}}
	for _, endpoint := range []string{"https://master01:6443", "https://172.30.170.254:6443"} {
		t.Run("single control plane allows direct endpoint "+endpoint, func(t *testing.T) {
			results := endpointChecks(context.Background(), singleRT, singleNodes, endpoint, "", config.EndpointPolicyHARequired)
			if len(results) != 1 || results[0].Status != health.PASS || results[0].Blocking() {
				t.Fatalf("single-control-plane direct endpoint should pass without blocking: %+v", results)
			}
			if !strings.Contains(results[0].Detail, "single-control-plane") {
				t.Fatalf("expected explicit single-control-plane rationale, got %q", results[0].Detail)
			}
		})
	}

	t.Run("inconsistent control-plane inventory blocks", func(t *testing.T) {
		results := endpointChecks(context.Background(), singleRT, nodes, "https://10.0.0.100:6443", "", config.EndpointPolicyHARequired)
		if len(results) != 1 || results[0].Status != health.NOT_CHECKED || !results[0].Blocking() {
			t.Fatalf("inconsistent topology must block endpoint verification: %+v", results)
		}
	})

	t.Run("same control-plane count with different node identity blocks", func(t *testing.T) {
		wrongNodes := []cluster.Node{{Name: "another-master", InternalIP: "172.30.170.254", IsControlPlane: true}}
		results := endpointChecks(context.Background(), singleRT, wrongNodes, "https://172.30.170.254:6443", "", config.EndpointPolicyHARequired)
		if len(results) != 1 || results[0].Status != health.NOT_CHECKED || !results[0].Blocking() {
			t.Fatalf("control-plane identity mismatch must block endpoint verification: %+v", results)
		}
	})
}

func TestEndpointChecksAllowDegradedDirectControlPlaneWhenExplicit(t *testing.T) {
	rt := &config.Runtime{
		Config: &config.Config{},
		Nodes: []config.Node{
			{Name: "master01", Address: "172.30.170.255", Role: config.RoleFirstControlPlane},
			{Name: "master02", Address: "172.30.171.0", Role: config.RoleControlPlane},
			{Name: "master03", Address: "172.30.170.254", Role: config.RoleControlPlane},
		},
	}
	nodes := []cluster.Node{
		{Name: "master01", InternalIP: "172.30.170.255", IsControlPlane: true},
		{Name: "master02", InternalIP: "172.30.171.0", IsControlPlane: true},
		{Name: "master03", InternalIP: "172.30.170.254", IsControlPlane: true},
	}

	for _, endpoint := range []string{"https://172.30.170.255:6443", "https://master01:6443"} {
		t.Run(endpoint, func(t *testing.T) {
			results := endpointChecks(context.Background(), rt, nodes, endpoint, "", config.EndpointPolicyAllowDirectControlPlane)
			if len(results) != 1 {
				t.Fatalf("got %d endpoint checks, want 1", len(results))
			}
			got := results[0]
			if got.Status != health.PASS || got.Severity != health.SeverityWarning || got.Blocking() {
				t.Fatalf("explicit degraded endpoint should pass with warning severity: %+v", got)
			}
			if !strings.Contains(got.Detail, "no automatic failover") || !strings.Contains(got.Detail, "WARNING") {
				t.Fatalf("missing degraded-mode warning: %q", got.Detail)
			}
			recommendations := executionRecommendations(results)
			if len(recommendations) < 4 {
				t.Fatalf("expected actionable execution recommendations, got %#v", recommendations)
			}
		})
	}
}

func TestEndpointChecksRelaxedPolicyDoesNotIgnoreOtherFailures(t *testing.T) {
	rt := &config.Runtime{
		Config: &config.Config{},
		Nodes: []config.Node{
			{Name: "master01", Address: "10.0.0.11", Role: config.RoleFirstControlPlane},
			{Name: "master02", Address: "10.0.0.12", Role: config.RoleControlPlane},
		},
	}
	nodes := []cluster.Node{
		{Name: "master01", InternalIP: "10.0.0.11", IsControlPlane: true},
		{Name: "master02", InternalIP: "10.0.0.12", IsControlPlane: true},
	}
	results := endpointChecks(context.Background(), rt, nodes, "http://10.0.0.11:6443", "", config.EndpointPolicyAllowDirectControlPlane)
	if len(results) != 1 || results[0].Status != health.FAIL || !results[0].Blocking() {
		t.Fatalf("relaxed policy must not allow invalid endpoint schemes: %+v", results)
	}

	wrongTopology := []cluster.Node{{Name: "another-master", InternalIP: "10.0.0.11", IsControlPlane: true}}
	results = endpointChecks(context.Background(), rt, wrongTopology, "https://10.0.0.11:6443", "", config.EndpointPolicyAllowDirectControlPlane)
	if len(results) != 1 || results[0].Status != health.NOT_CHECKED || !results[0].Blocking() {
		t.Fatalf("relaxed policy must not bypass inconsistent topology: %+v", results)
	}
}

func TestVersionChecksBlockPartialAPIServerObservation(t *testing.T) {
	cp1 := fake.NewHost("cp-1", "10.0.0.11", "first-control-plane", "1.33.13")
	env := fake.NewEnv(cp1)
	rt := &config.Runtime{
		Config: &config.Config{},
		Nodes: []config.Node{
			{Name: "cp-1", Address: "10.0.0.11", Role: config.RoleFirstControlPlane},
			{Name: "cp-2", Address: "10.0.0.12", Role: config.RoleControlPlane},
		},
	}
	obs := &Observation{
		ServerVersion: version.MustParse("1.33.13"),
		LocalKubectl: version.MustParse("1.33.13"),
		ClusterNodes: []cluster.Node{{Name:"cp-1", InternalIP:"10.0.0.11", IsControlPlane:true}},
	}
	results := versionChecks(context.Background(), env.Cluster(), rt, obs, false, version.MustParse("1.34.13"))
	blocking := health.BlockingFailures(results)
	if len(blocking) == 0 {
		t.Fatalf("partial API server observation must block; checks=%+v", results)
	}
	foundIncomplete := false
	for _, check := range blocking {
		if check.ID == "version/ha" { foundIncomplete = true }
	}
	if !foundIncomplete { t.Fatalf("missing blocking HA observation result: %+v", blocking) }
}

func TestStrictVersionChecksKeepNodeKubeletStageGate(t *testing.T) {
	cp1 := fake.NewHost("cp-1", "10.0.0.11", "first-control-plane", "1.33.13")
	env := fake.NewEnv(cp1)
	rt := &config.Runtime{
		Nodes: []config.Node{
			{Name: "cp-1", Address: "10.0.0.11", Role: config.RoleFirstControlPlane},
		},
	}
	rt.Config = &config.Config{}
	rt.Config.Cluster.ExpectedCurrent = version.MustParse("1.33.13")
	obs := &Observation{
		ExpectedStart: version.MustParse("1.33.13"),
		ServerVersion: version.MustParse("1.33.13"),
		LocalKubectl: version.MustParse("1.33.13"),
		ClusterNodes: []cluster.Node{{
			Name: "cp-1", InternalIP: "10.0.0.11", IsControlPlane: true,
			KubeletVersion: "v1.32.9",
		}},
	}
	results := versionChecks(context.Background(), env.Cluster(), rt, obs, true, version.MustParse("1.34.13"))
	var found bool
	for _, result := range results {
		if result.ID == "version/start/cp-1" {
			found = true
			if !result.Blocking() {
				t.Fatalf("stage-start mismatch must block: %+v", result)
			}
		}
	}
	if !found {
		t.Fatalf("strict version checks omitted the kubelet stage-start gate: %+v", results)
	}
}
