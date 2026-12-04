package repository

import (
	"testing"

	"k8s-upgrade/internal/version"
)

const policySample = `kubeadm:
  Installed: 1.33.13-1.1
  Candidate: 1.34.13-1.1
  Version table:
     1.34.13-1.1 500
        500 https://mirror.example/kubernetes/v1.34/deb  Packages
     1.33.13-1.1 500
        500 https://mirror.example/kubernetes/v1.33/deb  Packages
     1.30.2-1.1 500
  Pin-Priority: 500

kubelet:
  Installed: 1.33.13-1.1
  Candidate: (none)
  Version table:
`

func TestParsePolicy(t *testing.T) {
	p := ParsePolicy(policySample)
	if got := p["kubeadm"].Candidate; got != "1.34.13-1.1" {
		t.Fatalf("candidate = %q", got)
	}
	if got := p["kubeadm"].Installed; got != "1.33.13-1.1" {
		t.Fatalf("installed = %q", got)
	}
	if len(p["kubeadm"].Versions) != 3 {
		t.Fatalf("versions = %v", p["kubeadm"].Versions)
	}
	if p["kubelet"].Candidate != "(none)" {
		t.Fatalf("kubelet candidate = %q", p["kubelet"].Candidate)
	}
}

func TestSelectExact(t *testing.T) {
	p := ParsePolicy(policySample)
	got, err := SelectExact(p["kubeadm"], version.MustParse("1.34.13"))
	if err != nil || got != "1.34.13-1.1" {
		t.Fatalf("SelectExact = %q, %v", got, err)
	}
	if _, err := SelectExact(p["kubeadm"], version.MustParse("1.35.1")); err == nil {
		t.Fatal("missing version must fail")
	}
	if _, err := SelectExact(p["kubelet"], version.MustParse("1.34.13")); err == nil {
		t.Fatal("package with no versions must fail")
	}
}

func TestSelectExactPrefersMatchingCandidate(t *testing.T) {
	p := Policy{Candidate: "1.34.13-1.2", Versions: []string{"1.34.13-1.1", "1.34.13-1.2"}}
	got, err := SelectExact(p, version.MustParse("1.34.13"))
	if err != nil || got != "1.34.13-1.2" {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestParseShowHold(t *testing.T) {
	held := ParseShowHold("kubeadm\nkubelet\n\n")
	if !held["kubeadm"] || !held["kubelet"] || held["kubectl"] {
		t.Fatalf("unexpected hold set: %v", held)
	}
}
