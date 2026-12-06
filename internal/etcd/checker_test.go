package etcd

import (
	"strings"
	"testing"
)

const statusJSON = `[
  {"Endpoint":"https://10.0.0.11:2379","Status":{"header":{"member_id":1},"version":"3.5.16","dbSize":100,"leader":1},"Error":""},
  {"Endpoint":"https://10.0.0.12:2379","Status":null,"Error":"context deadline exceeded"},
  {"Endpoint":"https://10.0.0.13:2379","Status":{"header":{"member_id":3},"version":"3.5.16","dbSize":100,"leader":1},"Error":""}
]`

const memberJSON = `{"members":[
  {"ID":1,"name":"cp-1","clientURLs":["https://10.0.0.11:2379"]},
  {"ID":2,"name":"cp-2","clientURLs":["https://10.0.0.12:2379"]},
  {"ID":3,"name":"cp-3","clientURLs":["https://10.0.0.13:2379"]}
]}`

func TestParseEtcdStatus(t *testing.T) {
	members, err := parseEtcdStatus(statusJSON)
	if err != nil {
		t.Fatal(err)
	}
	if len(members) != 3 {
		t.Fatalf("members = %d", len(members))
	}
	applyMemberNames(members, memberJSON)
	if members[0].Name != "cp-1" || members[1].Name != "cp-2" {
		t.Fatalf("names not applied: %+v", members)
	}
	if !members[0].Healthy || members[1].Healthy || !members[2].Healthy {
		t.Fatalf("health flags wrong: %+v", members)
	}
	if !members[0].IsLeader || members[1].IsLeader || members[2].IsLeader {
		t.Fatalf("leader flags wrong: %+v", members)
	}
	if members[1].Error == "" {
		t.Fatal("error detail lost")
	}
}

func TestHealthReady(t *testing.T) {
	members, err := parseEtcdStatus(statusJSON)
	if err != nil {
		t.Fatal(err)
	}
	strict := NewHealth(members, true)
	strict.LeaderID = 1
	if err := strict.Ready(); err == nil || !strings.Contains(err.Error(), "unhealthy") {
		t.Fatalf("requireAll should fail with an unhealthy member, got %v", err)
	}

	quorum := NewHealth(members, false)
	quorum.LeaderID = 1
	if err := quorum.Ready(); err != nil {
		t.Fatalf("quorum-only mode should pass: %v", err)
	}

	// Two members down leaves one healthy, below quorum.
	quorum.Members[2].Healthy = false
	if err := quorum.Ready(); err == nil {
		t.Fatal("quorum loss must fail")
	}

	noLeader := NewHealth(members, false)
	if err := noLeader.Ready(); err == nil {
		t.Fatal("missing leader must fail")
	}
}

func TestHealthByNode(t *testing.T) {
	members, _ := parseEtcdStatus(statusJSON)
	applyMemberNames(members, memberJSON)
	h := NewHealth(members, false)
	if m, found := h.HealthyOnNode("cp-1"); !found || !m.Healthy {
		t.Fatalf("cp-1 should be healthy: %+v", m)
	}
	if m, found := h.HealthyOnNode("cp-2"); found && m.Healthy {
		t.Fatalf("cp-2 should be unhealthy: %+v", m)
	}
}

func TestMemberOnNodeDistinguishesMissingFromUnhealthy(t *testing.T) {
	members, err := parseEtcdStatus(statusJSON)
	if err != nil { t.Fatal(err) }
	if err := applyMemberNames(members, memberJSON); err != nil { t.Fatal(err) }
	h := NewHealth(members, false)

	cp2, found := h.MemberOnNode("cp-2")
	if !found { t.Fatal("cp-2 member should be found even when unhealthy") }
	if cp2.Healthy { t.Fatal("cp-2 should be unhealthy in the fixture") }

	if _, found := h.MemberOnNode("cp-missing"); found {
		t.Fatal("unknown node must not match an etcd member")
	}
}

func TestApplyMemberNamesRejectsIncompleteMapping(t *testing.T) {
	members := []Member{{ID: 99, Endpoint: "https://10.0.0.99:2379"}}
	if err := applyMemberNames(members, memberJSON); err == nil {
		t.Fatal("expected missing member mapping to fail")
	}
}
