package cluster

import (
	"strings"
	"testing"
)

func TestParseReadyZ(t *testing.T) {
	tests := []struct {
		name string
		out  string
		wantErr bool
		wantChecks int
	}{
		{name:"healthy", out:"[+]ping ok\n[+]log ok\n[+]etcd ok\nreadyz check passed\n", wantChecks:3},
		{name:"unhealthy", out:"[+]ping ok\n[-]etcd failed: context deadline exceeded\nreadyz check failed\n", wantChecks:2},
		{name:"empty", out:"", wantErr:true},
		{name:"unknown", out:"apiserver is ready\n", wantErr:true},
		{name:"summary missing", out:"[+]ping ok\n", wantErr:true},
		{name:"summary mismatch", out:"[+]ping ok\n[-]etcd failed: timeout\nreadyz check passed\n", wantErr:true},
		{name:"no checks", out:"readyz check passed\n", wantErr:true},
		{name:"malformed check", out:"[+]ping\nreadyz check passed\n", wantErr:true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseReadyZ(tt.out)
			if (err != nil) != tt.wantErr {
				t.Fatalf("parseReadyZ error = %v, wantErr %t", err, tt.wantErr)
			}
			if err != nil { return }
			if len(got) != tt.wantChecks {
				t.Fatalf("checks = %d, want %d", len(got), tt.wantChecks)
			}
			if tt.name == "unhealthy" && (got[1].OK || !strings.Contains(got[1].Detail, "context deadline exceeded")) {
				t.Fatalf("failed check not preserved: %+v", got[1])
			}
		})
	}
}

func TestParsePodsAcceptsPodAndPodList(t *testing.T) {
	single := `{
		"apiVersion":"v1",
		"kind":"Pod",
		"metadata":{"name":"etcd-master01","labels":{"component":"etcd"}},
		"spec":{"nodeName":"master01","containers":[{"image":"registry.k8s.io/etcd:3.5.16"}]},
		"status":{"phase":"Running","containerStatuses":[{"ready":true,"restartCount":2}]}
	}`
	got, err := parsePods([]byte(single))
	if err != nil {
		t.Fatalf("parse single Pod: %v", err)
	}
	if len(got) != 1 || got[0].Name != "etcd-master01" || got[0].NodeName != "master01" || got[0].Phase != "Running" || !got[0].Ready || got[0].Restarts != 2 || len(got[0].Images) != 1 {
		t.Fatalf("unexpected single Pod result: %+v", got)
	}

	list := `{"apiVersion":"v1","kind":"PodList","items":[{"metadata":{"name":"etcd-master01"},"spec":{"nodeName":"master01"},"status":{"phase":"Running","containerStatuses":[{"ready":true}]}}]}`
	got, err = parsePods([]byte(list))
	if err != nil {
		t.Fatalf("parse PodList: %v", err)
	}
	if len(got) != 1 || got[0].Name != "etcd-master01" {
		t.Fatalf("unexpected PodList result: %+v", got)
	}
}

func TestParsePodsRejectsUnknownObject(t *testing.T) {
	if _, err := parsePods([]byte(`{"kind":"Node","metadata":{"name":"master01"}}`)); err == nil {
		t.Fatal("expected non-Pod object to be rejected")
	}
}
