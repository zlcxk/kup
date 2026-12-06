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
