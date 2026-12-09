package health

import "testing"

func TestBlockingRequiredUnknownResults(t *testing.T) {
	tests := []struct {
		status Status
		want bool
	}{
		{PASS, false},
		{FAIL, true},
		{NOT_CHECKED, true},
		{MANUAL, true},
		{SKIPPED, false},
	}
	for _, tt := range tests {
		got := (Result{Status: tt.status, Severity: SeverityBlocking}).Blocking()
		if got != tt.want {
			t.Errorf("Blocking(%s) = %t, want %t", tt.status, got, tt.want)
		}
	}
	if (Result{Status: NOT_CHECKED, Severity: SeverityWarning}).Blocking() {
		t.Fatal("optional NOT_CHECKED result must not block")
	}
}
