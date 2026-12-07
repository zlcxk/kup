package etcd

import "testing"

func TestValidateSnapshotStatus(t *testing.T) {
	tests := []struct {
		name    string
		output  string
		wantErr bool
	}{
		{
			name: "valid snapshot",
			output: "Hash: 0123456789abcdef\nRevision: 42\nTotal Keys: 100\nTotal Size: 1.2 MB\n",
		},
		{name: "empty output", output: "", wantErr: true},
		{name: "missing hash", output: "Revision: 42\nTotal Keys: 100\n", wantErr: true},
		{name: "missing revision", output: "Hash: 0123456789abcdef\nTotal Keys: 100\n", wantErr: true},
		{name: "zero revision", output: "Hash: 0123456789abcdef\nRevision: 0\n", wantErr: true},
		{name: "malformed hash", output: "Hash: not-a-hash\nRevision: 42\n", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateSnapshotStatus(tt.output)
			if (err != nil) != tt.wantErr {
				t.Fatalf("validateSnapshotStatus() error = %v, wantErr %t", err, tt.wantErr)
			}
		})
	}
}
