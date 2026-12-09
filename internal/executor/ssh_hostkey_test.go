package executor

import (
	"strings"
	"testing"
)

func TestSSHHostKeyErrorIncludesFingerprintVerificationGuidance(t *testing.T) {
	err := (&SSHHostKeyError{
		Address: "172.30.170.255", Port: 22,
		KnownHostsFile: "/root/.ssh/known_hosts",
		Detail: "No ED25519 host key is known for 172.30.170.255",
	}).Error()

	for _, want := range []string{
		"ssh-keyscan -t ed25519 172.30.170.255 2>/dev/null | ssh-keygen -lf -",
		"candidate=$(mktemp)",
		"ssh-keygen -lf \"$candidate\"",
		"trusted console/CMDB source",
		"cat \"$candidate\" >> /root/.ssh/known_hosts",
		"StrictHostKeyChecking remains enabled",
	} {
		if !strings.Contains(err, want) {
			t.Errorf("host-key guidance missing %q in:\n%s", want, err)
		}
	}
}

func TestSSHHostKeyErrorHonorsNonstandardPortAndQuotesKnownHostsPath(t *testing.T) {
	err := (&SSHHostKeyError{
		Address: "node.example.internal", Port: 2222,
		KnownHostsFile: "/tmp/ssh config/known_hosts",
		Detail: "No ED25519 host key is known",
	}).Error()

	if !strings.Contains(err, "ssh-keyscan -p 2222 -t ed25519 node.example.internal") {
		t.Fatalf("nonstandard SSH port is missing from scan command: %s", err)
	}
	if !strings.Contains(err, "'/tmp/ssh config/known_hosts'") {
		t.Fatalf("known_hosts path with spaces must be shell-quoted: %s", err)
	}
}

func TestSSHHostKeyMismatchDoesNotRecommendAppendingUnverifiedKey(t *testing.T) {
	err := (&SSHHostKeyError{
		Address: "172.30.170.255", Port: 22,
		KnownHostsFile: "/root/.ssh/known_hosts",
		Changed: true,
		Detail: "REMOTE HOST IDENTIFICATION HAS CHANGED",
	}).Error()

	if !strings.Contains(err, "ssh-keygen -lf -") {
		t.Fatalf("mismatch should include a fingerprint diagnostic: %s", err)
	}
	if strings.Contains(err, "cat \"$candidate\" >>") {
		t.Fatalf("mismatch must not suggest adding a changed key before manual review: %s", err)
	}
	if !strings.Contains(err, "Do not remove or replace") {
		t.Fatalf("mismatch should preserve the existing trust entry: %s", err)
	}
}
