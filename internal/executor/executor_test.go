package executor

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

func TestQuotePOSIX(t *testing.T) {
	cases := []struct{ in, want string }{
		{"kubeadm", "kubeadm"},
		{"1.34.13-1.1", "1.34.13-1.1"},
		{"", "''"},
		{"a b", "'a b'"},
		{"a'b", `'a'\''b'`},
		{"$(rm -rf /)", "'$(rm -rf /)'"},
		{"a;b|c", "'a;b|c'"},
		{"line\nbreak", "'line\nbreak'"},
	}
	for _, c := range cases {
		if got := QuotePOSIX(c.in); got != c.want {
			t.Errorf("QuotePOSIX(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestBuildSSHArgsStrictHostKey(t *testing.T) {
	cfg := SSHConfig{User: "root", Port: 2222, KeyPath: "/k", KnownHostsFile: "/kh", ConnectTimeout: 10 * time.Second}
	args := BuildSSHArgs(cfg, "10.0.0.1", "echo hi")
	joined := strings.Join(args, " ")
	if !strings.Contains(joined, "StrictHostKeyChecking=yes") {
		t.Fatalf("strict host key checking missing: %v", args)
	}
	if strings.Contains(joined, "StrictHostKeyChecking=no") {
		t.Fatalf("strict host key checking was disabled: %v", args)
	}
	if !strings.Contains(joined, "BatchMode=yes") {
		t.Fatalf("BatchMode missing: %v", args)
	}
	if !strings.Contains(joined, "-p 2222") {
		t.Fatalf("port missing: %v", args)
	}
	if !strings.Contains(joined, "-- root@10.0.0.1 echo hi") {
		t.Fatalf("destination/command layout wrong: %v", args)
	}
}

func TestSSHRemoteCommandQuotes(t *testing.T) {
	s := NewSSH("10.0.0.1", SSHConfig{User: "root", KnownHostsFile: "/kh"})
	cmd := Command{Path: "apt-get", Args: []string{"install", "-y", "kubeadm=1.34.13-1.1"}}
	got := s.remoteCommand(cmd, time.Minute)
	if got != "apt-get install -y kubeadm=1.34.13-1.1" {
		t.Fatalf("unexpected remote command %q", got)
	}
	cmd = Command{Path: "/bin/sh", Args: []string{"-c", "echo 'hi'"}}
	got = s.remoteCommand(cmd, time.Minute)
	if !strings.Contains(got, `-c 'echo '\''hi'\'''`) {
		t.Fatalf("script was not quoted safely: %q", got)
	}
}

func TestLocalRunAndExitCode(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Skip("no test executable")
	}
	l := NewLocal()

	res, err := l.Run(context.Background(), Command{
		Path:    exe,
		Args:    []string{"-test.run=TestHelperProcess"},
		Env:     []string{"GO_WANT_HELPER_PROCESS=echo"},
		Timeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.ExitCode != 0 || !strings.Contains(res.Stdout, "helper-output") {
		t.Fatalf("unexpected result: %+v", res)
	}

	res, err = l.Run(context.Background(), Command{
		Path:    exe,
		Args:    []string{"-test.run=TestHelperProcess"},
		Env:     []string{"GO_WANT_HELPER_PROCESS=exit3"},
		Timeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.ExitCode != 3 {
		t.Fatalf("exit code = %d, want 3", res.ExitCode)
	}
}

func TestLocalTimeout(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Skip("no test executable")
	}
	l := NewLocal()
	_, err = l.Run(context.Background(), Command{
		Path:    exe,
		Args:    []string{"-test.run=TestHelperProcess"},
		Env:     []string{"GO_WANT_HELPER_PROCESS=sleep"},
		Timeout: 150 * time.Millisecond,
	})
	if err == nil {
		t.Fatal("expected timeout error")
	}
	if _, ok := err.(*TimeoutError); !ok {
		t.Fatalf("expected TimeoutError, got %T: %v", err, err)
	}
}

func TestHelperProcess(t *testing.T) {
	switch os.Getenv("GO_WANT_HELPER_PROCESS") {
	case "echo":
		os.Stdout.WriteString("helper-output\n")
		os.Exit(0)
	case "exit3":
		os.Stderr.WriteString("boom\n")
		os.Exit(3)
	case "sleep":
		time.Sleep(5 * time.Second)
		os.Exit(0)
	}
}

func TestRemoteExecutionUncertainError(t *testing.T) {
	cause := errors.New("ssh disconnected")
	err := &RemoteExecutionUncertainError{Cause: cause}
	if !strings.HasPrefix(err.Error(), RemoteExecutionUncertainPrefix) {
		t.Fatalf("unexpected error prefix: %v", err)
	}
	if !errors.Is(err, cause) {
		t.Fatalf("underlying cause was not preserved: %v", err)
	}
}


func TestClassifySSHHostKeyErrors(t *testing.T) {
	cfg := SSHConfig{Port: 22, KnownHostsFile: "/root/.ssh/known_hosts"}
	unknown := "No ED25519 host key is known for 172.30.171.1 and you have requested strict checking.\nHost key verification failed."
	err := classifyHostKeyError("172.30.171.1", cfg, unknown)
	var hostErr *SSHHostKeyError
	if !errors.As(err, &hostErr) {
		t.Fatalf("expected SSHHostKeyError, got %T: %v", err, err)
	}
	if hostErr.Changed {
		t.Fatal("unknown host key must not be classified as changed")
	}
	if !strings.Contains(err.Error(), "/root/.ssh/known_hosts") {
		t.Fatalf("error should identify the exact known_hosts file: %v", err)
	}

	changed := "@ WARNING: REMOTE HOST IDENTIFICATION HAS CHANGED!\nHost key verification failed."
	err = classifyHostKeyError("172.30.171.1", cfg, changed)
	if !errors.As(err, &hostErr) || !hostErr.Changed {
		t.Fatalf("changed host key must be classified as a mismatch, got %T: %v", err, err)
	}

	if err := classifyHostKeyError("172.30.171.1", cfg, "Permission denied (publickey)."); err != nil {
		t.Fatalf("non-host-key SSH error must not be classified as a host-key error: %v", err)
	}
}
