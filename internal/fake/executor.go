package fake

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"k8s-upgrade/internal/executor"
)

// Executor is a deterministic stand-in for an SSH executor bound to one Host.
type Executor struct {
	Host *Host
}

func (e *Executor) Describe() string { return "fake://" + e.Host.Name }

func (e *Executor) Run(ctx context.Context, cmd executor.Command) (*executor.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	e.Host.CallLog = append(e.Host.CallLog, cmd)
	if msg, ok := e.Host.FailOps[cmd.Op]; ok {
		return result(cmd, "", 1, msg), nil
	}
	if cmd.Op == executor.OpSystemctl {
		action := cmd.Meta["action"]
		if action == "" && len(cmd.Args) > 0 {
			action = cmd.Args[0]
		}
		if msg, ok := e.Host.FailActions[action]; ok {
			return result(cmd, "", 1, msg), nil
		}
	}

	switch cmd.Op {
	case executor.OpProbe:
		if cmd.Meta["purpose"] == "snapshot-space" {
			requiredKB, _ := strconv.ParseInt(cmd.Meta["required_kb"], 10, 64)
			availableKB := e.Host.DiskAvail / 1024
			if requiredKB <= 0 || availableKB < requiredKB {
				return result(cmd, "", 1, fmt.Sprintf("insufficient /var/tmp space: available %dKB, required %dKB", availableKB, requiredKB)), nil
			}
			return result(cmd, "snapshot space available", 0, ""), nil
		}
		return result(cmd, e.Host.probeOutput(), 0, ""), nil

	case executor.OpEtcdctl:
		switch cmd.Meta["purpose"] {
		case "snapshot-tool-probe":
			out := fmt.Sprintf("etcdctl version: %s\nAPI version: 3.5\n", e.Host.EtcdctlVersion)
			if e.Host.EtcdutlAvailable {
				out += "etcdutl version: 3.5.16\nAPI version: 3.5\n"
			}
			return result(cmd, out, 0, ""), nil
		case "snapshot-endpoint-health":
			return result(cmd, "https://127.0.0.1:2379 is healthy", 0, ""), nil
		case "snapshot-save":
			if e.Host.FailEtcdSnapshot {
				return result(cmd, "", 1, "injected etcdctl snapshot failure"), nil
			}
			e.Host.Files[cmd.Meta["path"]] = string(e.Host.snapshotBytes())
			return result(cmd, "Snapshot saved", 0, ""), nil
		case "snapshot-status":
			return result(cmd, `{"hash":12345,"revision":42,"totalKey":10,"totalSize":2048}`, 0, ""), nil
		}
		return result(cmd, "", 0, ""), nil

	case executor.OpDpkgQuery:
		pkg := cmd.Meta["package"]
		if v, ok := e.Host.packageVersion(pkg); ok {
			return result(cmd, v, 0, ""), nil
		}
		return result(cmd, "", 1, "dpkg-query: no packages found matching "+pkg), nil

	case executor.OpKubeadmVersion:
		if e.Host.KubeadmVersion == "" {
			return result(cmd, "", 1, "kubeadm: command not found"), nil
		}
		return result(cmd, e.Host.KubeadmVersion, 0, ""), nil

	case executor.OpKeyringCheck:
		if !e.Host.KeyringOK {
			return result(cmd, "", 1, "missing keyring"), nil
		}
		return result(cmd, sumFor([]byte("fake-keyring"))+"  "+cmd.Meta["path"], 0, ""), nil

	case executor.OpReadFile:
		path := cmd.Meta["path"]
		if content, ok := e.Host.Files[path]; ok {
			return result(cmd, content, 0, ""), nil
		}
		return result(cmd, "", 1, "No such file or directory"), nil

	case executor.OpWriteFile:
		path := cmd.Meta["path"]
		e.Host.Files[path] = string(cmd.Stdin)
		e.Host.RepoLine = strings.TrimSpace(string(cmd.Stdin))
		return result(cmd, "", 0, ""), nil

	case executor.OpAptUpdate:
		if e.Host.RepoLine == "" {
			return result(cmd, "", 1, "E: The list of sources could not be read."), nil
		}
		return result(cmd, "Reading package lists...", 0, ""), nil

	case executor.OpAptResolve:
		target := cmd.Meta["target"]
		pkgs := strings.Split(cmd.Meta["packages"], ",")
		return result(cmd, policyOutput(e.Host, target, pkgs), 0, ""), nil

	case executor.OpAptSimulate:
		specs := strings.Split(cmd.Meta["packages"], ",")
		allowHeld := containsArg(cmd.Args, "--allow-change-held-packages")
		var out strings.Builder
		for _, spec := range specs {
			name, version, _ := strings.Cut(spec, "=")
			if e.Host.Holds[name] && !allowHeld {
				return result(cmd, "", 100, "E: Held packages were changed and -y was used without --allow-change-held-packages."), nil
			}
			fmt.Fprintf(&out, "Inst %s [%s] (%s Simulation)\n", name, e.Host.Installed[name], version)
		}
		for _, change := range e.Host.SimulatedChanges {
			fields := strings.Fields(change)
			if len(fields) >= 2 {
				pkg := fields[1]
				if e.Host.Holds[pkg] && !allowHeld {
					return result(cmd, "", 100, "E: Held packages were changed and -y was used without --allow-change-held-packages."), nil
				}
			}
			out.WriteString(change)
			out.WriteByte('\n')
		}
		return result(cmd, out.String(), 0, ""), nil

	case executor.OpAptInstall:
		specs := strings.Split(cmd.Meta["packages"], ",")
		for _, spec := range specs {
			name, _, _ := strings.Cut(spec, "=")
			if e.Host.Holds[name] {
				return result(cmd, "", 100, "E: held package "+name+" cannot be changed"), nil
			}
		}
		for _, spec := range specs {
			name, ver, ok := strings.Cut(spec, "=")
			if !ok {
				continue
			}
			e.Host.Installed[name] = ver
		}
		for _, spec := range specs {
			name, _, _ := strings.Cut(spec, "=")
			// Installing a new kubelet package must not imply that the running
			// kubelet has restarted. The systemctl restart mutation below is
			// what advances the simulated running version.
			if name == "kubelet" {
				continue
			}
			e.Host.setUpstreamVersion(name)
		}
		return result(cmd, "Setting up packages...", 0, ""), nil

	case executor.OpAptMark:
		hold := cmd.Meta["hold"] == "true"
		for _, p := range strings.Split(cmd.Meta["packages"], ",") {
			if p != "" {
				e.Host.Holds[p] = hold
			}
		}
		return result(cmd, "", 0, ""), nil

	case executor.OpAptShowHold:
		return result(cmd, e.Host.holds(), 0, ""), nil

	case executor.OpSystemctl:
		action := cmd.Meta["action"]
		if action == "" && len(cmd.Args) > 0 {
			action = cmd.Args[0]
		}
		switch action {
		case "is-active":
			if e.Host.ServiceActive {
				return result(cmd, "active", 0, ""), nil
			}
			return result(cmd, "inactive", 3, ""), nil
		case "daemon-reload":
			return result(cmd, "", 0, ""), nil
		case "restart":
			if _, ok := e.Host.Installed["kubelet"]; !ok {
				return result(cmd, "", 1, "Unit kubelet.service not found"), nil
			}
			e.Host.ServiceActive = true
			e.Host.setUpstreamVersion("kubelet")
			return result(cmd, "", 0, ""), nil
		default:
			return result(cmd, "", 0, ""), nil
		}

	case executor.OpKubeadmPlan:
		return result(cmd, "Components that must be upgraded:\n  kubeadm\n  kubelet\n  kubectl", 0, ""), nil

	case executor.OpKubeadmApply:
		if _, ok := e.Host.Installed["kubeadm"]; !ok {
			return result(cmd, "", 1, "kubeadm is not installed"), nil
		}
		e.Host.APIServerVersion = upstreamOf(e.Host.Installed["kubeadm"])
		return result(cmd, "[upgrade/apply] SUCCESS!", 0, ""), nil

	case executor.OpKubeadmNode:
		if _, ok := e.Host.Installed["kubeadm"]; !ok {
			return result(cmd, "", 1, "kubeadm is not installed"), nil
		}
		if e.Host.IsControlPlane() {
			e.Host.APIServerVersion = upstreamOf(e.Host.Installed["kubeadm"])
		} else {
			e.Host.KubeletNodeUpgraded = true
		}
		return result(cmd, "[upgrade/node] SUCCESS!", 0, ""), nil

	case executor.OpSha256:
		path := cmd.Meta["path"]
		content := []byte(e.Host.Files[path])
		if content == nil || len(content) == 0 {
			return result(cmd, "", 1, "snapshot file does not exist"), nil
		}
		return result(cmd, fmt.Sprintf("%s  %s\n%d\n", sumFor(content), path, len(content)), 0, ""), nil

	case executor.OpGeneric:
		if cmd.Path == "/bin/rm" && len(cmd.Args) >= 3 {
			delete(e.Host.Files, cmd.Args[len(cmd.Args)-1])
		}
		return result(cmd, "", 0, ""), nil

	default:
		return result(cmd, "", 0, ""), nil
	}
}

func (e *Executor) FetchFile(ctx context.Context, remotePath, localPath string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	content, ok := e.Host.Files[remotePath]
	if !ok {
		return fmt.Errorf("fake: remote snapshot %s does not exist", remotePath)
	}
	if err := os.MkdirAll(filepath.Dir(localPath), 0o750); err != nil {
		return err
	}
	return os.WriteFile(localPath, []byte(content), 0o600)
}

func containsArg(args []string, want string) bool {
	for _, arg := range args {
		if arg == want {
			return true
		}
	}
	return false
}

func result(cmd executor.Command, stdout string, code int, stderr string) *executor.Result {
	return &executor.Result{
		Op:       cmd.Op,
		Display:  cmd.Path + " " + strings.Join(cmd.Args, " "),
		Stdout:   stdout,
		Stderr:   stderr,
		ExitCode: code,
	}
}

func policyOutput(h *Host, target string, pkgs []string) string {
	available := h.RepoVersions[target]
	var b strings.Builder
	for _, pkg := range pkgs {
		fmt.Fprintf(&b, "%s:\n", pkg)
		installed := h.Installed[pkg]
		if installed == "" {
			installed = "(none)"
		}
		fmt.Fprintf(&b, "  Installed: %s\n", installed)
		if available {
			candidate := target + "-1.1"
			fmt.Fprintf(&b, "  Candidate: %s\n", candidate)
			fmt.Fprintf(&b, "  Version table:\n")
			fmt.Fprintf(&b, "     %s 500\n", candidate)
			fmt.Fprintf(&b, "        500 https://mirror.example/kubernetes/v%s/deb  Packages\n", minorOf(target))
		} else {
			fmt.Fprintf(&b, "  Candidate: (none)\n")
			fmt.Fprintf(&b, "  Version table:\n")
		}
	}
	return b.String()
}

func minorOf(v string) string {
	parts := strings.Split(v, ".")
	if len(parts) < 2 {
		return v
	}
	return parts[0] + "." + parts[1]
}

// AvailableTargets sets which upstream versions the mirror provides.
func AvailableTargets(h *Host, versions ...string) {
	for _, v := range versions {
		h.RepoVersions[v] = true
	}
}

// SortedCalls returns the node's command log as human-readable lines.
func SortedCalls(h *Host) []string {
	out := make([]string, 0, len(h.CallLog))
	for _, c := range h.CallLog {
		out = append(out, string(c.Op))
	}
	sort.Strings(out)
	return out
}
