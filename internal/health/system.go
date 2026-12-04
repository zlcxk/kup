package health

import (
	"fmt"
	"sort"
	"time"

	"k8s-upgrade/internal/version"
)

// osEOL records public end-of-life dates for the OS releases we support.
// A node past its EOL is blocked: upgrading Kubernetes on an unsupported OS is
// not a supported operation.
var osEOL = map[string]time.Time{
	"ubuntu/18.04": time.Date(2023, 5, 31, 0, 0, 0, 0, time.UTC),
	"ubuntu/20.04": time.Date(2025, 5, 31, 0, 0, 0, 0, time.UTC),
	"ubuntu/22.04": time.Date(2027, 4, 30, 0, 0, 0, 0, time.UTC),
	"ubuntu/24.04": time.Date(2029, 4, 30, 0, 0, 0, 0, time.UTC),
	"debian/11":    time.Date(2026, 8, 31, 0, 0, 0, 0, time.UTC),
	"debian/12":    time.Date(2028, 6, 30, 0, 0, 0, 0, time.UTC),
	"debian/13":    time.Date(2030, 6, 30, 0, 0, 0, 0, time.UTC),
}

func supportedOS(id, ver string) bool {
	_, ok := osEOL[id+"/"+ver]
	return ok
}

func (e *Engine) SystemChecks(facts map[string]Facts) []Result {
	names := make([]string, 0, len(facts))
	for n := range facts {
		names = append(names, n)
	}
	sort.Strings(names)

	var out []Result
	for _, name := range names {
		f := facts[name]
		prefix := "system/" + name + "/"

		// OS support and EOL.
		key := f.OSID + "/" + f.OSVersion
		if !supportedOS(f.OSID, f.OSVersion) {
			out = append(out, Result{
				ID: prefix + "os", Title: "OS support (" + name + ")", Status: FAIL, Severity: SeverityBlocking,
				Detail: fmt.Sprintf("unsupported OS %s %s (supported: Ubuntu 22.04/24.04, Debian 12/13)", f.OSID, f.OSVersion),
			})
		} else if eol := osEOL[key]; time.Now().UTC().After(eol) {
			out = append(out, Result{
				ID: prefix + "os", Title: "OS support (" + name + ")", Status: FAIL, Severity: SeverityBlocking,
				Detail: fmt.Sprintf("%s %s reached end of life on %s", f.OSID, f.OSVersion, eol.Format("2006-01-02")),
			})
		} else {
			out = append(out, Result{
				ID: prefix + "os", Title: "OS support (" + name + ")", Status: PASS, Severity: SeverityBlocking,
				Detail: fmt.Sprintf("%s %s (EOL %s)", f.OSID, f.OSVersion, osEOL[key].Format("2006-01-02")),
			})
		}

		// Architecture.
		switch f.Arch {
		case "amd64", "x86_64", "arm64", "aarch64":
			out = append(out, Result{ID: prefix + "arch", Title: "CPU architecture (" + name + ")", Status: PASS, Detail: f.Arch})
		default:
			out = append(out, Result{
				ID: prefix + "arch", Title: "CPU architecture (" + name + ")", Status: FAIL, Severity: SeverityBlocking,
				Detail: "unsupported architecture " + f.Arch,
			})
		}

		// cgroup.
		if e.Target.Minor >= e.Config.Exec.CgroupV2FromMinor {
			if f.Cgroup == "cgroup2fs" {
				out = append(out, Result{ID: prefix + "cgroup", Title: "cgroup v2 (" + name + ")", Status: PASS, Detail: "cgroup2fs"})
			} else {
				out = append(out, Result{
					ID: prefix + "cgroup", Title: "cgroup v2 (" + name + ")", Status: FAIL, Severity: SeverityBlocking,
					Detail: fmt.Sprintf("Kubernetes 1.%d requires cgroup v2, node reports %q", e.Target.Minor, f.Cgroup),
				})
			}
		} else {
			out = append(out, Result{ID: prefix + "cgroup", Title: "cgroup (" + name + ")", Status: PASS, Detail: f.Cgroup})
		}

		// Container runtime.
		if f.ContainerdActive && f.CRIOK {
			out = append(out, Result{ID: prefix + "containerd", Title: "Container runtime (" + name + ")", Status: PASS, Detail: "containerd active, CRI responsive"})
		} else {
			out = append(out, Result{
				ID: prefix + "containerd", Title: "Container runtime (" + name + ")", Status: FAIL, Severity: SeverityBlocking,
				Detail: fmt.Sprintf("containerd active=%t, CRI responsive=%t", f.ContainerdActive, f.CRIOK),
			})
		}

		// Disk.
		if f.DiskAvailBytes >= e.Config.Exec.DiskMinFreeBytes {
			out = append(out, Result{
				ID: prefix + "disk", Title: "Disk space (" + name + ")", Status: PASS,
				Detail: fmt.Sprintf("%.1f GiB available", float64(f.DiskAvailBytes)/(1<<30)),
			})
		} else {
			out = append(out, Result{
				ID: prefix + "disk", Title: "Disk space (" + name + ")", Status: FAIL, Severity: SeverityBlocking,
				Detail: fmt.Sprintf("only %.1f GiB available; minimum is %.1f GiB", float64(f.DiskAvailBytes)/(1<<30), float64(e.Config.Exec.DiskMinFreeBytes)/(1<<30)),
			})
		}

		// Time sync is a warning: a drifting clock breaks certificates but is
		// frequently transient.
		if f.NTPSynchronized == "yes" {
			out = append(out, Result{ID: prefix + "ntp", Title: "Time synchronization (" + name + ")", Status: PASS, Detail: "NTP synchronized"})
		} else {
			out = append(out, Result{
				ID: prefix + "ntp", Title: "Time synchronization (" + name + ")", Status: FAIL, Severity: SeverityWarning,
				Detail: "NTP synchronization is " + f.NTPSynchronized + "; certificate validation may fail",
			})
		}
	}
	return out
}

// PackageVersionChecks verifies that installed components do not exceed the
// target version and that kubeadm matches expectations.
func (e *Engine) PackageVersionChecks(facts map[string]Facts) []Result {
	var out []Result
	for name, f := range facts {
		for pkg, installed := range map[string]string{
			"kubeadm": f.KubeadmPackage,
			"kubelet": f.KubeletPackage,
			"kubectl": f.KubectlPackage,
		} {
			if installed == "" {
				continue
			}
			v, err := parseAptVersion(installed)
			if err != nil {
				out = append(out, Result{
					ID: "package/" + name + "/" + pkg, Title: pkg + " version (" + name + ")",
					Status: FAIL, Severity: SeverityWarning, Detail: "cannot parse installed version " + installed,
				})
				continue
			}
			if v.After(e.Target) {
				out = append(out, Result{
					ID: "package/" + name + "/" + pkg, Title: pkg + " version (" + name + ")",
					Status: FAIL, Severity: SeverityBlocking,
					Detail: fmt.Sprintf("installed %s is newer than target %s; refusing to downgrade", installed, e.Target),
				})
			}
		}
	}
	return out
}

func parseAptVersion(s string) (version.Version, error) {
	// Debian versions are "<upstream>-<revision>"; parse the upstream part.
	upstream := s
	for i := 0; i < len(s); i++ {
		if s[i] == '-' {
			upstream = s[:i]
			break
		}
	}
	return version.Parse(upstream)
}
