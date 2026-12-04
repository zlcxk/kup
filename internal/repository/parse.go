// Package repository manages the Kubernetes APT source and package versions.
package repository

import (
	"fmt"
	"regexp"
	"strings"

	"k8s-upgrade/internal/version"
)

// Policy is the parsed `apt-cache policy <pkg>` output for one package.
type Policy struct {
	Installed string
	Candidate string
	Versions  []string
}

var policyVersionRe = regexp.MustCompile(`^\s{4,}(\S+)\s+\d+`)

// ParsePolicy parses `apt-cache policy kubeadm kubelet kubectl` output.
func ParsePolicy(out string) map[string]Policy {
	result := map[string]Policy{}
	var current string
	for _, raw := range strings.Split(out, "\n") {
		line := strings.TrimRight(raw, "\r")
		if line == "" {
			continue
		}
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(line, " ") && strings.HasSuffix(trimmed, ":") {
			current = strings.TrimSuffix(trimmed, ":")
			if _, ok := result[current]; !ok {
				result[current] = Policy{}
			}
			continue
		}
		if current == "" {
			continue
		}
		p := result[current]
		switch {
		case strings.HasPrefix(trimmed, "Installed:"):
			p.Installed = strings.TrimSpace(strings.TrimPrefix(trimmed, "Installed:"))
		case strings.HasPrefix(trimmed, "Candidate:"):
			p.Candidate = strings.TrimSpace(strings.TrimPrefix(trimmed, "Candidate:"))
		default:
			if m := policyVersionRe.FindStringSubmatch(line); m != nil {
				p.Versions = append(p.Versions, m[1])
			}
		}
		result[current] = p
	}
	return result
}

// SelectExact picks the concrete APT version that implements target.
// Repository versions are usually "<upstream>-<packaging>" (e.g. 1.34.13-1.1),
// so a plain string equality check is not enough.
func SelectExact(p Policy, target version.Version) (string, error) {
	want := target.String()
	if p.Candidate != "" && matchesTarget(p.Candidate, want) {
		return p.Candidate, nil
	}
	for _, v := range p.Versions {
		if matchesTarget(v, want) {
			return v, nil
		}
	}
	if p.Candidate == want {
		return p.Candidate, nil
	}
	return "", fmt.Errorf("APT repository does not provide %s (candidate: %q)", want, p.Candidate)
}

func matchesTarget(candidate, want string) bool {
	return candidate == want || strings.HasPrefix(candidate, want+"-")
}

// ParseShowHold parses `apt-mark showhold` output into a set.
func ParseShowHold(out string) map[string]bool {
	held := map[string]bool{}
	for _, line := range strings.Split(out, "\n") {
		name := strings.TrimSpace(line)
		if name != "" {
			held[name] = true
		}
	}
	return held
}
