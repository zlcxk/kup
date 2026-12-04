package version

import "fmt"

// SkewResult holds non-fatal observations plus blocking violations.
type SkewResult struct {
	Violations []string
	Warnings   []string
}

func (r SkewResult) OK() bool { return len(r.Violations) == 0 }

func (r *SkewResult) violation(format string, args ...any) {
	r.Violations = append(r.Violations, fmt.Sprintf(format, args...))
}

func (r *SkewResult) warn(format string, args ...any) {
	r.Warnings = append(r.Warnings, fmt.Sprintf(format, args...))
}

// CheckKubelet validates one node's kubelet against the API server version:
// kubelet must not be newer than the API server and may lag by at most three
// minor versions.
func CheckKubelet(apiServer, kubelet Version) error {
	if kubelet.After(apiServer) {
		return fmt.Errorf("kubelet %s is newer than the API server %s (not supported by the version skew policy)", kubelet, apiServer)
	}
	if diff := kubelet.MinorDiff(apiServer); diff > 3 {
		return fmt.Errorf("kubelet %s is more than three minors behind the API server %s", kubelet, apiServer)
	}
	return nil
}

// CheckHA validates a set of simultaneously running API server versions:
// the newest and oldest may differ by at most one minor.
func CheckHA(apiServers []Version) error {
	if len(apiServers) == 0 {
		return nil
	}
	minV, maxV := apiServers[0], apiServers[0]
	for _, v := range apiServers[1:] {
		if v.Before(minV) {
			minV = v
		}
		if v.After(maxV) {
			maxV = v
		}
	}
	if minV.MinorDiff(maxV) > 1 {
		return fmt.Errorf("API server minor skew is too large: oldest %s, newest %s (latest and oldest may differ by at most one minor)", minV, maxV)
	}
	return nil
}

// CheckKubectl validates the operator host's kubectl against the API server:
// it may be at most one minor older or newer.
func CheckKubectl(kubectl, apiServer Version) error {
	if d := kubectl.MinorDiff(apiServer); d < -1 || d > 1 {
		return fmt.Errorf("local kubectl %s is not within one minor of the API server %s", kubectl, apiServer)
	}
	return nil
}

// CheckStageEnd asserts that every component reached the target version.
func CheckStageEnd(target Version, kubelets, apiServers []Version) error {
	for _, v := range apiServers {
		if !v.Equal(target) {
			return fmt.Errorf("API server %s has not reached target %s", v, target)
		}
	}
	for _, v := range kubelets {
		if !v.Equal(target) {
			return fmt.Errorf("kubelet %s has not reached target %s", v, target)
		}
	}
	return nil
}
