package cli

import (
	"fmt"
	"strings"

	"k8s-upgrade/internal/health"
	"k8s-upgrade/internal/state"
)

func printChecks(checks []health.Result) {
	for _, c := range checks {
		detail := c.Detail
		if detail == "" && len(c.Evidence) > 0 {
			detail = c.Evidence[0]
		}
		fmt.Printf("[%-11s] %-48s %s\n", c.Status, c.Title, detail)
		if len(c.Evidence) > 0 && c.Detail != "" {
			for _, e := range c.Evidence {
				fmt.Printf("            %s\n", e)
			}
		}
	}
}

func checkBlocking(checks []health.Result) error {
	bad := health.BlockingFailures(checks)
	if len(bad) == 0 {
		return nil
	}
	var lines []string
	for _, b := range bad {
		lines = append(lines, fmt.Sprintf("%s: %s", b.Title, b.Detail))
	}
	return withCode(ExitBlocked, fmt.Errorf("preflight blocked by %d check(s):\n  - %s", len(bad), strings.Join(lines, "\n  - ")))
}

func summarizeChecks(checks []health.Result) {
	counts := map[health.Status]int{}
	for _, c := range checks {
		counts[c.Status]++
	}
	fmt.Printf("\nChecks: %d PASS, %d FAIL, %d NOT_CHECKED, %d SKIPPED, %d MANUAL\n",
		counts[health.PASS], counts[health.FAIL], counts[health.NOT_CHECKED], counts[health.SKIPPED], counts[health.MANUAL])
}

func packagesFromState(st *state.StageState) map[string]map[string]string {
	out := map[string]map[string]string{}
	for _, n := range st.Nodes {
		if len(n.Packages) == 0 {
			continue
		}
		m := make(map[string]string, len(n.Packages))
		for k, v := range n.Packages {
			m[k] = v
		}
		out[n.Name] = m
	}
	return out
}
