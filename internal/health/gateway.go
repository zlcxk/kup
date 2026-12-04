package health

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

type gatewayCondition struct {
	Type    string `json:"type"`
	Status  string `json:"status"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

type gatewayObject struct {
	Metadata struct {
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
	} `json:"metadata"`
	Status struct {
		Conditions []gatewayCondition `json:"conditions"`
	} `json:"status"`
}

func (e *Engine) GatewayChecks(ctx context.Context) []Result {
	cases := []struct {
		resource string
		title    string
		required []string
		args     []string
	}{
		{"gatewayclasses.gateway.networking.k8s.io", "GatewayClass", []string{"Accepted"}, nil},
		{"gateways.gateway.networking.k8s.io", "Gateway", []string{"Accepted", "Programmed"}, []string{"-A"}},
		{"httproutes.gateway.networking.k8s.io", "HTTPRoute", []string{"Accepted", "ResolvedRefs"}, []string{"-A"}},
	}
	var out []Result
	for _, c := range cases {
		data, err := e.Cluster.GetJSON(ctx, c.resource, c.args...)
		if err != nil {
			out = append(out, Result{
				ID: "gateway/" + strings.ToLower(c.title), Title: c.title,
				Status: NOT_CHECKED, Detail: "resource not available: " + short(err.Error(), 200),
			})
			continue
		}
		var list struct {
			Items []gatewayObject `json:"items"`
		}
		if err := json.Unmarshal(data, &list); err != nil {
			out = append(out, Result{ID: "gateway/" + strings.ToLower(c.title), Title: c.title, Status: NOT_CHECKED, Detail: "parse error: " + err.Error()})
			continue
		}
		if len(list.Items) == 0 {
			out = append(out, Result{ID: "gateway/" + strings.ToLower(c.title), Title: c.title, Status: NOT_CHECKED, Detail: "no objects found"})
			continue
		}
		var bad []string
		for _, obj := range list.Items {
			name := obj.Metadata.Name
			if obj.Metadata.Namespace != "" {
				name = obj.Metadata.Namespace + "/" + name
			}
			conds := map[string]gatewayCondition{}
			for _, cond := range obj.Status.Conditions {
				conds[cond.Type] = cond
			}
			for _, req := range c.required {
				cond, ok := conds[req]
				if !ok {
					bad = append(bad, fmt.Sprintf("%s: missing %s condition", name, req))
					continue
				}
				if !strings.EqualFold(cond.Status, "True") {
					bad = append(bad, fmt.Sprintf("%s: %s=%s (%s)", name, req, cond.Status, cond.Reason))
				}
			}
		}
		if len(bad) > 0 {
			out = append(out, Result{
				ID: "gateway/" + strings.ToLower(c.title), Title: c.title, Status: FAIL, Severity: SeverityWarning,
				Detail: fmt.Sprintf("%d object(s) with bad conditions", len(bad)), Evidence: joinEvidence(bad, 10),
			})
		} else {
			out = append(out, Result{ID: "gateway/" + strings.ToLower(c.title), Title: c.title, Status: PASS,
				Detail: fmt.Sprintf("%d object(s) with expected conditions", len(list.Items))})
		}
	}
	return out
}
