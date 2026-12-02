package kube

import (
	"context"
	"net/url"
	"strconv"
	"strings"
)

// PodUsage is what the worker reads of one pod of a function to count it for billing: whose it is and the memory its
// container holds (titan-ops features/ovc-function/design.md#function-billing).
type PodUsage struct {
	Namespace  string
	Name       string
	TenantId   string
	FunctionId string
	VersionId  string
	MemoryMiB  int
}

// FunctionPods lists the pods of every function in every namespace that hold a sandbox: Running, so a pod that is being
// deleted still counts (its microVM is held until the pod is gone), and neither a pull pod, which carries the function's
// labels too (pull-attempt) and is the platform's, nor the pod of a cron run (job-name), which is billed when it ends
// (FinishedRuns). A pod with no memory limit on its function's container is left out: it cannot be priced, and the
// namespace's LimitRange gives every container one.
func (c *Client) FunctionPods(ctx context.Context) ([]PodUsage, error) {
	var list struct {
		Items []struct {
			Metadata struct {
				Namespace string            `json:"namespace"`
				Name      string            `json:"name"`
				Labels    map[string]string `json:"labels"`
			} `json:"metadata"`
			Spec struct {
				Containers []struct {
					Name      string `json:"name"`
					Resources struct {
						Limits map[string]string `json:"limits"`
					} `json:"resources"`
				} `json:"containers"`
			} `json:"spec"`
		} `json:"items"`
	}
	query := url.Values{
		"labelSelector": {LabelFunctionId + ",!" + LabelPullAttempt + ",!" + LabelJobName},
		"fieldSelector": {"status.phase=Running"},
	}
	if err := c.GetJSON(ctx, "/api/v1/pods?"+query.Encode(), &list); err != nil {
		return nil, err
	}
	pods := []PodUsage{}
	for _, item := range list.Items {
		memory := 0
		for _, container := range item.Spec.Containers {
			// Knative names the container of an HTTP function user-container.
			if container.Name != "user-container" {
				continue
			}
			if mib, ok := memoryMiB(container.Resources.Limits["memory"]); ok {
				memory = mib
			}
		}
		if memory == 0 {
			continue
		}
		pods = append(pods, PodUsage{
			Namespace: item.Metadata.Namespace, Name: item.Metadata.Name,
			TenantId: item.Metadata.Labels[LabelTenantId], FunctionId: item.Metadata.Labels[LabelFunctionId],
			VersionId: item.Metadata.Labels[LabelVersionId], MemoryMiB: memory,
		})
	}
	return pods, nil
}

// memoryMiB reads a Kubernetes memory quantity as the API server writes one for the sizes of a function: a whole number
// of bytes, Ki, Mi or Gi. Anything else (a fraction, a decimal suffix, a negative) does not parse.
func memoryMiB(quantity string) (int, bool) {
	units := []struct {
		suffix string
		bytes  int64
	}{{"Gi", 1 << 30}, {"Mi", 1 << 20}, {"Ki", 1 << 10}, {"", 1}}
	for _, unit := range units {
		if !strings.HasSuffix(quantity, unit.suffix) {
			continue
		}
		number, err := strconv.ParseInt(strings.TrimSuffix(quantity, unit.suffix), 10, 64)
		if err != nil || number <= 0 {
			return 0, false
		}
		return int(number * unit.bytes >> 20), true
	}
	return 0, false
}
