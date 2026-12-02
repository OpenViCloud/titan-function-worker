package kube

import (
	"context"
	"net/url"
	"time"
)

// LabelJobName is the label the Job controller puts on every pod of a Job.
const LabelJobName = "batch.kubernetes.io/job-name"

// RunUsage is what the worker reads of one run of a function's CronJob that has ended, to bill it: whose it is, the memory
// of the container, when the Job ended, and how long the code ran (titan-ops features/ovc-function/design.md#function-billing).
// Ran is false when nobody can say: the code never started, or the run ended with no pod left to read.
type RunUsage struct {
	Namespace  string
	JobName    string
	TenantId   string
	FunctionId string
	VersionId  string
	MemoryMiB  int
	EndedAt    time.Time
	Duration   time.Duration
	Ran        bool
}

// Minutes is the instance-minutes a run is billed: the time the code ran, rounded up to the minute, and one at least; none
// for a run whose time is unknown.
func (r RunUsage) Minutes() int {
	if !r.Ran {
		return 0
	}
	minutes := int((r.Duration + time.Minute - 1) / time.Minute)
	if minutes < 1 {
		return 1
	}
	return minutes
}

// plausibleStart: a container that never started reports startedAt as the epoch (measured on dev 2026-12-02: StartError),
// and a pod that was not read at all as the zero time.
var plausibleStart = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

type runPodKey struct{ namespace, job string }

// FinishedRuns lists the runs of the worker's CronJobs that have ended, with the time each ran. A Job ends with a Complete
// or a Failed condition (FailureTarget only says it is heading there: its pods are still terminating); the time is read
// from the function container of the Job's pod, which a Job keeps after it ended (CronJob history limit).
//
// A run stopped at its deadline may have no pod to read: read 4 s after Failed on the dev function cluster on 2026-12-02
// there was none, while with the real adapter the pod stayed 16 s after Failed (titan-ops
// features/ovc-function/design.md#function-logs-dev). With no pod left it ran as long as the deadline, which counts from
// the Job's start: a few seconds more than a container that stops at the deadline (and a minute more when that crosses a
// minute), and less than one that ignores SIGTERM and runs on for the grace period (seen on the same cluster). A pod that
// is left and shows no time is not billed, deadline or not. That rests on Failed coming after the pods are gone or
// terminated: for a container that ignores SIGTERM the dev function cluster showed, on 2026-12-02, the pod deleting with
// its container still running at FailureTarget, and Failed 13 s later with no pod left.
//
// A Job that is still running, names no function, or whose function container has no memory limit is no run to bill. A read
// of either list that fails fails the read: runs counted without their pods would be billed as unknown, and lost.
func (c *Client) FinishedRuns(ctx context.Context) ([]RunUsage, error) {
	var jobs struct {
		Items []struct {
			Metadata struct {
				Namespace string            `json:"namespace"`
				Name      string            `json:"name"`
				Labels    map[string]string `json:"labels"`
			} `json:"metadata"`
			Spec struct {
				ActiveDeadlineSeconds int `json:"activeDeadlineSeconds"`
				Template              struct {
					Spec struct {
						Containers []struct {
							Name      string `json:"name"`
							Resources struct {
								Limits map[string]string `json:"limits"`
							} `json:"resources"`
						} `json:"containers"`
					} `json:"spec"`
				} `json:"template"`
			} `json:"spec"`
			Status struct {
				Conditions []struct {
					Type               string    `json:"type"`
					Status             string    `json:"status"`
					Reason             string    `json:"reason"`
					LastTransitionTime time.Time `json:"lastTransitionTime"`
				} `json:"conditions"`
			} `json:"status"`
		} `json:"items"`
	}
	jobQuery := url.Values{"labelSelector": {LabelManagedBy + "=" + FieldManager}}
	if err := c.GetJSON(ctx, "/apis/batch/v1/jobs?"+jobQuery.Encode(), &jobs); err != nil {
		return nil, err
	}

	var pods struct {
		Items []struct {
			Metadata struct {
				Namespace string            `json:"namespace"`
				Labels    map[string]string `json:"labels"`
			} `json:"metadata"`
			Status struct {
				ContainerStatuses []struct {
					Name  string `json:"name"`
					State struct {
						Terminated *struct {
							StartedAt  time.Time `json:"startedAt"`
							FinishedAt time.Time `json:"finishedAt"`
						} `json:"terminated"`
					} `json:"state"`
				} `json:"containerStatuses"`
			} `json:"status"`
		} `json:"items"`
	}
	// Every phase: the pod of an ended run is Succeeded or Failed.
	podQuery := url.Values{"labelSelector": {LabelFunctionId + "," + LabelJobName}}
	if err := c.GetJSON(ctx, "/api/v1/pods?"+podQuery.Encode(), &pods); err != nil {
		return nil, err
	}
	ranFor := map[runPodKey]time.Duration{}
	hasPod := map[runPodKey]bool{}
	for _, pod := range pods.Items {
		hasPod[runPodKey{pod.Metadata.Namespace, pod.Metadata.Labels[LabelJobName]}] = true
		for _, container := range pod.Status.ContainerStatuses {
			terminated := container.State.Terminated
			if container.Name != "function" || terminated == nil || terminated.StartedAt.Before(plausibleStart) || terminated.FinishedAt.Before(terminated.StartedAt) {
				continue
			}
			ranFor[runPodKey{pod.Metadata.Namespace, pod.Metadata.Labels[LabelJobName]}] += terminated.FinishedAt.Sub(terminated.StartedAt)
		}
	}

	runs := []RunUsage{}
	for _, job := range jobs.Items {
		var endedAt time.Time
		deadlineExceeded := false
		for _, condition := range job.Status.Conditions {
			if condition.Status != "True" || (condition.Type != "Complete" && condition.Type != "Failed") {
				continue
			}
			endedAt = condition.LastTransitionTime.UTC()
			deadlineExceeded = condition.Type == "Failed" && condition.Reason == "DeadlineExceeded"
		}
		memory := 0
		for _, container := range job.Spec.Template.Spec.Containers {
			if container.Name != "function" {
				continue
			}
			if mib, ok := memoryMiB(container.Resources.Limits["memory"]); ok {
				memory = mib
			}
		}
		if endedAt.IsZero() || memory == 0 || job.Metadata.Labels[LabelFunctionId] == "" || job.Metadata.Labels[LabelTenantId] == "" {
			continue
		}
		run := RunUsage{
			Namespace: job.Metadata.Namespace, JobName: job.Metadata.Name,
			TenantId: job.Metadata.Labels[LabelTenantId], FunctionId: job.Metadata.Labels[LabelFunctionId],
			VersionId: job.Metadata.Labels[LabelVersionId], MemoryMiB: memory, EndedAt: endedAt,
		}
		if duration, found := ranFor[runPodKey{job.Metadata.Namespace, job.Metadata.Name}]; found {
			run.Duration, run.Ran = duration, true
		} else if !hasPod[runPodKey{job.Metadata.Namespace, job.Metadata.Name}] && deadlineExceeded && job.Spec.ActiveDeadlineSeconds > 0 {
			run.Duration, run.Ran = time.Duration(job.Spec.ActiveDeadlineSeconds)*time.Second, true
		}
		runs = append(runs, run)
	}
	return runs, nil
}
