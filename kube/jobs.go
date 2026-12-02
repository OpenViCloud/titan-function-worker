package kube

import (
	"context"
	"net/http"
	"net/url"
	"time"
)

// AnnotationRunLogged marks a run's Job whose stop at its deadline is in the function's log, so the line is written
// once.
const AnnotationRunLogged = "titan/run-logged"

// JobState is what the worker reads of one run of a function's CronJob: its labels, its deadline, when the Job failed
// for passing it (zero when it did not), and whether that is logged already.
type JobState struct {
	Namespace          string
	Name               string
	TenantId           string
	FunctionId         string
	VersionId          string
	DeadlineSeconds    int
	DeadlineExceededAt time.Time
	Logged             bool
}

// WorkerJobs lists the Jobs of every namespace that the worker's CronJobs started (template 3 labels its Jobs).
func (c *Client) WorkerJobs(ctx context.Context) ([]JobState, error) {
	var list struct {
		Items []struct {
			Metadata struct {
				Namespace   string            `json:"namespace"`
				Name        string            `json:"name"`
				Labels      map[string]string `json:"labels"`
				Annotations map[string]string `json:"annotations"`
			} `json:"metadata"`
			Spec struct {
				ActiveDeadlineSeconds int `json:"activeDeadlineSeconds"`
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
	query := url.Values{"labelSelector": {LabelManagedBy + "=" + FieldManager}}
	if err := c.GetJSON(ctx, "/apis/batch/v1/jobs?"+query.Encode(), &list); err != nil {
		return nil, err
	}
	jobs := []JobState{}
	for _, item := range list.Items {
		job := JobState{
			Namespace: item.Metadata.Namespace, Name: item.Metadata.Name,
			TenantId: item.Metadata.Labels[LabelTenantId], FunctionId: item.Metadata.Labels[LabelFunctionId],
			VersionId: item.Metadata.Labels[LabelVersionId], DeadlineSeconds: item.Spec.ActiveDeadlineSeconds,
			Logged: item.Metadata.Annotations[AnnotationRunLogged] == "true",
		}
		// Failed, not FailureTarget: the Job controller sets Failed once the run's pods have terminated.
		for _, condition := range item.Status.Conditions {
			if condition.Type == "Failed" && condition.Status == "True" && condition.Reason == "DeadlineExceeded" {
				job.DeadlineExceededAt = condition.LastTransitionTime.UTC()
			}
		}
		jobs = append(jobs, job)
	}
	return jobs, nil
}

// MarkRunLogged annotates a run's Job: its stop is in the function's log.
func (c *Client) MarkRunLogged(ctx context.Context, namespace, name string) error {
	body := []byte(`{"metadata":{"annotations":{"` + AnnotationRunLogged + `":"true"}}}`)
	_, err := c.send(ctx, http.MethodPatch, jobPath(namespace, name), "application/merge-patch+json", body)
	return err
}
