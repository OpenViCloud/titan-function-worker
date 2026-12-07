package kube

import (
	"context"
	"net/url"
)

// FieldManagerSuspension owns what a tenant's suspension puts on a function: the Service's visibility label, the
// CronJob's suspend, and the min-scale of the revision that serves. A deploy applies as FieldManager, whose objects
// hold none of them, so it leaves them; a resume applies the same objects without the label, with suspend false and
// with the template's min-scale, which takes off what the suspension set
// (titan-ops features/ovc-function/design.md#function-lifecycle).
const FieldManagerSuspension = "titan-function-worker-suspension"

// LabelVisibility set to VisibilityClusterLocal takes a Knative Service off the public gateway: it answers only inside
// the cluster.
const (
	LabelVisibility        = "networking.knative.dev/visibility"
	VisibilityClusterLocal = "cluster-local"
)

// ServiceSuspension is the part of a function's Knative Service a suspension owns: the visibility label, or no label.
// Applied server-side onto a Service that is not there, it would make one, so it is applied only to a Service read.
func ServiceSuspension(namespace, function string, suspended bool) Object {
	metadata := map[string]any{"name": function, "namespace": namespace}
	if suspended {
		metadata["labels"] = map[string]any{LabelVisibility: VisibilityClusterLocal}
	}
	return Object{"apiVersion": "serving.knative.dev/v1", "kind": "Service", "metadata": metadata}
}

// AnnotationMinScale is how many instances Knative keeps running with no request: on the Service's template for a
// revision to be made with it, and on a Revision, where a change is followed without a new revision.
const AnnotationMinScale = "autoscaling.knative.dev/min-scale"

// KeepsInstances is whether a min-scale annotation keeps an instance running with no request: any value other than empty
// or "0" (the deploy validates the number).
func KeepsInstances(minScale string) bool {
	return minScale != "" && minScale != "0"
}

// RevisionSuspension is the part of a function's serving Revision a suspension owns: its min-scale, zero while the
// tenant is suspended so that no instance is kept, and the template's own min-scale otherwise (zero when the template
// names none). The autoscaler follows a change of it on a running Revision, so no new revision is made (titan-ops
// features/ovc-function/design.md#function-lifecycle). Applied only to a Revision that is there.
func RevisionSuspension(namespace, revision string, suspended bool, templateMinScale string) Object {
	minScale := templateMinScale
	if suspended || minScale == "" {
		minScale = "0"
	}
	return Object{
		"apiVersion": "serving.knative.dev/v1", "kind": "Revision",
		"metadata": map[string]any{"name": revision, "namespace": namespace, "annotations": map[string]any{AnnotationMinScale: minScale}},
	}
}

// CronJobSuspension is the part of a function's CronJob a suspension owns: its suspend.
func CronJobSuspension(namespace, function string, suspended bool) Object {
	return Object{
		"apiVersion": "batch/v1", "kind": "CronJob",
		"metadata": map[string]any{"name": function + "-cron", "namespace": namespace},
		"spec":     map[string]any{"suspend": suspended},
	}
}

// CronJobState is what the worker reads of a function's CronJob: whether it exists, its schedule, whether it is
// suspended, and the version its runs start.
type CronJobState struct {
	Exists    bool
	Schedule  string
	Suspend   bool
	VersionId string
}

// CronJob reads a function's CronJob; one that is not there is a CronJobState that does not exist, not an error.
func (c *Client) CronJob(ctx context.Context, namespace, function string) (CronJobState, error) {
	var cron struct {
		Spec struct {
			Schedule    string `json:"schedule"`
			Suspend     bool   `json:"suspend"`
			JobTemplate struct {
				Spec struct {
					Template struct {
						Metadata struct {
							Labels map[string]string `json:"labels"`
						} `json:"metadata"`
					} `json:"template"`
				} `json:"spec"`
			} `json:"jobTemplate"`
		} `json:"spec"`
	}
	err := c.GetJSON(ctx, CronJobPath(namespace, function), &cron)
	if IsNotFound(err) {
		return CronJobState{}, nil
	}
	if err != nil {
		return CronJobState{}, err
	}
	return CronJobState{
		Exists: true, Schedule: cron.Spec.Schedule, Suspend: cron.Spec.Suspend,
		VersionId: cron.Spec.JobTemplate.Spec.Template.Metadata.Labels[LabelVersionId],
	}, nil
}

func jobPath(namespace, name string) string {
	return "/apis/batch/v1/namespaces/" + url.PathEscape(namespace) + "/jobs/" + url.PathEscape(name)
}
