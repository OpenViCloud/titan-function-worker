package kube

import (
	"context"
	"net/url"
)

const knativeServing = "/apis/serving.knative.dev/v1/namespaces/"

// KnativeServicePath is the API path of the Knative Service name in namespace, to read or delete it.
func KnativeServicePath(namespace, name string) string {
	return knativeServing + url.PathEscape(namespace) + "/services/" + url.PathEscape(name)
}

// ServiceState is what the worker reads of a Knative Service: whether it exists, whether it answers only inside the
// cluster (a suspended tenant's), the revision its template names and the instances that template keeps running
// (TemplateMinScale, empty when the template names none), and its latest revisions as Knative reports them
// (latestReadyRevisionName stays on the last revision that was Ready while a newer one is not).
type ServiceState struct {
	Exists                bool
	ClusterLocal          bool
	TemplateRevision      string
	TemplateMinScale      string
	LatestReadyRevision   string
	LatestCreatedRevision string
}

// KnativeService reads one Knative Service; one that is not there is a ServiceState that does not exist, not an error.
func (c *Client) KnativeService(ctx context.Context, namespace, name string) (ServiceState, error) {
	var service struct {
		Metadata struct {
			Labels map[string]string `json:"labels"`
		} `json:"metadata"`
		Spec struct {
			Template struct {
				Metadata struct {
					Name        string            `json:"name"`
					Annotations map[string]string `json:"annotations"`
				} `json:"metadata"`
			} `json:"template"`
		} `json:"spec"`
		Status struct {
			LatestReadyRevisionName   string `json:"latestReadyRevisionName"`
			LatestCreatedRevisionName string `json:"latestCreatedRevisionName"`
		} `json:"status"`
	}
	err := c.GetJSON(ctx, KnativeServicePath(namespace, name), &service)
	if IsNotFound(err) {
		return ServiceState{}, nil
	}
	if err != nil {
		return ServiceState{}, err
	}
	return ServiceState{
		Exists:                true,
		ClusterLocal:          service.Metadata.Labels[LabelVisibility] == VisibilityClusterLocal,
		TemplateRevision:      service.Spec.Template.Metadata.Name,
		TemplateMinScale:      service.Spec.Template.Metadata.Annotations[AnnotationMinScale],
		LatestReadyRevision:   service.Status.LatestReadyRevisionName,
		LatestCreatedRevision: service.Status.LatestCreatedRevisionName,
	}, nil
}

// RevisionState is what the worker reads of a Knative Revision: whether it exists, its Ready condition ("True",
// "False", "Unknown", or "" before Knative sets it) with Knative's reason and message, and the instances it keeps running
// with no request (MinScale, empty when it names none).
type RevisionState struct {
	Exists   bool
	Ready    string
	Reason   string
	Message  string
	MinScale string
}

// Revision reads one Knative Revision; one that is not there is a RevisionState that does not exist, not an error.
func (c *Client) Revision(ctx context.Context, namespace, name string) (RevisionState, error) {
	var revision struct {
		Metadata struct {
			Annotations map[string]string `json:"annotations"`
		} `json:"metadata"`
		Status struct {
			Conditions []struct {
				Type    string `json:"type"`
				Status  string `json:"status"`
				Reason  string `json:"reason"`
				Message string `json:"message"`
			} `json:"conditions"`
		} `json:"status"`
	}
	err := c.GetJSON(ctx, knativeServing+url.PathEscape(namespace)+"/revisions/"+url.PathEscape(name), &revision)
	if IsNotFound(err) {
		return RevisionState{}, nil
	}
	if err != nil {
		return RevisionState{}, err
	}
	state := RevisionState{Exists: true, MinScale: revision.Metadata.Annotations[AnnotationMinScale]}
	for _, condition := range revision.Status.Conditions {
		if condition.Type == "Ready" {
			state.Ready, state.Reason, state.Message = condition.Status, condition.Reason, condition.Message
		}
	}
	return state, nil
}
