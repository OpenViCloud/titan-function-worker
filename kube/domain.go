package kube

import (
	"context"
	"net/url"
)

// A customer's own hostname on the cluster (titan-ops features/ovc-function/design.md#function-custom-domain): a
// ClusterDomainClaim gives the name to one namespace, and a DomainMapping in that namespace routes the Host to the
// function's Knative Service. Both are named by the hostname itself.
const (
	domainClaims   = "/apis/networking.internal.knative.dev/v1alpha1/clusterdomainclaims/"
	domainMappings = "/apis/serving.knative.dev/v1beta1/namespaces/"
)

// DomainClaimPath is the API path of the claim of hostname, which is cluster-scoped.
func DomainClaimPath(hostname string) string {
	return domainClaims + url.PathEscape(hostname)
}

// DomainMappingPath is the API path of the mapping of hostname in namespace.
func DomainMappingPath(namespace, hostname string) string {
	return domainMappings + url.PathEscape(namespace) + "/domainmappings/" + url.PathEscape(hostname)
}

// DomainClaim gives hostname to namespace: Knative maps the name only in the namespace its claim names, so a mapping of
// the same name in another tenant's namespace routes nothing.
func DomainClaim(hostname, namespace, functionId string) Object {
	return Object{
		"apiVersion": "networking.internal.knative.dev/v1alpha1",
		"kind":       "ClusterDomainClaim",
		"metadata":   map[string]any{"name": hostname, "labels": domainLabels(functionId)},
		"spec":       map[string]any{"namespace": namespace},
	}
}

// DomainMapping routes the Host hostname to the function's Knative Service service in namespace.
func DomainMapping(hostname, namespace, functionId, service string) Object {
	return Object{
		"apiVersion": "serving.knative.dev/v1beta1",
		"kind":       "DomainMapping",
		"metadata":   map[string]any{"name": hostname, "namespace": namespace, "labels": domainLabels(functionId)},
		"spec": map[string]any{
			"ref": map[string]any{"name": service, "kind": "Service", "apiVersion": "serving.knative.dev/v1"},
		},
	}
}

func domainLabels(functionId string) map[string]string {
	return map[string]string{LabelFunctionId: functionId, LabelManagedBy: FieldManager}
}

// ClaimState is what the worker reads of a claim: whether it exists and the namespace it gives the name to.
type ClaimState struct {
	Exists    bool
	Namespace string
}

// ReadDomainClaim reads the claim of hostname; one that is not there is a ClaimState that does not exist, not an error.
func (c *Client) ReadDomainClaim(ctx context.Context, hostname string) (ClaimState, error) {
	var claim struct {
		Spec struct {
			Namespace string `json:"namespace"`
		} `json:"spec"`
	}
	err := c.GetJSON(ctx, DomainClaimPath(hostname), &claim)
	if IsNotFound(err) {
		return ClaimState{}, nil
	}
	if err != nil {
		return ClaimState{}, err
	}
	return ClaimState{Exists: true, Namespace: claim.Spec.Namespace}, nil
}

// MappingState is what the worker reads of a mapping: whether it exists, and its Ready condition ("True", "False",
// "Unknown", or "" before Knative sets it) with Knative's reason and message.
type MappingState struct {
	Exists  bool
	Ready   string
	Reason  string
	Message string
}

// ReadDomainMapping reads the mapping of hostname in namespace; one that is not there is a MappingState that does not
// exist, not an error.
func (c *Client) ReadDomainMapping(ctx context.Context, namespace, hostname string) (MappingState, error) {
	var mapping struct {
		Status struct {
			Conditions []struct {
				Type    string `json:"type"`
				Status  string `json:"status"`
				Reason  string `json:"reason"`
				Message string `json:"message"`
			} `json:"conditions"`
		} `json:"status"`
	}
	err := c.GetJSON(ctx, DomainMappingPath(namespace, hostname), &mapping)
	if IsNotFound(err) {
		return MappingState{}, nil
	}
	if err != nil {
		return MappingState{}, err
	}
	state := MappingState{Exists: true}
	for _, condition := range mapping.Status.Conditions {
		if condition.Type == "Ready" {
			state.Ready, state.Reason, state.Message = condition.Status, condition.Reason, condition.Message
		}
	}
	return state, nil
}
