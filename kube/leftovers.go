package kube

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

// functionKinds are the kinds the worker makes for a function, or Knative and the CronJob controller make of those
// carrying the function's labels, in the order a removal deletes them: an owner before what it owns, a hostname's
// mapping before its claim. No pod is here, though each carries the label: the pods of a revision and of a run go with
// their owner, and the pull pods live in SystemNamespace and end at their deadline.
var functionKinds = []struct{ kind, group, plural string }{
	{"DomainMapping", "/apis/serving.knative.dev/v1beta1", "domainmappings"},
	{"ClusterDomainClaim", "/apis/networking.internal.knative.dev/v1alpha1", "clusterdomainclaims"},
	{"Service", "/apis/serving.knative.dev/v1", "services"},
	{"Revision", "/apis/serving.knative.dev/v1", "revisions"},
	{"CronJob", "/apis/batch/v1", "cronjobs"},
	{"Job", "/apis/batch/v1", "jobs"},
	{"Secret", "/api/v1", "secrets"},
}

// metadataOnly asks the API server for the metadata of a list and nothing else of its objects, so that the values of a
// Secret never leave it. No plain JSON as a second choice: a server that cannot do it answers 406.
const metadataOnly = "application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1"

// FunctionObject names one object of a function on the cluster, as it was read.
type FunctionObject struct {
	Kind       string
	Namespace  string // "" for a ClusterDomainClaim
	Name       string
	FunctionId string
	// Deleting: a delete was asked already and a finalizer or the garbage collector holds it.
	Deleting bool

	path            string
	uid             string
	resourceVersion string
}

// IsOfAHostname says whether the object is a part of a customer's own hostname.
func (o FunctionObject) IsOfAHostname() bool {
	return o.Kind == "DomainMapping" || o.Kind == "ClusterDomainClaim"
}

// FunctionObjects lists the objects of functionId, or of every function when it is "", of every kind in functionKinds:
// the metadata alone. What is in a namespace that is not a tenant's is left out, so a removal can never reach it.
func (c *Client) FunctionObjects(ctx context.Context, functionId string) ([]FunctionObject, error) {
	selector := LabelFunctionId
	if functionId != "" {
		selector += "=" + functionId
	}
	query := url.Values{"labelSelector": {selector}}.Encode()
	objects := []FunctionObject{}
	for _, kind := range functionKinds {
		path := kind.group + "/" + kind.plural
		body, err := c.sendAccepting(ctx, http.MethodGet, path+"?"+query, "", nil, metadataOnly)
		if err != nil {
			return nil, fmt.Errorf("list the functions' %s: %w", kind.plural, err)
		}
		var list struct {
			Items []struct {
				Metadata struct {
					Namespace         string            `json:"namespace"`
					Name              string            `json:"name"`
					Uid               string            `json:"uid"`
					ResourceVersion   string            `json:"resourceVersion"`
					DeletionTimestamp *string           `json:"deletionTimestamp"`
					Labels            map[string]string `json:"labels"`
				} `json:"metadata"`
			} `json:"items"`
		}
		if err := json.Unmarshal(body, &list); err != nil {
			return nil, fmt.Errorf("decode GET %s: %w", path, err)
		}
		for _, item := range list.Items {
			metadata := item.Metadata
			object := FunctionObject{
				Kind: kind.kind, Namespace: metadata.Namespace, Name: metadata.Name, FunctionId: metadata.Labels[LabelFunctionId],
				Deleting: metadata.DeletionTimestamp != nil, uid: metadata.Uid, resourceVersion: metadata.ResourceVersion,
			}
			if kind.kind == "ClusterDomainClaim" {
				object.path = path + "/" + url.PathEscape(object.Name)
			} else if isTenantNamespace(object.Namespace) {
				object.path = kind.group + "/namespaces/" + url.PathEscape(object.Namespace) + "/" + kind.plural + "/" + url.PathEscape(object.Name)
			} else {
				continue
			}
			objects = append(objects, object)
		}
	}
	return objects, nil
}

// DeleteFunctionObject deletes object, with what it owns in the background, only while it is still as it was read: a
// hostname's claim another function took since is another object of the same name. One already gone, or changed since,
// is not an error, and isAsked is false: the next read says what is left.
func (c *Client) DeleteFunctionObject(ctx context.Context, object FunctionObject) (isAsked bool, err error) {
	body, err := json.Marshal(map[string]any{
		"apiVersion": "v1", "kind": "DeleteOptions", "propagationPolicy": "Background",
		"preconditions": map[string]any{"uid": object.uid, "resourceVersion": object.resourceVersion},
	})
	if err != nil {
		return false, fmt.Errorf("encode the delete of %s: %w", object.path, err)
	}
	_, err = c.send(ctx, http.MethodDelete, object.path, "application/json", body)
	if IsNotFound(err) || isConflict(err) {
		return false, nil
	}
	return err == nil, err
}

// isTenantNamespace: a name NamespaceOf makes, "t-<32 hex>".
func isTenantNamespace(namespace string) bool {
	digits, isPrefixed := strings.CutPrefix(namespace, "t-")
	return isPrefixed && len(digits) == 32 && strings.Trim(digits, "0123456789abcdef") == ""
}
