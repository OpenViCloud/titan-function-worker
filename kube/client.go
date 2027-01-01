// Package kube is the worker's port to the API server of the function cluster it runs in, and the names and manifests
// Titan puts on that cluster (titan-ops features/ovc-function/design.md#k8s-templates).
package kube

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// FieldManager owns every field the worker applies but what a suspension sets (FieldManagerSuspension): a second apply of
// the same object by the worker is no change.
const FieldManager = "titan-function-worker"

const (
	serviceAccountDir = "/var/run/secrets/kubernetes.io/serviceaccount"
	maxErrorBody      = 4096
)

// Object is one Kubernetes object as JSON: apiVersion, kind, metadata, and the rest.
type Object = map[string]any

// Client calls one API server with a bearer token.
type Client struct {
	baseUrl string
	http    *http.Client
	token   func() (string, error)
}

// New: a client of baseUrl; token is read on every request, so a rotated token is picked up.
func New(baseUrl string, httpClient *http.Client, token func() (string, error)) *Client {
	return &Client{baseUrl: strings.TrimRight(baseUrl, "/"), http: httpClient, token: token}
}

// InCluster: a client of the API server of the pod's own cluster, through its ServiceAccount
// (KUBERNETES_SERVICE_HOST, the mounted token and CA).
func InCluster() (*Client, error) {
	host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return nil, errors.New("KUBERNETES_SERVICE_HOST and KUBERNETES_SERVICE_PORT are not set: the worker runs in the function cluster")
	}
	ca, err := os.ReadFile(serviceAccountDir + "/ca.crt")
	if err != nil {
		return nil, fmt.Errorf("read the cluster CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, errors.New("the cluster CA holds no certificate")
	}
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}}
	token := func() (string, error) {
		raw, err := os.ReadFile(serviceAccountDir + "/token")
		if err != nil {
			return "", fmt.Errorf("read the ServiceAccount token: %w", err)
		}
		return strings.TrimSpace(string(raw)), nil
	}
	return New("https://"+net.JoinHostPort(host, port), &http.Client{Transport: transport, Timeout: 30 * time.Second}, token), nil
}

// HTTPError is an answer of the API server outside 2xx. The body is cut at 4 KiB.
type HTTPError struct {
	Method     string
	Path       string
	StatusCode int
	Body       string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("%s %s: HTTP %d: %s", e.Method, e.Path, e.StatusCode, e.Body)
}

// Permanent: a 4xx is the request's own fault and a repeat gets the same answer, except a conflict (409) and too many
// requests (429); a 5xx may pass next time.
func (e *HTTPError) Permanent() bool {
	return e.StatusCode >= 400 && e.StatusCode < 500 && e.StatusCode != http.StatusConflict && e.StatusCode != http.StatusTooManyRequests
}

// IsNotFound says whether err is the API server's 404.
func IsNotFound(err error) bool {
	var httpErr *HTTPError
	return errors.As(err, &httpErr) && httpErr.StatusCode == http.StatusNotFound
}

// isConflict says whether err is the API server's 409: the object is not as the request says it read it.
func isConflict(err error) bool {
	var httpErr *HTTPError
	return errors.As(err, &httpErr) && httpErr.StatusCode == http.StatusConflict
}

// Apply writes object by server-side apply: it is created when missing, and the fields the worker owns are set to what
// object says. A repeat of the same object changes nothing.
func (c *Client) Apply(ctx context.Context, object Object) error {
	return c.ApplyAs(ctx, object, FieldManager)
}

// ApplyAs is Apply under another field manager, which owns only what object holds: what the worker applies as
// FieldManager stays.
func (c *Client) ApplyAs(ctx context.Context, object Object, manager string) error {
	path, err := PathOf(object)
	if err != nil {
		return err
	}
	body, err := json.Marshal(object)
	if err != nil {
		return fmt.Errorf("encode %s: %w", path, err)
	}
	query := url.Values{"fieldManager": {manager}, "force": {"true"}}
	_, err = c.send(ctx, http.MethodPatch, path+"?"+query.Encode(), "application/apply-patch+yaml", body)
	return err
}

// Delete deletes the object at path; one already gone is not an error.
func (c *Client) Delete(ctx context.Context, path string) error {
	_, err := c.send(ctx, http.MethodDelete, path, "", nil)
	if IsNotFound(err) {
		return nil
	}
	return err
}

// DeletePods deletes every pod of namespace whose labels match labelSelector; none matching is not an error.
func (c *Client) DeletePods(ctx context.Context, namespace, labelSelector string) error {
	path := "/api/v1/namespaces/" + url.PathEscape(namespace) + "/pods?" + url.Values{"labelSelector": {labelSelector}}.Encode()
	_, err := c.send(ctx, http.MethodDelete, path, "", nil)
	return err
}

// PodState is what the worker reads of one pod: whether it exists, its phase, and the imageID the kubelet set on its
// container once the image was pulled ("" before). Images of one image id share it, so its digest can be another than
// the one pulled (titan-ops features/ovc-function/design.md#runtimes).
type PodState struct {
	Exists  bool
	Phase   string
	ImageID string
}

// ImagePulled says whether the pod's image was pulled.
func (s PodState) ImagePulled() bool {
	return s.ImageID != ""
}

// Pod reads one pod; a pod that is not there is a PodState that does not exist, not an error.
func (c *Client) Pod(ctx context.Context, namespace, name string) (PodState, error) {
	var pod struct {
		Status struct {
			Phase             string `json:"phase"`
			ContainerStatuses []struct {
				ImageID string `json:"imageID"`
			} `json:"containerStatuses"`
		} `json:"status"`
	}
	err := c.GetJSON(ctx, "/api/v1/namespaces/"+url.PathEscape(namespace)+"/pods/"+url.PathEscape(name), &pod)
	if IsNotFound(err) {
		return PodState{}, nil
	}
	if err != nil {
		return PodState{}, err
	}
	state := PodState{Exists: true, Phase: pod.Status.Phase}
	for _, container := range pod.Status.ContainerStatuses {
		if container.ImageID != "" {
			state.ImageID = container.ImageID
		}
	}
	return state, nil
}

// GetJSON reads path into target.
func (c *Client) GetJSON(ctx context.Context, path string, target any) error {
	body, err := c.send(ctx, http.MethodGet, path, "", nil)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(body, target); err != nil {
		return fmt.Errorf("decode GET %s: %w", path, err)
	}
	return nil
}

func (c *Client) send(ctx context.Context, method, path, contentType string, body []byte) ([]byte, error) {
	return c.sendAccepting(ctx, method, path, contentType, body, "application/json")
}

func (c *Client) sendAccepting(ctx context.Context, method, path, contentType string, body []byte, accept string) ([]byte, error) {
	token, err := c.token()
	if err != nil {
		return nil, err
	}
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	request, err := http.NewRequestWithContext(ctx, method, c.baseUrl+path, reader)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Accept", accept)
	if contentType != "" {
		request.Header.Set("Content-Type", contentType)
	}
	response, err := c.http.Do(request)
	if err != nil {
		return nil, fmt.Errorf("%s %s: %w", method, strings.SplitN(path, "?", 2)[0], err)
	}
	defer response.Body.Close()
	answer, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, fmt.Errorf("read %s %s: %w", method, path, err)
	}
	if response.StatusCode < 200 || response.StatusCode > 299 {
		if len(answer) > maxErrorBody {
			answer = answer[:maxErrorBody]
		}
		return nil, &HTTPError{Method: method, Path: strings.SplitN(path, "?", 2)[0], StatusCode: response.StatusCode, Body: string(answer)}
	}
	return answer, nil
}

// resourceOf: the API path segment and the plural of each kind the worker writes.
var resourceOf = map[string]struct {
	group      string
	plural     string
	namespaced bool
}{
	"v1/Namespace":                              {"/api/v1", "namespaces", false},
	"v1/ServiceAccount":                         {"/api/v1", "serviceaccounts", true},
	"v1/ResourceQuota":                          {"/api/v1", "resourcequotas", true},
	"v1/LimitRange":                             {"/api/v1", "limitranges", true},
	"v1/Pod":                                    {"/api/v1", "pods", true},
	"v1/Secret":                                 {"/api/v1", "secrets", true},
	"networking.k8s.io/v1/NetworkPolicy":        {"/apis/networking.k8s.io/v1", "networkpolicies", true},
	"batch/v1/CronJob":                          {"/apis/batch/v1", "cronjobs", true},
	"serving.knative.dev/v1/Service":            {"/apis/serving.knative.dev/v1", "services", true},
	"serving.knative.dev/v1/Revision":           {"/apis/serving.knative.dev/v1", "revisions", true},
	"serving.knative.dev/v1beta1/DomainMapping": {"/apis/serving.knative.dev/v1beta1", "domainmappings", true},
	"networking.internal.knative.dev/v1alpha1/ClusterDomainClaim": {"/apis/networking.internal.knative.dev/v1alpha1", "clusterdomainclaims", false},
}

// PathOf is the API path of object, from its apiVersion, kind, namespace and name.
func PathOf(object Object) (string, error) {
	apiVersion, _ := object["apiVersion"].(string)
	kind, _ := object["kind"].(string)
	metadata, _ := object["metadata"].(map[string]any)
	name, _ := metadata["name"].(string)
	namespace, _ := metadata["namespace"].(string)
	resource, known := resourceOf[apiVersion+"/"+kind]
	if !known {
		return "", fmt.Errorf("the worker does not write %s %s", apiVersion, kind)
	}
	if name == "" {
		return "", fmt.Errorf("%s %s without a name", apiVersion, kind)
	}
	if !resource.namespaced {
		return resource.group + "/" + resource.plural + "/" + url.PathEscape(name), nil
	}
	if namespace == "" {
		return "", fmt.Errorf("%s %s %q without a namespace", apiVersion, kind, name)
	}
	return resource.group + "/namespaces/" + url.PathEscape(namespace) + "/" + resource.plural + "/" + url.PathEscape(name), nil
}
