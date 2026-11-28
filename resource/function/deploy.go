package function

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/OpenViCloud/titan-function-worker/controlplane"
	"github.com/OpenViCloud/titan-function-worker/kube"
	"github.com/OpenViCloud/titan-function-worker/loop/command"
	"github.com/OpenViCloud/titan-function-worker/resource/runtime"
)

// Cluster is what a deploy, a delete and the reconciler need of the API server: the pull of the function image, and
// the function's objects in its tenant's namespace.
type Cluster interface {
	runtime.PullCluster
	KnativeService(ctx context.Context, namespace, name string) (kube.ServiceState, error)
	Revision(ctx context.Context, namespace, name string) (kube.RevisionState, error)
	Delete(ctx context.Context, path string) error
	DeleteSecrets(ctx context.Context, namespace, labelSelector string) error
}

// badCommandError: a command this worker cannot run as written, whatever the cluster does.
type badCommandError struct{ err error }

func (e badCommandError) Error() string   { return e.err.Error() }
func (e badCommandError) Unwrap() error   { return e.err }
func (e badCommandError) Permanent() bool { return true }

func badCommand(err error) error { return badCommandError{err: err} }

// notReadyError: Knative set the revision's Ready to False. Another lease would apply the same template and meet the
// same revision, so it is permanent; Knative's reason and message are the detail the customer reads.
type notReadyError struct {
	revision, reason, message string
}

func (e notReadyError) Error() string {
	return fmt.Sprintf("revision %s is not ready: %s: %s", e.revision, e.reason, e.message)
}
func (e notReadyError) Permanent() bool { return true }

// deployPayload mirrors the control plane's function.deploy payload.
type deployPayload struct {
	FunctionId     string `json:"functionId"`
	RequestId      string `json:"requestId"`
	TenantId       string `json:"tenantId"`
	VersionId      string `json:"versionId"`
	Image          string `json:"image"`
	Handler        string `json:"handler"`
	MemoryMiB      int    `json:"memoryMiB"`
	Cpu            string `json:"cpu"`
	TimeoutSeconds int    `json:"timeoutSeconds"`
	MaxInstances   int    `json:"maxInstances"`
	Concurrency    int    `json:"concurrency"`
	TenantQuota    struct {
		MemoryMiB int `json:"memoryMiB"`
		Pods      int `json:"pods"`
		Services  int `json:"services"`
		CronJobs  int `json:"cronJobs"`
	} `json:"tenantQuota"`
	ContainerLimits struct {
		DefaultMemoryMiB int    `json:"defaultMemoryMiB"`
		MaxMemoryMiB     int    `json:"maxMemoryMiB"`
		DefaultCpu       string `json:"defaultCpu"`
		MaxCpu           string `json:"maxCpu"`
	} `json:"containerLimits"`
}

// deployPlan is everything a deploy writes, made from the payload before it touches the cluster.
type deployPlan struct {
	payload   deployPayload
	namespace string
	function  string // the Knative Service, "fn<26>"
	revision  string // the version's revision, "fn<26>-<26>"
	tenant    []kube.Object
	secret    kube.Object
	service   kube.Object
}

// Deploy makes a version the one the function's Knative Service serves: the tenant's namespace, the function image on
// every Ready node, the version's Secret, then template 2, and Done once its revision is Ready and the Service's
// latest ready revision. Deploying an older version applies that version's template again: Knative goes back to its
// revision (titan-ops features/ovc-function/design.md#function-lifecycle).
type Deploy struct {
	cp        *controlplane.Client
	cluster   Cluster
	clusterId string
	network   kube.ClusterNetwork
	pollEvery time.Duration
}

func NewDeploy(cp *controlplane.Client, cluster Cluster, clusterId string, network kube.ClusterNetwork, pollEvery time.Duration) *Deploy {
	return &Deploy{cp: cp, cluster: cluster, clusterId: clusterId, network: network, pollEvery: pollEvery}
}

func (d *Deploy) plan(leased command.Leased) (deployPlan, error) {
	plan := deployPlan{}
	payload := &plan.payload
	if err := command.DecodePayload(leased, payload); err != nil {
		return plan, badCommand(err)
	}
	if payload.FunctionId == "" || payload.RequestId == "" || payload.TenantId == "" || payload.VersionId == "" {
		return plan, badCommand(errors.New("function.deploy without a function, request, tenant or version id"))
	}
	if !kube.IsPinned(payload.Image) {
		return plan, badCommand(fmt.Errorf("function image %q is not pinned by digest alone", payload.Image))
	}
	// The worker runs in one function cluster and reaches no other: a command for another cluster is not its to run.
	if leased.ClusterId != d.clusterId {
		return plan, badCommand(fmt.Errorf("a command for cluster %q; this worker runs in cluster %q", leased.ClusterId, d.clusterId))
	}
	quota, limits := payload.TenantQuota, payload.ContainerLimits
	if payload.MemoryMiB <= 0 || payload.Cpu == "" || payload.TimeoutSeconds <= 0 || payload.MaxInstances <= 0 || payload.Concurrency <= 0 ||
		quota.MemoryMiB <= 0 || quota.Pods <= 0 || quota.Services <= 0 || quota.CronJobs <= 0 ||
		limits.DefaultMemoryMiB <= 0 || limits.MaxMemoryMiB <= 0 || limits.DefaultCpu == "" || limits.MaxCpu == "" {
		return plan, badCommand(errors.New("function.deploy without its memory, CPU, timeout, instances, concurrency, tenant quota or container limits"))
	}
	version := kube.FunctionVersion{
		TenantId: payload.TenantId, FunctionId: payload.FunctionId, VersionId: payload.VersionId,
		Image: payload.Image, Handler: payload.Handler, MemoryMiB: payload.MemoryMiB, Cpu: payload.Cpu,
		TimeoutSeconds: payload.TimeoutSeconds, MaxInstances: payload.MaxInstances, Concurrency: payload.Concurrency,
	}
	var err error
	if plan.namespace, err = kube.NamespaceOf(payload.TenantId); err != nil {
		return plan, badCommand(err)
	}
	if plan.function, err = kube.FunctionName(payload.FunctionId); err != nil {
		return plan, badCommand(err)
	}
	if plan.revision, err = kube.RevisionName(payload.FunctionId, payload.VersionId); err != nil {
		return plan, badCommand(err)
	}
	plan.tenant, err = kube.TenantNamespace(payload.TenantId,
		kube.TenantQuota{MemoryMiB: quota.MemoryMiB, Pods: quota.Pods, Services: quota.Services, CronJobs: quota.CronJobs},
		kube.ContainerLimits{DefaultMemoryMiB: limits.DefaultMemoryMiB, MaxMemoryMiB: limits.MaxMemoryMiB, DefaultCpu: limits.DefaultCpu, MaxCpu: limits.MaxCpu},
		d.network)
	if err != nil {
		return plan, badCommand(err)
	}
	if plan.secret, err = kube.VersionSecret(version); err != nil {
		return plan, badCommand(err)
	}
	if plan.service, err = kube.HttpService(version); err != nil {
		return plan, badCommand(err)
	}
	return plan, nil
}

// versionPull is the pull of one attempt of a deploy. Its pods run PullOnlyCommand: the function image holds the
// customer's code, which never runs in the system namespace.
func versionPull(payload deployPayload, attempt int) kube.Pull {
	return kube.Pull{
		Owner:   map[string]string{kube.LabelFunctionId: payload.FunctionId, kube.LabelVersionId: payload.VersionId},
		NameId:  payload.VersionId,
		Image:   payload.Image,
		Attempt: fmt.Sprintf("%s-%d", payload.RequestId, attempt),
		Command: []string{kube.PullOnlyCommand},
	}
}

func (d *Deploy) Run(ctx context.Context, leased command.Leased, logger *slog.Logger) error {
	plan, err := d.plan(leased)
	if err != nil {
		return err
	}
	for _, object := range plan.tenant {
		if err := d.cluster.Apply(ctx, object); err != nil {
			return fmt.Errorf("apply the tenant's namespace: %w", err)
		}
	}
	// Every node has the image before the revision exists, so its first cold start does not wait on the registry
	// (titan-ops features/ovc-function/design.md#code-delivery).
	if err := runtime.PullOntoEveryNode(ctx, d.cluster, versionPull(plan.payload, leased.Attempt), d.pollEvery, logger); err != nil {
		return err
	}
	if err := d.cluster.Apply(ctx, plan.secret); err != nil {
		return fmt.Errorf("apply the version's Secret: %w", err)
	}
	if err := d.cluster.Apply(ctx, plan.service); err != nil {
		return fmt.Errorf("apply the function's Knative Service: %w", err)
	}
	logger.Info("waiting for the revision", "revision", plan.revision)
	if err := d.waitReady(ctx, plan); err != nil {
		return err
	}
	return endRequest(ctx, d.cp, plan.payload.FunctionId, plan.payload.RequestId, done(plan.function))
}

// waitReady waits for the version's revision to be Ready and the Service's latest ready revision: until then the
// Service still serves the version before it.
func (d *Deploy) waitReady(ctx context.Context, plan deployPlan) error {
	for {
		revision, err := d.cluster.Revision(ctx, plan.namespace, plan.revision)
		if err != nil {
			return fmt.Errorf("read the revision %s: %w", plan.revision, err)
		}
		switch revision.Ready {
		case "False":
			return notReadyError{revision: plan.revision, reason: revision.Reason, message: revision.Message}
		case "True":
			service, err := d.cluster.KnativeService(ctx, plan.namespace, plan.function)
			if err != nil {
				return fmt.Errorf("read the Knative Service %s: %w", plan.function, err)
			}
			if service.LatestReadyRevision == plan.revision {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("revision %s not ready yet: %w", plan.revision, ctx.Err())
		case <-time.After(d.pollEvery):
		}
	}
}

// GiveUp ends the request Failed with the reason of its cause; a command without a function or request id reports
// nothing. The revision, if Knative made one, stays: the Service keeps serving its latest ready revision.
func (d *Deploy) GiveUp(ctx context.Context, leased command.Leased, cause error, logger *slog.Logger) error {
	var payload deployPayload
	if err := command.DecodePayload(leased, &payload); err != nil || payload.FunctionId == "" || payload.RequestId == "" {
		return nil
	}
	if leased.ClusterId == d.clusterId && payload.VersionId != "" {
		if err := d.cluster.DeletePods(ctx, kube.SystemNamespace, versionPull(payload, leased.Attempt).Selector()); err != nil {
			logger.Warn("deleting the pull pods failed; they end at their deadline", "error", err)
		}
	}
	return endRequest(ctx, d.cp, payload.FunctionId, payload.RequestId, failed(reasonOf(cause, reasonNotDeployed), cause))
}

// reasonOf is the fixed reason of cause, or otherwise when no named cause is in its chain.
func reasonOf(cause error, otherwise string) string {
	var bad badCommandError
	var notReady notReadyError
	var refused *kube.HTTPError
	switch {
	case errors.As(cause, &bad):
		return reasonBadCommand
	case errors.As(cause, &notReady):
		return reasonNotReady
	case errors.As(cause, &refused) && refused.Permanent():
		return reasonRefused
	}
	return otherwise
}
