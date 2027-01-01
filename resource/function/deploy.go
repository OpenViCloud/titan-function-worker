package function

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"time"

	"github.com/OpenViCloud/titan-function-worker/controlplane"
	"github.com/OpenViCloud/titan-function-worker/kube"
	"github.com/OpenViCloud/titan-function-worker/loop/command"
	"github.com/OpenViCloud/titan-function-worker/resource/runtime"
)

// Cluster is what a deploy, a delete, a suspension and the reconciler need of the API server: the pull of the function
// image, and the function's objects in its tenant's namespace.
type Cluster interface {
	runtime.PullCluster
	ApplyAs(ctx context.Context, object kube.Object, manager string) error
	KnativeService(ctx context.Context, namespace, name string) (kube.ServiceState, error)
	CronJob(ctx context.Context, namespace, function string) (kube.CronJobState, error)
	Revision(ctx context.Context, namespace, name string) (kube.RevisionState, error)
	Delete(ctx context.Context, path string) error
	Leftovers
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
	// CronTimeoutSeconds: absent from a control plane that sends none, which is zero, the version's TimeoutSeconds
	// (titan-ops architecture/provider-and-worker.md#contract-changes).
	CronTimeoutSeconds int `json:"cronTimeoutSeconds"`
	// MinInstances: absent from a control plane that sends none, which is zero (titan-ops
	// architecture/provider-and-worker.md#contract-changes).
	MinInstances int `json:"minInstances"`
	MaxInstances int `json:"maxInstances"`
	Concurrency  int `json:"concurrency"`
	TenantQuota  struct {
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
	// The version's configuration; absent from a payload of a control plane that sends none: no variable, no secret,
	// no schedule (titan-ops architecture/provider-and-worker.md#contract-changes).
	Env      map[string]string `json:"env"`
	Secrets  []secretRef       `json:"secrets"`
	Schedule string            `json:"schedule"`
	// The URL's key, absent for a function that never had one: a new generation is a new revision of the version, and
	// the hash is empty when the key was removed (titan-ops features/ovc-function/design.md#function-url).
	Key *keyRef `json:"key"`
}

// keyRef carries the SHA-256 of the URL's key, never the key.
type keyRef struct {
	Generation int    `json:"generation"`
	Sha256     string `json:"sha256"`
}

// secretRef names the variable a secret's version goes into; the payload never carries the value
// (titan-ops features/ovc-function/design.md#function-secrets).
type secretRef struct {
	EnvName  string `json:"envName"`
	SecretId string `json:"secretId"`
	Version  int    `json:"version"`
}

// secretValues is the body of GET /internal/functions/{functionId}/versions/{versionId}/secret-values: each secret's
// value under its variable's name.
type secretValues struct {
	Values map[string]string `json:"values"`
}

// missingValueError: the control plane's answer has no value for a variable the version points at. Another lease reads
// the same answer, so it is permanent; it names the variable, never a value.
type missingValueError struct{ envName string }

func (e missingValueError) Error() string {
	return fmt.Sprintf("the control plane's secret values have none for %s", e.envName)
}
func (e missingValueError) Permanent() bool { return true }

// deployPlan is everything a deploy writes, made from the payload before it touches the cluster.
type deployPlan struct {
	payload   deployPayload
	namespace string
	function  string // the Knative Service, "fn<26>"
	revision  string // the version's revision, "fn<26>-<26>", "-k<generation>" after a key
	tenant    []kube.Object
	version   kube.FunctionVersion
	service   kube.Object
	cron      kube.Object // template 3, when the version has a schedule
}

// Deploy makes a version the one the function's Knative Service serves: the tenant's namespace, the function image on
// every Ready node, the version's Secret with its environment, secret values and key hash, then template 2 unless the Service's
// template already names the version's revision; once its revision is Ready and the Service's latest ready revision,
// the version's CronJob (template 3) when it has a schedule, or no CronJob when it has none, then Done. A CronJob it
// applies for a Service that is cluster-local (a suspended tenant's) is suspended as well, and so is the new
// revision's min-scale when the version keeps instances running. Deploying an older version
// serves that version again, under the function's current key generation
// (titan-ops features/ovc-function/design.md#function-lifecycle).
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
	for _, ref := range payload.Secrets {
		if ref.EnvName == "" || ref.SecretId == "" || ref.Version <= 0 {
			return plan, badCommand(errors.New("function.deploy with a secret without its variable, secret id or version"))
		}
		if _, inBoth := payload.Env[ref.EnvName]; inBoth {
			return plan, badCommand(fmt.Errorf("function.deploy sets %s both as a variable and as a secret", ref.EnvName))
		}
	}
	version := kube.FunctionVersion{
		TenantId: payload.TenantId, FunctionId: payload.FunctionId, VersionId: payload.VersionId,
		Image: payload.Image, Handler: payload.Handler, MemoryMiB: payload.MemoryMiB, Cpu: payload.Cpu,
		TimeoutSeconds: payload.TimeoutSeconds, CronTimeoutSeconds: payload.CronTimeoutSeconds, MinInstances: payload.MinInstances, MaxInstances: payload.MaxInstances,
		Concurrency: payload.Concurrency,
		Schedule:    payload.Schedule,
	}
	if payload.Key != nil {
		version.KeyGeneration, version.KeySha256 = payload.Key.Generation, payload.Key.Sha256
	}
	plan.version = version
	var err error
	if plan.namespace, err = kube.NamespaceOf(payload.TenantId); err != nil {
		return plan, badCommand(err)
	}
	if plan.function, err = kube.FunctionName(payload.FunctionId); err != nil {
		return plan, badCommand(err)
	}
	if plan.revision, err = kube.RevisionName(payload.FunctionId, payload.VersionId, version.KeyGeneration); err != nil {
		return plan, badCommand(err)
	}
	plan.tenant, err = kube.TenantNamespace(payload.TenantId,
		kube.TenantQuota{MemoryMiB: quota.MemoryMiB, Pods: quota.Pods, Services: quota.Services, CronJobs: quota.CronJobs},
		kube.ContainerLimits{DefaultMemoryMiB: limits.DefaultMemoryMiB, MaxMemoryMiB: limits.MaxMemoryMiB, DefaultCpu: limits.DefaultCpu, MaxCpu: limits.MaxCpu},
		d.network)
	if err != nil {
		return plan, badCommand(err)
	}
	if plan.service, err = kube.HttpService(version); err != nil {
		return plan, badCommand(err)
	}
	if payload.Schedule != "" {
		if plan.cron, err = kube.CronJob(version); err != nil {
			return plan, badCommand(err)
		}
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
	values, err := d.values(ctx, plan.payload)
	if err != nil {
		return err
	}
	secret, err := kube.VersionSecret(plan.version, values)
	if err != nil {
		return badCommand(err)
	}
	if err := d.cluster.Apply(ctx, secret); err != nil {
		return fmt.Errorf("apply the version's Secret: %w", withoutAnswer(err))
	}
	current, err := d.cluster.KnativeService(ctx, plan.namespace, plan.function)
	if err != nil {
		return fmt.Errorf("read the function's Knative Service: %w", err)
	}
	// A revision (a version at one key generation) is immutable, so a Service whose template already names it asks for
	// nothing this apply would change, for the same templates: Knative's webhook refuses that template applied again, since it differs from the
	// one Knative defaulted.
	if !current.Exists || current.TemplateRevision != plan.revision {
		if err := d.cluster.Apply(ctx, plan.service); err != nil {
			return fmt.Errorf("apply the function's Knative Service: %w", err)
		}
	}
	logger.Info("waiting for the revision", "revision", plan.revision)
	service, err := d.waitReady(ctx, plan)
	if err != nil {
		return err
	}
	// A suspended tenant's Service keeps its visibility through the apply, but a revision made with a min starts
	// its instances: take them off again, as the suspension did for the revision before it. The template keeps the
	// real min, which the resume reads.
	if service.ClusterLocal && plan.payload.MinInstances > 0 {
		if err := d.cluster.ApplyAs(ctx, kube.RevisionSuspension(plan.namespace, plan.revision, true, ""), kube.FieldManagerSuspension); err != nil {
			return fmt.Errorf("scale the new revision to zero for the suspended tenant: %w", err)
		}
	}
	// After the revision is Ready: a deploy that fails leaves the schedule of the version before it.
	if plan.cron != nil {
		if err := d.cluster.Apply(ctx, plan.cron); err != nil {
			return fmt.Errorf("apply the function's CronJob: %w", err)
		}
		// A suspended tenant's Service keeps its visibility through the apply; a CronJob this apply made has no
		// suspend yet.
		if service.ClusterLocal {
			if err := d.cluster.ApplyAs(ctx, kube.CronJobSuspension(plan.namespace, plan.function, true), kube.FieldManagerSuspension); err != nil {
				return fmt.Errorf("suspend the function's CronJob: %w", err)
			}
		}
	} else if err := d.cluster.Delete(ctx, cronJobDeletePath(plan.namespace, plan.function)); err != nil {
		return fmt.Errorf("delete the function's CronJob: %w", err)
	}
	return endRequest(ctx, d.cp, plan.payload.FunctionId, plan.payload.RequestId, done(plan.function))
}

// values is the version's Secret data: its environment, and each secret's value as the control plane decrypts it for
// this version. A version without secrets asks for none.
func (d *Deploy) values(ctx context.Context, payload deployPayload) (map[string]string, error) {
	values := map[string]string{}
	for name, value := range payload.Env {
		values[name] = value
	}
	if len(payload.Secrets) == 0 {
		return values, nil
	}
	var answer secretValues
	path := functionPath(payload.FunctionId) + "/versions/" + url.PathEscape(payload.VersionId) + "/secret-values"
	if err := d.cp.GetJSON(ctx, path, &answer); err != nil {
		return nil, fmt.Errorf("read the version's secret values: %w", err)
	}
	for _, ref := range payload.Secrets {
		value, has := answer.Values[ref.EnvName]
		if !has {
			return nil, missingValueError{envName: ref.EnvName}
		}
		values[ref.EnvName] = value
	}
	return values, nil
}

// withoutAnswer keeps an API server refusal's status, which decides retry and the give-up's reason, and drops its body:
// the answer to a Secret can quote the object, values and all.
func withoutAnswer(err error) error {
	var refused *kube.HTTPError
	if !errors.As(err, &refused) {
		return err
	}
	return &kube.HTTPError{Method: refused.Method, Path: refused.Path, StatusCode: refused.StatusCode, Body: "(answer not kept: it may quote the Secret)"}
}

// cronJobDeletePath deletes a function's CronJob with its Jobs and their pods, in the background: the policy is stated
// rather than left to the API server's default.
func cronJobDeletePath(namespace, function string) string {
	return kube.CronJobPath(namespace, function) + "?propagationPolicy=Background"
}

// waitReady waits for the version's revision to be Ready and the Service's latest ready revision: until then the
// Service still serves the version before it. It returns the Service as last read.
func (d *Deploy) waitReady(ctx context.Context, plan deployPlan) (kube.ServiceState, error) {
	for {
		revision, err := d.cluster.Revision(ctx, plan.namespace, plan.revision)
		if err != nil {
			return kube.ServiceState{}, fmt.Errorf("read the revision %s: %w", plan.revision, err)
		}
		switch revision.Ready {
		case "False":
			return kube.ServiceState{}, notReadyError{revision: plan.revision, reason: revision.Reason, message: revision.Message}
		case "True":
			service, err := d.cluster.KnativeService(ctx, plan.namespace, plan.function)
			if err != nil {
				return kube.ServiceState{}, fmt.Errorf("read the Knative Service %s: %w", plan.function, err)
			}
			if service.LatestReadyRevision == plan.revision {
				return service, nil
			}
		}
		select {
		case <-ctx.Done():
			return kube.ServiceState{}, fmt.Errorf("revision %s not ready yet: %w", plan.revision, ctx.Err())
		case <-time.After(d.pollEvery):
		}
	}
}

// GiveUp ends the request Failed with the reason of its cause; a command without a function or request id reports
// nothing. The revision, if Knative made one, stays: the Service keeps serving its latest ready revision. The report names
// the Service whether it is there or not: a run may have stopped after the version's Secret or after the Service, and the
// control plane sends a delete, or a suspension, only for a function it has a name of. A command for another cluster names
// none: this worker put nothing there.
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
	end := failed(reasonOf(cause, reasonNotDeployed), cause)
	if leased.ClusterId == d.clusterId {
		if name, err := kube.FunctionName(payload.FunctionId); err == nil {
			end.ExternalId = name
		}
	}
	return endRequest(ctx, d.cp, payload.FunctionId, payload.RequestId, end)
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
