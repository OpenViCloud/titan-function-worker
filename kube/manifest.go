package kube

import (
	"errors"
	"fmt"
	"hash/fnv"
	"net/netip"
	"net/url"
	"sort"
	"strconv"
	"strings"
)

// The three templates of titan-ops features/ovc-function/design.md#k8s-templates, a version's Secret, and the pod that
// pulls an image onto one node (titan-ops features/ovc-function/design.md#runtimes). The customer sends no YAML: every
// object on the cluster comes from here.

// RuntimeClass every customer pod and every pull pod runs in: a Firecracker microVM through Kata Containers, whose
// snapshotter puts an image's layers on devmapper (an image pulled for a runc pod lands on overlayfs instead).
const RuntimeClass = "kata-fc"

const userId = 1000

// TenantQuota is the ResourceQuota of a tenant's namespace, from the tenant's quota in Titan.
type TenantQuota struct {
	MemoryMiB int
	Pods      int
	Services  int
	CronJobs  int
}

// ContainerLimits is the LimitRange of a tenant's namespace: the default and the ceiling of each container.
type ContainerLimits struct {
	DefaultMemoryMiB int
	MaxMemoryMiB     int
	DefaultCpu       string
	MaxCpu           string
}

// ClusterNetwork names the ranges a tenant's pod may not reach: the pods, the services and the machines of the cluster.
// 169.254.0.0/16 (link-local, the metadata address) is always left out.
type ClusterNetwork struct {
	PodCidrs     []string
	ServiceCidrs []string
	NodeCidrs    []string
}

// TenantNamespace is template 1: the namespace of a tenant and what isolates it, made when the tenant's first function
// reaches the cluster.
func TenantNamespace(tenantId string, quota TenantQuota, limits ContainerLimits, network ClusterNetwork) ([]Object, error) {
	namespace, err := NamespaceOf(tenantId)
	if err != nil {
		return nil, err
	}
	egress, err := egressRules(network)
	if err != nil {
		return nil, err
	}
	labels := map[string]any{LabelTenantId: tenantId, LabelManagedBy: FieldManager}
	meta := func(name string) map[string]any {
		return map[string]any{"name": name, "namespace": namespace, "labels": labels}
	}
	return []Object{
		{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": namespace, "labels": labels}},
		{
			"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy", "metadata": meta("tenant-ingress"),
			"spec": map[string]any{
				"podSelector": map[string]any{},
				"policyTypes": []any{"Ingress"},
				"ingress": []any{map[string]any{"from": []any{
					map[string]any{"podSelector": map[string]any{}},
					namespaceNamed("knative-serving"),
					namespaceNamed("kourier-system"),
				}}},
			},
		},
		{
			"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy", "metadata": meta("tenant-egress"),
			"spec": map[string]any{"podSelector": map[string]any{}, "policyTypes": []any{"Egress"}, "egress": egress},
		},
		{
			"apiVersion": "v1", "kind": "ResourceQuota", "metadata": meta("tenant-quota"),
			"spec": map[string]any{"hard": map[string]any{
				"limits.memory":                      mebibytes(quota.MemoryMiB),
				"pods":                               strconv.Itoa(quota.Pods),
				"count/services.serving.knative.dev": strconv.Itoa(quota.Services),
				"count/cronjobs.batch":               strconv.Itoa(quota.CronJobs),
			}},
		},
		{
			"apiVersion": "v1", "kind": "LimitRange", "metadata": meta("tenant-limits"),
			"spec": map[string]any{"limits": []any{map[string]any{
				"type":           "Container",
				"default":        map[string]any{"memory": mebibytes(limits.DefaultMemoryMiB), "cpu": limits.DefaultCpu},
				"defaultRequest": map[string]any{"memory": mebibytes(limits.DefaultMemoryMiB), "cpu": limits.DefaultCpu},
				"max":            map[string]any{"memory": mebibytes(limits.MaxMemoryMiB), "cpu": limits.MaxCpu},
			}}},
		},
		{
			"apiVersion": "v1", "kind": "ServiceAccount", "metadata": meta("default"),
			"automountServiceAccountToken": false,
		},
	}, nil
}

func namespaceNamed(name string) map[string]any {
	return map[string]any{"namespaceSelector": map[string]any{"matchLabels": map[string]any{"kubernetes.io/metadata.name": name}}}
}

// egressRules: DNS to kube-dns, and every address of each family but the cluster's own ranges and link-local.
func egressRules(network ClusterNetwork) ([]any, error) {
	excluded := map[bool][]string{false: {"169.254.0.0/16"}, true: {"fe80::/10"}}
	for _, cidr := range append(append(append([]string{}, network.PodCidrs...), network.ServiceCidrs...), network.NodeCidrs...) {
		prefix, err := netip.ParsePrefix(cidr)
		if err != nil {
			return nil, fmt.Errorf("cluster range %q: %w", cidr, err)
		}
		excluded[prefix.Addr().Is6()] = append(excluded[prefix.Addr().Is6()], prefix.Masked().String())
	}
	// Each family the pods have needs its service and node ranges, or the nodes' addresses of that family stay open
	// (the API server and the kubelet listen on every interface). A family the pods do not have gets no rule.
	families := map[bool]bool{}
	for _, cidr := range network.PodCidrs {
		families[netip.MustParsePrefix(cidr).Addr().Is6()] = true
	}
	if len(families) == 0 {
		return nil, errors.New("the cluster's pod ranges are needed to keep a tenant's pod off the cluster")
	}
	for is6 := range families {
		if !hasFamily(network.ServiceCidrs, is6) || !hasFamily(network.NodeCidrs, is6) {
			return nil, fmt.Errorf("the pods have %s addresses but the cluster's %s service or node range is missing", family(is6), family(is6))
		}
	}
	toAddresses := func(all string, except []string) map[string]any {
		blocks := []any{}
		for _, cidr := range except {
			blocks = append(blocks, cidr)
		}
		return map[string]any{"ipBlock": map[string]any{"cidr": all, "except": blocks}}
	}
	dns := map[string]any{
		"to": []any{map[string]any{
			"namespaceSelector": map[string]any{"matchLabels": map[string]any{"kubernetes.io/metadata.name": "kube-system"}},
			"podSelector":       map[string]any{"matchLabels": map[string]any{"k8s-app": "kube-dns"}},
		}},
		"ports": []any{map[string]any{"protocol": "UDP", "port": 53}, map[string]any{"protocol": "TCP", "port": 53}},
	}
	to := []any{}
	if families[false] {
		to = append(to, toAddresses("0.0.0.0/0", excluded[false]))
	}
	if families[true] {
		to = append(to, toAddresses("::/0", excluded[true]))
	}
	return []any{dns, map[string]any{"to": to}}, nil
}

func hasFamily(cidrs []string, is6 bool) bool {
	for _, cidr := range cidrs {
		if netip.MustParsePrefix(cidr).Addr().Is6() == is6 {
			return true
		}
	}
	return false
}

func family(is6 bool) string {
	if is6 {
		return "IPv6"
	}
	return "IPv4"
}

// FunctionVersion is what templates 2 and 3 need of one version of a function.
type FunctionVersion struct {
	TenantId       string
	FunctionId     string
	VersionId      string
	Image          string // the function image, pinned by digest: "<registry>/fn/<tenantId>/<functionId>@sha256:<digest>"
	Handler        string // "main.handler" (Python, Node.js); empty for Go, whose bootstrap registers its function
	MemoryMiB      int
	Cpu            string
	TimeoutSeconds int
	// CronTimeoutSeconds stops each run of the CronJob; zero (a control plane that sends none) is TimeoutSeconds.
	CronTimeoutSeconds int
	// MinInstances are kept running with no request, MaxInstances are the ceiling: the version's own configuration
	// (titan-ops features/ovc-function/design.md#function-limits), min below max.
	MinInstances int
	MaxInstances int
	Concurrency  int
	Schedule     string // five fields, UTC; template 3 only
	// KeyGeneration is the generation of the URL's key (0: the function never had one) and names the revision;
	// KeySha256 is the SHA-256 of the key the adapter asks callers for, empty when the key was removed.
	KeyGeneration int
	KeySha256     string
}

// KeyHashVariable is the variable of the version's Secret that locks the URL (the adapters of
// titan-ops features/ovc-function/design.md#function-url read it); the TITAN_ prefix is the platform's.
const KeyHashVariable = "TITAN_KEY_SHA256"

func isKeyHash(value string) bool {
	if len(value) != 64 {
		return false
	}
	return strings.Trim(value, "0123456789abcdef") == ""
}

// cronTimeout is what stops a cron run: the version's own, else the HTTP timeout.
func (v FunctionVersion) cronTimeout() int {
	if v.CronTimeoutSeconds > 0 {
		return v.CronTimeoutSeconds
	}
	return v.TimeoutSeconds
}

func (v FunctionVersion) check() error {
	if !IsPinned(v.Image) {
		return fmt.Errorf("function image %q is not pinned by digest", v.Image)
	}
	if v.MemoryMiB <= 0 || v.TimeoutSeconds <= 0 || v.Cpu == "" {
		return errors.New("a function version needs its memory, CPU and timeout")
	}
	if v.CronTimeoutSeconds < 0 {
		return fmt.Errorf("cron timeout %d is below zero", v.CronTimeoutSeconds)
	}
	return v.checkKey()
}

func (v FunctionVersion) checkKey() error {
	if v.KeyGeneration < 0 || v.KeyGeneration > MaxKeyGeneration {
		return fmt.Errorf("key generation %d is not from 0 to %d", v.KeyGeneration, MaxKeyGeneration)
	}
	if v.KeySha256 != "" && (v.KeyGeneration == 0 || !isKeyHash(v.KeySha256)) {
		return errors.New("a key's hash is 64 lower-case hex digits, and a key has a generation from 1")
	}
	return nil
}

// container: the customer's container of templates 2 and 3, which differ in the trigger, cron's schedule and the probe.
// Both read the version's environment and secrets from its immutable Secret, named as the revision.
func (v FunctionVersion) container(trigger, revision string) map[string]any {
	env := []any{}
	if v.Handler != "" {
		env = append(env, envVar("TITAN_HANDLER", v.Handler))
	}
	timeout := v.TimeoutSeconds
	if trigger == "cron" {
		timeout = v.cronTimeout()
	}
	env = append(env,
		envVar("TITAN_TRIGGER", trigger),
		envVar("TITAN_VERSION_ID", v.VersionId),
		envVar("TITAN_FUNCTION_ID", v.FunctionId),
		envVar("TITAN_TIMEOUT_SECONDS", strconv.Itoa(timeout)),
	)
	if trigger == "cron" {
		// The CronJob controller names each run's Job "<cronjob>-<minutes since the epoch of its scheduled time>"; the
		// adapter reads the scheduled time from it (titan-ops features/ovc-function/design.md#k8s-templates).
		env = append(env, envVar("TITAN_SCHEDULE", v.Schedule), map[string]any{
			"name":      "TITAN_JOB_NAME",
			"valueFrom": map[string]any{"fieldRef": map[string]any{"fieldPath": "metadata.labels['batch.kubernetes.io/job-name']"}},
		})
	}
	resources := map[string]any{"memory": mebibytes(v.MemoryMiB), "cpu": v.Cpu}
	return map[string]any{
		"image":           v.Image,
		"imagePullPolicy": "IfNotPresent",
		"env":             env,
		"envFrom":         []any{map[string]any{"secretRef": map[string]any{"name": revision}}},
		"resources":       map[string]any{"requests": resources, "limits": resources},
		"securityContext": restrictedSecurityContext(),
		"volumeMounts":    []any{map[string]any{"name": "tmp", "mountPath": "/tmp"}},
	}
}

func (v FunctionVersion) labels() (map[string]any, map[string]any) {
	function := map[string]any{LabelTenantId: v.TenantId, LabelFunctionId: v.FunctionId, LabelManagedBy: FieldManager}
	version := map[string]any{LabelTenantId: v.TenantId, LabelFunctionId: v.FunctionId, LabelVersionId: v.VersionId}
	return function, version
}

func (v FunctionVersion) names() (namespace, function, revision string, err error) {
	if namespace, err = NamespaceOf(v.TenantId); err != nil {
		return
	}
	if function, err = FunctionName(v.FunctionId); err != nil {
		return
	}
	revision, err = RevisionName(v.FunctionId, v.VersionId, v.KeyGeneration)
	return
}

// HttpService is template 2: a function with an HTTP trigger, as a Knative Service whose one revision is the version.
// No terminationGracePeriodSeconds: Knative 1.24 refuses the field in a revision and sets the pod's grace to
// timeoutSeconds (titan-ops features/ovc-function/design.md#termination-grace).
func HttpService(v FunctionVersion) (Object, error) {
	if err := v.check(); err != nil {
		return nil, err
	}
	if v.MaxInstances <= 0 || v.Concurrency <= 0 {
		return nil, errors.New("an HTTP function needs its instance ceiling and its requests per instance")
	}
	if v.MinInstances < 0 || v.MinInstances >= v.MaxInstances {
		return nil, fmt.Errorf("the instances kept running, %d, are not from 0 to below the ceiling %d", v.MinInstances, v.MaxInstances)
	}
	namespace, function, revision, err := v.names()
	if err != nil {
		return nil, err
	}
	functionLabels, versionLabels := v.labels()
	container := v.container("http", revision)
	// Set explicitly: without the probe a Python cold start showed an 8.5 s tail; Knative fills the container's port and
	// moves the probe to queue-proxy (titan-ops features/ovc-function/design.md#k8s-templates).
	container["readinessProbe"] = map[string]any{"tcpSocket": map[string]any{}, "periodSeconds": 1}
	return Object{
		"apiVersion": "serving.knative.dev/v1", "kind": "Service",
		"metadata": map[string]any{"name": function, "namespace": namespace, "labels": functionLabels},
		"spec": map[string]any{"template": map[string]any{
			"metadata": map[string]any{
				"name":   revision,
				"labels": versionLabels,
				"annotations": map[string]any{
					AnnotationMinScale:                  strconv.Itoa(v.MinInstances),
					"autoscaling.knative.dev/max-scale": strconv.Itoa(v.MaxInstances),
				},
			},
			"spec": map[string]any{
				"runtimeClassName":             RuntimeClass,
				"containerConcurrency":         v.Concurrency,
				"timeoutSeconds":               v.TimeoutSeconds,
				"enableServiceLinks":           false,
				"automountServiceAccountToken": false,
				"containers":                   []any{container},
				"volumes":                      []any{tmpVolume()},
			},
		}},
	}, nil
}

// CronJob is template 3: a function with a cron trigger. Each run is a new pod, so a cold start; the adapter in cron
// mode opens no port, so no readiness probe. TITAN_SCHEDULED_TIME is not set, a template cannot know each run's: an
// adapter that reads TITAN_JOB_NAME takes it from the Job's name, an older runtime image ignores the variable and takes
// the minute it starts (titan-ops features/ovc-function/design.md#k8s-templates).
func CronJob(v FunctionVersion) (Object, error) {
	if err := v.check(); err != nil {
		return nil, err
	}
	if len(strings.Fields(v.Schedule)) != 5 {
		return nil, fmt.Errorf("schedule %q is not five fields", v.Schedule)
	}
	namespace, function, revision, err := v.names()
	if err != nil {
		return nil, err
	}
	functionLabels, versionLabels := v.labels()
	container := v.container("cron", revision)
	container["name"] = "function"
	// Each run's Job: the worker lists its runs by the manager label and names a run's version from it.
	jobLabels := map[string]any{LabelManagedBy: FieldManager}
	for key, value := range versionLabels {
		jobLabels[key] = value
	}
	return Object{
		"apiVersion": "batch/v1", "kind": "CronJob",
		"metadata": map[string]any{"name": function + "-cron", "namespace": namespace, "labels": functionLabels},
		"spec": map[string]any{
			"schedule":                v.Schedule,
			"timeZone":                "Etc/UTC",
			"concurrencyPolicy":       "Forbid",
			"startingDeadlineSeconds": 60,
			// Five runs, not one: with one, a run's pod is gone within seconds of the next run's start (a per-minute cron's
			// finished pod was seen at six polls 10 s apart and gone at the seventh, 3 s runs on dev 2026-12-02), so a count at a
			// phase in that gap never sees it (FinishedRuns). A Job also goes 300 s after it ended (ttlSecondsAfterFinished).
			"successfulJobsHistoryLimit": 5,
			"failedJobsHistoryLimit":     5,
			"jobTemplate": map[string]any{"metadata": map[string]any{"labels": jobLabels}, "spec": map[string]any{
				"backoffLimit":            0,
				"activeDeadlineSeconds":   v.cronTimeout(),
				"ttlSecondsAfterFinished": 300,
				"template": map[string]any{
					"metadata": map[string]any{"labels": versionLabels},
					"spec": map[string]any{
						"restartPolicy":                 "Never",
						"terminationGracePeriodSeconds": 10,
						"runtimeClassName":              RuntimeClass,
						"enableServiceLinks":            false,
						"automountServiceAccountToken":  false,
						"containers":                    []any{container},
						"volumes":                       []any{tmpVolume()},
					},
				},
			}},
		},
	}, nil
}

// PullOnlyCommand is the command of a function's pull pod: a path no image has, so Kata fails the container before it
// starts and no customer code ever runs in the system namespace, while the kubelet has already pulled the image into
// devmapper. Measured on dev 2026-11-28: pulled in 143 ms, the container's StartError exit 128 "the file
// /titan-pull-only was not found", the pod Failed after 4.5 s, node.status.images listed the digest 12 to 22 s after
// the pod was created (read every 10 s; titan-ops features/ovc-function/design.md#code-delivery).
const PullOnlyCommand = "/titan-pull-only"

// Pull is one attempt at putting an image on every node with short pull pods, one per node and round: for a runtime,
// or for a function version before its revision starts (titan-ops features/ovc-function/design.md#runtimes,
// titan-ops features/ovc-function/design.md#code-delivery).
type Pull struct {
	Owner   map[string]string // what the pull is for: {LabelRuntimeId: id}, or {LabelFunctionId: f, LabelVersionId: v}
	NameId  string            // the Titan id whose base32 starts the pods' names
	Image   string
	Attempt string   // "<requestId>-<attempt>": the pods' LabelPullAttempt, and part of their names
	Command []string // nil: the image's own entrypoint
}

// Check refuses a pull whose pods could not be named or labelled, or whose image the kubelet would never report.
// The owner and the attempt become label values and a label selector, so each must be one label value.
func (p Pull) Check() error {
	if !IsPinned(p.Image) {
		return fmt.Errorf("image %q is not pinned by digest alone", p.Image)
	}
	if _, err := base32Of(p.NameId); err != nil {
		return err
	}
	if len(p.Owner) == 0 {
		return errors.New("a pull names what it is for")
	}
	for key, value := range p.Owner {
		if !isLabelValue(value) {
			return fmt.Errorf("pull owner %s=%q is not a label value", key, value)
		}
	}
	if p.Attempt == "" || !isLabelValue(p.Attempt) {
		return fmt.Errorf("pull attempt %q is not a label value", p.Attempt)
	}
	return nil
}

// PodName is the pod of the pull on one node: "pull-<26>-<8 hex>", the hex a hash of the node, the attempt and the
// round within it. A pod of an earlier request or attempt may still be terminating when the next one starts, and a
// node may be named up to 253 characters.
func (p Pull) PodName(node string, round int) (string, error) {
	encoded, err := base32Of(p.NameId)
	if err != nil {
		return "", err
	}
	hash := fnv.New32a()
	fmt.Fprintf(hash, "%s\x00%s\x00%d", node, p.Attempt, round)
	return fmt.Sprintf("pull-%s-%08x", encoded, hash.Sum32()), nil
}

// Pod pulls the image onto one node: pinned to that node, run in kata-fc so the layers land on devmapper, where a
// function image built on a runtime finds them and a function's revision starts from them. A runtime's pull runs the
// image's own entrypoint, which does not matter (the go runtime has no program of its own, and an adapter without a
// handler exits); a function's runs PullOnlyCommand. The image is on the node once the kubelet reports it, or, after
// the pod pulled it, reports its digest or the one of the pod's imageID under any name.
func (p Pull) Pod(node string, round int) (Object, error) {
	if err := p.Check(); err != nil {
		return nil, err
	}
	name, err := p.PodName(node, round)
	if err != nil {
		return nil, err
	}
	labels := map[string]any{LabelPullAttempt: p.Attempt, LabelManagedBy: FieldManager}
	for key, value := range p.Owner {
		labels[key] = value
	}
	resources := map[string]any{"memory": "64Mi", "cpu": "100m"}
	container := map[string]any{
		"name":            "pull",
		"image":           p.Image,
		"imagePullPolicy": "IfNotPresent",
		"resources":       map[string]any{"requests": resources, "limits": resources},
		"securityContext": restrictedSecurityContext(),
	}
	if p.Command != nil {
		command := []any{}
		for _, part := range p.Command {
			command = append(command, part)
		}
		container["command"] = command
	}
	return Object{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": map[string]any{"name": name, "namespace": SystemNamespace, "labels": labels},
		"spec": map[string]any{
			"nodeName":         node,
			"runtimeClassName": RuntimeClass,
			"restartPolicy":    "Never",
			// Three rounds of it fit in one run of a sync or a deploy (15 min timeout each): a pull refused for good
			// ends the pod here.
			"activeDeadlineSeconds": 240,
			// Nothing in the pod has work to finish: its microVM goes at once rather than after the default 30 s.
			"terminationGracePeriodSeconds": 1,
			"enableServiceLinks":            false,
			"automountServiceAccountToken":  false,
			"containers":                    []any{container},
		},
	}, nil
}

// Selector matches every pull pod of the owner, whichever attempt started it.
func (p Pull) Selector() string {
	keys := make([]string, 0, len(p.Owner))
	for key := range p.Owner {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	terms := []string{}
	for _, key := range keys {
		terms = append(terms, key+"="+p.Owner[key])
	}
	return strings.Join(terms, ",")
}

// OtherAttempts matches the owner's pull pods that another attempt or an overlapping run started.
func (p Pull) OtherAttempts() string {
	return p.Selector() + "," + LabelPullAttempt + "!=" + p.Attempt
}

// ThisAttempt matches the owner's pull pods this attempt started, every round of it.
func (p Pull) ThisAttempt() string {
	return p.Selector() + "," + LabelPullAttempt + "=" + p.Attempt
}

// isLabelValue: at most 63 characters, alphanumeric at both ends, '-', '_' or '.' between.
func isLabelValue(value string) bool {
	if len(value) > 63 {
		return false
	}
	for i, r := range value {
		isAlphanumeric := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9')
		atAnEnd := i == 0 || i == len(value)-1
		if !isAlphanumeric && (atAnEnd || !strings.ContainsRune("-_.", r)) {
			return false
		}
	}
	return true
}

// VersionSecret is the Secret of one function version, named as its revision, which templates 2 and 3 read with
// envFrom: values holds the version's environment and its secrets' values, each under its variable's name. Immutable: a
// running revision never sees a value change, a new value is a new version
// (titan-ops features/ovc-function/design.md#function-secrets). A version without either still has it: the revision
// does not start without it. A locked URL's key hash is in it too, under KeyHashVariable.
func VersionSecret(v FunctionVersion, values map[string]string) (Object, error) {
	if err := v.checkKey(); err != nil {
		return nil, err
	}
	namespace, _, revision, err := v.names()
	if err != nil {
		return nil, err
	}
	_, versionLabels := v.labels()
	labels := map[string]any{LabelManagedBy: FieldManager}
	for key, value := range versionLabels {
		labels[key] = value
	}
	secret := Object{
		"apiVersion": "v1", "kind": "Secret",
		"metadata":  map[string]any{"name": revision, "namespace": namespace, "labels": labels},
		"type":      "Opaque",
		"immutable": true,
	}
	data := map[string]any{}
	for name, value := range values {
		data[name] = value
	}
	if v.KeySha256 != "" {
		data[KeyHashVariable] = v.KeySha256 // written last: the platform's hash wins over a value of that name (the control plane refuses TITAN_ names)
	}
	if len(data) > 0 {
		secret["stringData"] = data
	}
	return secret, nil
}

// CronJobPath is the API path of a function's CronJob (template 3) in namespace, to read or delete it.
func CronJobPath(namespace, function string) string {
	return "/apis/batch/v1/namespaces/" + url.PathEscape(namespace) + "/cronjobs/" + url.PathEscape(function+"-cron")
}

// restrictedSecurityContext: user 1000 set here, not left to the image (with runAsNonRoot alone, an image whose user is
// root is refused: CreateContainerConfigError, measured on dev with a sample image), a read-only root and no capability.
func restrictedSecurityContext() map[string]any {
	return map[string]any{
		"runAsNonRoot":             true,
		"runAsUser":                userId,
		"allowPrivilegeEscalation": false,
		"readOnlyRootFilesystem":   true,
		"capabilities":             map[string]any{"drop": []any{"ALL"}},
	}
}

// tmpVolume: /tmp, the one writable path. A tmpfs in the microVM's RAM that counts against limits.memory; sizeLimit
// does not hold in the guest, so none is set.
func tmpVolume() map[string]any {
	return map[string]any{"name": "tmp", "emptyDir": map[string]any{}}
}

func envVar(name, value string) map[string]any {
	return map[string]any{"name": name, "value": value}
}

func mebibytes(value int) string {
	return strconv.Itoa(value) + "Mi"
}
