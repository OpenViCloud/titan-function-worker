package kube

import (
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// -update writes the golden files; the tests then read them back. The golden files are what the templates put on the
// cluster, read whole in review.
var update = flag.Bool("update", false, "write testdata/*.json from the templates")

func golden(t *testing.T, name string, value any) {
	t.Helper()
	got, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, '\n')
	path := filepath.Join("testdata", name+".json")
	if *update {
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (run go test ./kube -update once)", err)
	}
	if string(got) != string(want) {
		t.Fatalf("%s differs from what the template makes; run go test ./kube -update and read the diff\n%s", path, got)
	}
}

var devNetwork = ClusterNetwork{PodCidrs: []string{"10.42.0.0/16", "fd42:42::/56"}, ServiceCidrs: []string{"10.43.0.0/16", "fd43::/112"}, NodeCidrs: []string{"192.168.0.0/24", "fd00:1::/64"}}

func sampleVersion() FunctionVersion {
	return FunctionVersion{
		TenantId: tenantId, FunctionId: functionId, VersionId: versionId,
		Image:   "localhost:5100/fn/" + tenantId + "/" + functionId + "@sha256:" + strings.Repeat("ab", 32),
		Handler: "main.handler", MemoryMiB: 256, Cpu: "250m", TimeoutSeconds: 30, MaxInstances: 10, Concurrency: 1,
		Schedule: "*/5 * * * *",
	}
}

// at walks object along keys (a map key, or a list index as a number).
func at(t *testing.T, object any, keys ...any) any {
	t.Helper()
	current := object
	for _, key := range keys {
		switch k := key.(type) {
		case string:
			current = current.(map[string]any)[k]
		case int:
			current = current.([]any)[k]
		}
	}
	return current
}

func envOf(t *testing.T, container any) map[string]string {
	t.Helper()
	env := map[string]string{}
	for _, entry := range at(t, container, "env").([]any) {
		variable := entry.(map[string]any)
		if value, has := variable["value"].(string); has {
			env[variable["name"].(string)] = value
		} else {
			env[variable["name"].(string)] = "fieldRef:" + at(t, variable, "valueFrom", "fieldRef", "fieldPath").(string)
		}
	}
	return env
}

func TestTenantNamespace_IsTemplate1(t *testing.T) {
	objects, err := TenantNamespace(tenantId, TenantQuota{MemoryMiB: 20480, Pods: 20, Services: 20, CronJobs: 20},
		ContainerLimits{DefaultMemoryMiB: 128, MaxMemoryMiB: 2048, DefaultCpu: "125m", MaxCpu: "2"}, devNetwork)
	if err != nil {
		t.Fatal(err)
	}
	golden(t, "tenant-namespace", objects)

	kinds := []string{}
	for _, object := range objects {
		kinds = append(kinds, object["kind"].(string)+"/"+at(t, object, "metadata", "name").(string))
		if object["kind"] != "Namespace" && at(t, object, "metadata", "namespace") != "t-0b6f4a7e6c1d4f2a9e3b2d5c8a1f7e90" {
			t.Errorf("%v outside the tenant's namespace", object)
		}
	}
	want := "Namespace/t-0b6f4a7e6c1d4f2a9e3b2d5c8a1f7e90 NetworkPolicy/tenant-ingress NetworkPolicy/tenant-egress ResourceQuota/tenant-quota LimitRange/tenant-limits ServiceAccount/default"
	if strings.Join(kinds, " ") != want {
		t.Fatalf("objects %v", kinds)
	}
	if objects[5]["automountServiceAccountToken"] != false {
		t.Fatal("the tenant's default ServiceAccount mounts its token")
	}
	egress := at(t, objects[2], "spec", "egress", 1, "to").([]any)
	v4, v6 := at(t, egress[0], "ipBlock"), at(t, egress[1], "ipBlock")
	exceptV4, _ := json.Marshal(at(t, v4, "except"))
	exceptV6, _ := json.Marshal(at(t, v6, "except"))
	if at(t, v4, "cidr") != "0.0.0.0/0" || string(exceptV4) != `["169.254.0.0/16","10.42.0.0/16","10.43.0.0/16","192.168.0.0/24"]` ||
		at(t, v6, "cidr") != "::/0" || string(exceptV6) != `["fe80::/10","fd42:42::/56","fd43::/112","fd00:1::/64"]` {
		t.Fatalf("egress %v / %v", v4, v6)
	}
}

func TestTenantNamespace_OnACLusterWithoutIpv6Pods_AllowsNoIpv6(t *testing.T) {
	objects, err := TenantNamespace(tenantId, TenantQuota{}, ContainerLimits{},
		ClusterNetwork{PodCidrs: []string{"10.42.0.0/16"}, ServiceCidrs: []string{"10.43.0.0/16"}, NodeCidrs: []string{"192.168.0.0/24"}})
	if err != nil {
		t.Fatal(err)
	}
	to := at(t, objects[2], "spec", "egress", 1, "to").([]any)
	if len(to) != 1 || at(t, to[0], "ipBlock", "cidr") != "0.0.0.0/0" {
		t.Fatalf("egress %v", to)
	}
}

func TestTenantNamespace_WithIpv6Pods_NeedsTheIpv6ServiceAndNodeRanges(t *testing.T) {
	network := ClusterNetwork{PodCidrs: []string{"10.42.0.0/16", "fd42:42::/56"}, ServiceCidrs: []string{"10.43.0.0/16"}, NodeCidrs: []string{"192.168.0.0/24"}}
	if _, err := TenantNamespace(tenantId, TenantQuota{}, ContainerLimits{}, network); err == nil {
		t.Fatal("IPv6 pods with no IPv6 service or node range: the nodes' IPv6 addresses would be open")
	}
}

func TestTenantNamespace_WithoutTheClustersRanges_IsRefused(t *testing.T) {
	for _, network := range []ClusterNetwork{
		{ServiceCidrs: []string{"10.43.0.0/16"}, NodeCidrs: []string{"192.168.0.0/24"}},
		{PodCidrs: []string{"10.42.0.0/16"}, ServiceCidrs: []string{"10.43.0.0/16"}},
		{PodCidrs: []string{"not a range"}, ServiceCidrs: []string{"10.43.0.0/16"}, NodeCidrs: []string{"192.168.0.0/24"}},
	} {
		if _, err := TenantNamespace(tenantId, TenantQuota{}, ContainerLimits{}, network); err == nil {
			t.Errorf("%+v: no error", network)
		}
	}
}

func TestHttpService_IsTemplate2(t *testing.T) {
	service, err := HttpService(sampleVersion())
	if err != nil {
		t.Fatal(err)
	}
	golden(t, "http-service", service)

	spec := at(t, service, "spec", "template", "spec")
	if _, has := spec.(map[string]any)["terminationGracePeriodSeconds"]; has {
		t.Fatal("Knative 1.24 refuses terminationGracePeriodSeconds in a revision")
	}
	container := at(t, spec, "containers", 0)
	env := envOf(t, container)
	if env["TITAN_TRIGGER"] != "http" || env["TITAN_FUNCTION_ID"] != functionId || env["TITAN_VERSION_ID"] != versionId ||
		env["TITAN_TIMEOUT_SECONDS"] != "30" || env["TITAN_HANDLER"] != "main.handler" {
		t.Fatalf("env %v", env)
	}
	if _, has := env["TITAN_SCHEDULE"]; has {
		t.Fatal("an HTTP function carries a schedule")
	}
	if at(t, container, "securityContext", "runAsUser") != 1000 || at(t, container, "readinessProbe", "periodSeconds") != 1 ||
		at(t, spec, "runtimeClassName") != "kata-fc" || at(t, spec, "timeoutSeconds") != 30 {
		t.Fatalf("spec %v", spec)
	}
	revision, _ := RevisionName(functionId, versionId, 0)
	if at(t, service, "spec", "template", "metadata", "name") != revision ||
		at(t, service, "spec", "template", "metadata", "labels", LabelVersionId) != versionId {
		t.Fatalf("revision %v", at(t, service, "spec", "template", "metadata"))
	}
}

// A version with its own cron timeout: the CronJob's runs stop at it and the adapter in cron mode reads it, while the
// URL keeps the version's HTTP timeout (titan-ops features/ovc-function/design.md#function-limits).
func TestCronJob_WithItsOwnTimeout_StopsItsRunsAtIt_AndLeavesTheServiceOnTheHttpTimeout(t *testing.T) {
	version := sampleVersion()
	version.CronTimeoutSeconds = 120
	cron, err := CronJob(version)
	if err != nil {
		t.Fatal(err)
	}
	container := at(t, cron, "spec", "jobTemplate", "spec", "template", "spec", "containers", 0)
	if at(t, cron, "spec", "jobTemplate", "spec", "activeDeadlineSeconds") != 120 || envOf(t, container)["TITAN_TIMEOUT_SECONDS"] != "120" {
		t.Fatalf("a run stops at its own timeout: %v", cron)
	}
	service, err := HttpService(version)
	if err != nil {
		t.Fatal(err)
	}
	httpContainer := at(t, service, "spec", "template", "spec", "containers", 0)
	if at(t, service, "spec", "template", "spec", "timeoutSeconds") != 30 || envOf(t, httpContainer)["TITAN_TIMEOUT_SECONDS"] != "30" {
		t.Fatalf("the URL keeps the HTTP timeout: %v", service)
	}
}

func TestFunctionVersion_WithANegativeCronTimeout_IsRefused(t *testing.T) {
	version := sampleVersion()
	version.CronTimeoutSeconds = -1
	if _, err := CronJob(version); err == nil {
		t.Fatal("a cron timeout below zero is not a timeout")
	}
	if _, err := HttpService(version); err == nil {
		t.Fatal("a version is checked the same for both templates")
	}
}

func TestHttpService_OfAGoFunction_SetsNoHandler(t *testing.T) {
	version := sampleVersion()
	version.Handler = ""
	service, _ := HttpService(version)
	if _, has := envOf(t, at(t, service, "spec", "template", "spec", "containers", 0))["TITAN_HANDLER"]; has {
		t.Fatal("a Go function's bootstrap registers its function; no handler is set")
	}
}

func TestCronJob_IsTemplate3(t *testing.T) {
	cron, err := CronJob(sampleVersion())
	if err != nil {
		t.Fatal(err)
	}
	golden(t, "cron-job", cron)

	pod := at(t, cron, "spec", "jobTemplate", "spec", "template")
	container := at(t, pod, "spec", "containers", 0)
	env := envOf(t, container)
	if env["TITAN_TRIGGER"] != "cron" || env["TITAN_SCHEDULE"] != "*/5 * * * *" || env["TITAN_FUNCTION_ID"] != functionId ||
		env["TITAN_TIMEOUT_SECONDS"] != "30" {
		t.Fatalf("env %v", env)
	}
	revision, _ := RevisionName(functionId, versionId, 0)
	if at(t, container, "envFrom", 0, "secretRef", "name") != revision {
		t.Fatalf("the cron container reads the version's Secret like the HTTP one: %v", container)
	}
	if _, has := env["TITAN_SCHEDULED_TIME"]; has {
		t.Fatal("a template cannot know each run's scheduled time; the adapter reads it from the Job's name")
	}
	if env["TITAN_JOB_NAME"] != "fieldRef:metadata.labels['batch.kubernetes.io/job-name']" {
		t.Fatalf("the run's Job name comes from the pod's label: %v", env)
	}
	if _, has := container.(map[string]any)["readinessProbe"]; has {
		t.Fatal("the adapter in cron mode opens no port")
	}
	if at(t, pod, "spec", "terminationGracePeriodSeconds") != 10 || at(t, pod, "spec", "restartPolicy") != "Never" ||
		at(t, cron, "spec", "concurrencyPolicy") != "Forbid" || at(t, cron, "spec", "jobTemplate", "spec", "backoffLimit") != 0 ||
		at(t, cron, "spec", "jobTemplate", "spec", "activeDeadlineSeconds") != 30 || at(t, pod, "metadata", "labels", LabelVersionId) != versionId {
		t.Fatalf("cron %v", cron)
	}
	// Each run's Job carries the labels, so the worker finds its runs with one selector and names the run's version.
	job := at(t, cron, "spec", "jobTemplate", "metadata", "labels")
	if at(t, job, LabelManagedBy) != FieldManager || at(t, job, LabelFunctionId) != functionId || at(t, job, LabelVersionId) != versionId ||
		at(t, job, LabelTenantId) != tenantId {
		t.Fatalf("job labels %v", job)
	}
}

func TestTemplates2And3_RefuseAnImageNotPinned_AndAScheduleNotOfFiveFields(t *testing.T) {
	unpinned := sampleVersion()
	unpinned.Image = "localhost:5100/fn/x:latest"
	if _, err := HttpService(unpinned); err == nil {
		t.Error("HTTP: an image by tag")
	}
	if _, err := CronJob(unpinned); err == nil {
		t.Error("cron: an image by tag")
	}
	badSchedule := sampleVersion()
	badSchedule.Schedule = "* * * *"
	if _, err := CronJob(badSchedule); err == nil {
		t.Error("cron: four fields")
	}
	noCeiling := sampleVersion()
	noCeiling.MaxInstances = 0
	if _, err := HttpService(noCeiling); err == nil {
		t.Error("HTTP: no instance ceiling")
	}
}

func runtimePull(image string) Pull {
	return Pull{Owner: map[string]string{LabelRuntimeId: runtimeId}, NameId: runtimeId, Image: image, Attempt: "r1-1"}
}

func TestPullPod_PinsTheNode_RunsKataFc_AndNeverRestarts(t *testing.T) {
	image := "ghcr.io/openvicloud/titan-function-runtimes/go@sha256:" + strings.Repeat("cd", 32)
	pod, err := runtimePull(image).Pod("node-a", 2)
	if err != nil {
		t.Fatal(err)
	}
	golden(t, "pull-pod", pod)

	if at(t, pod, "spec", "nodeName") != "node-a" || at(t, pod, "spec", "runtimeClassName") != "kata-fc" ||
		at(t, pod, "spec", "restartPolicy") != "Never" || at(t, pod, "metadata", "namespace") != SystemNamespace ||
		at(t, pod, "metadata", "labels", LabelRuntimeId) != runtimeId || at(t, pod, "metadata", "labels", LabelPullAttempt) != "r1-1" ||
		at(t, pod, "spec", "containers", 0, "image") != image {
		t.Fatalf("pod %v", pod)
	}
	if _, has := at(t, pod, "spec", "containers", 0).(map[string]any)["command"]; has {
		t.Fatal("a runtime's pull pod runs the image's own entrypoint")
	}
	for _, bad := range []string{"ghcr.io/x/go:1", "ghcr.io/x/go:1@sha256:" + strings.Repeat("cd", 32), "ghcr.io/x/go@sha256:cd"} {
		if _, err := runtimePull(bad).Pod("node-a", 1); err == nil {
			t.Errorf("%s: not an image pinned by digest alone", bad)
		}
	}
}

// A function image holds the customer's code: its pull pod must never start it, and lives in the system namespace.
func TestPullPod_OfAFunctionVersion_RunsAPathNoImageHas_AndCarriesTheFunctionAndVersion(t *testing.T) {
	version := sampleVersion()
	pull := Pull{
		Owner:  map[string]string{LabelFunctionId: functionId, LabelVersionId: versionId},
		NameId: versionId, Image: version.Image, Attempt: "r1-1", Command: []string{PullOnlyCommand},
	}
	pod, err := pull.Pod("node-a", 1)
	if err != nil {
		t.Fatal(err)
	}
	golden(t, "function-pull-pod", pod)

	command, _ := json.Marshal(at(t, pod, "spec", "containers", 0, "command"))
	if string(command) != `["/titan-pull-only"]` || at(t, pod, "metadata", "labels", LabelFunctionId) != functionId ||
		at(t, pod, "metadata", "labels", LabelVersionId) != versionId || at(t, pod, "metadata", "namespace") != SystemNamespace {
		t.Fatalf("pod %v", pod)
	}
	if _, has := at(t, pod, "metadata", "labels").(map[string]any)[LabelRuntimeId]; has {
		t.Fatal("a function's pull pod is no runtime's")
	}
}

func TestPull_Selectors_AreTheOwnerSorted_AndThisOrEveryOtherAttempt(t *testing.T) {
	pull := Pull{Owner: map[string]string{LabelVersionId: "v", LabelFunctionId: "f"}, Attempt: "r1-2"}

	if got := pull.Selector(); got != "titan/function-id=f,titan/version-id=v" {
		t.Errorf("selector %q", got)
	}
	if got := pull.OtherAttempts(); got != "titan/function-id=f,titan/version-id=v,titan/pull-attempt!=r1-2" {
		t.Errorf("other attempts %q", got)
	}
	if got := pull.ThisAttempt(); got != "titan/function-id=f,titan/version-id=v,titan/pull-attempt=r1-2" {
		t.Errorf("this attempt %q", got)
	}
}

// The owner and the attempt end in a label selector the worker deletes by: a value that is not one label value could
// widen or break it.
func TestPull_AnOwnerOrAttemptThatIsNotALabelValue_IsRefused(t *testing.T) {
	image := "ghcr.io/openvicloud/titan-function-runtimes/go@sha256:" + strings.Repeat("cd", 32)
	for name, pull := range map[string]Pull{
		"no owner":         {NameId: runtimeId, Image: image, Attempt: "r1-1"},
		"owner with comma": {Owner: map[string]string{LabelRuntimeId: "a,b"}, NameId: runtimeId, Image: image, Attempt: "r1-1"},
		"no attempt":       {Owner: map[string]string{LabelRuntimeId: runtimeId}, NameId: runtimeId, Image: image},
		"attempt with !=":  {Owner: map[string]string{LabelRuntimeId: runtimeId}, NameId: runtimeId, Image: image, Attempt: "r1!=x"},
		"attempt too long": {Owner: map[string]string{LabelRuntimeId: runtimeId}, NameId: runtimeId, Image: image, Attempt: strings.Repeat("a", 64)},
		"attempt ends -":   {Owner: map[string]string{LabelRuntimeId: runtimeId}, NameId: runtimeId, Image: image, Attempt: "r1-"},
		"name not an id":   {Owner: map[string]string{LabelRuntimeId: runtimeId}, NameId: "x", Image: image, Attempt: "r1-1"},
	} {
		if err := pull.Check(); err == nil {
			t.Errorf("%s: no error", name)
		}
		if _, err := pull.Pod("node-a", 1); err == nil {
			t.Errorf("%s: a pod", name)
		}
	}
	if err := runtimePull(image).Check(); err != nil {
		t.Fatal(err)
	}
}

func TestVersionSecret_IsImmutable_NamedAsTheRevision_InTheTenantsNamespace(t *testing.T) {
	secret, err := VersionSecret(sampleVersion(), nil)
	if err != nil {
		t.Fatal(err)
	}
	golden(t, "version-secret", secret)

	revision, _ := RevisionName(functionId, versionId, 0)
	if at(t, secret, "metadata", "name") != revision || at(t, secret, "metadata", "namespace") != "t-0b6f4a7e6c1d4f2a9e3b2d5c8a1f7e90" ||
		secret["immutable"] != true || secret["type"] != "Opaque" || at(t, secret, "metadata", "labels", LabelVersionId) != versionId {
		t.Fatalf("secret %v", secret)
	}
	if _, has := secret["stringData"]; has {
		t.Fatal("a version without environment or secret has no data")
	}
	if path, err := PathOf(secret); err != nil || path != "/api/v1/namespaces/t-0b6f4a7e6c1d4f2a9e3b2d5c8a1f7e90/secrets/"+revision {
		t.Fatalf("path %q %v", path, err)
	}
}

func TestVersionSecret_HoldsTheVersionsVariables_AsStringData(t *testing.T) {
	secret, err := VersionSecret(sampleVersion(), map[string]string{"LOG_LEVEL": "info", "DB_PASSWORD": "s3cr3t"})
	if err != nil {
		t.Fatal(err)
	}
	golden(t, "version-secret-values", secret)

	if at(t, secret, "stringData", "LOG_LEVEL") != "info" || at(t, secret, "stringData", "DB_PASSWORD") != "s3cr3t" ||
		secret["immutable"] != true {
		t.Fatalf("secret %v", secret)
	}
}

func TestCronJobPath_IsTheFunctionsCronJob(t *testing.T) {
	function, _ := FunctionName(functionId)
	cron, _ := CronJob(sampleVersion())
	path, err := PathOf(cron)
	if err != nil || CronJobPath("t-0b6f4a7e6c1d4f2a9e3b2d5c8a1f7e90", function) != path {
		t.Fatalf("CronJobPath %q, the template's path %q %v", CronJobPath("t-0b6f4a7e6c1d4f2a9e3b2d5c8a1f7e90", function), path, err)
	}
}

func keyedVersion(generation int, sha256 string) FunctionVersion {
	v := sampleVersion()
	v.KeyGeneration, v.KeySha256 = generation, sha256
	return v
}

var keyHash = strings.Repeat("ab", 32)

func TestVersionSecret_OfAKeyedVersion_HoldsTheKeysHash_NamedAsTheKeyedRevision(t *testing.T) {
	secret, err := VersionSecret(keyedVersion(2, keyHash), map[string]string{"LOG_LEVEL": "info"})
	if err != nil {
		t.Fatal(err)
	}
	revision, _ := RevisionName(functionId, versionId, 2)
	if at(t, secret, "metadata", "name") != revision || !strings.HasSuffix(revision, "-k2") ||
		at(t, secret, "stringData", "TITAN_KEY_SHA256") != keyHash || at(t, secret, "stringData", "LOG_LEVEL") != "info" {
		t.Fatalf("secret %v", secret)
	}
}

func TestVersionSecret_OfAVersionWhoseKeyWasRemoved_HasTheNewRevisionAndNoHash(t *testing.T) {
	secret, err := VersionSecret(keyedVersion(3, ""), nil)
	if err != nil {
		t.Fatal(err)
	}
	revision, _ := RevisionName(functionId, versionId, 3)
	if at(t, secret, "metadata", "name") != revision {
		t.Fatalf("secret %v", secret)
	}
	if _, has := secret["stringData"]; has {
		t.Fatalf("a version without a key has no hash: %v", secret)
	}
}

func TestVersionSecret_ACustomerValueNamedAsTheKeyHash_CannotReplaceIt(t *testing.T) {
	secret, err := VersionSecret(keyedVersion(1, keyHash), map[string]string{"TITAN_KEY_SHA256": strings.Repeat("00", 32)})
	if err != nil || at(t, secret, "stringData", "TITAN_KEY_SHA256") != keyHash {
		t.Fatalf("%v %v", secret, err)
	}
}

func TestHttpService_OfAKeyedVersion_RunsTheKeyedRevision_ReadingItsSecret(t *testing.T) {
	service, err := HttpService(keyedVersion(2, keyHash))
	if err != nil {
		t.Fatal(err)
	}
	revision, _ := RevisionName(functionId, versionId, 2)
	template := at(t, service, "spec", "template")
	if at(t, template, "metadata", "name") != revision ||
		at(t, template, "spec", "containers", 0, "envFrom", 0, "secretRef", "name") != revision {
		t.Fatalf("template %v", template)
	}
}

func TestCronJob_OfAKeyedVersion_ReadsTheKeyedRevisionsSecret(t *testing.T) {
	cron, err := CronJob(keyedVersion(2, keyHash))
	if err != nil {
		t.Fatal(err)
	}
	revision, _ := RevisionName(functionId, versionId, 2)
	container := at(t, cron, "spec", "jobTemplate", "spec", "template", "spec", "containers", 0)
	if at(t, container, "envFrom", 0, "secretRef", "name") != revision {
		t.Fatalf("container %v", container)
	}
}

func TestFunctionVersion_AKeyHashThatIsNotLowerCaseHex64_OrWithoutAGeneration_IsRefused(t *testing.T) {
	for name, v := range map[string]FunctionVersion{
		"short":                     keyedVersion(1, "abc"),
		"upper case":                keyedVersion(1, strings.Repeat("AB", 32)),
		"not hex":                   keyedVersion(1, strings.Repeat("zz", 32)),
		"hash without a generation": keyedVersion(0, keyHash),
		"generation too high":       keyedVersion(1000, keyHash),
	} {
		if _, err := HttpService(v); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
	if _, err := HttpService(keyedVersion(3, "")); err != nil {
		t.Errorf("a removed key: %v", err)
	}
}

func TestHttpService_SetsTheMinAndMaxScaleOfTheVersion(t *testing.T) {
	for min, want := range map[int]string{0: "0", 1: "1", 9: "9"} {
		version := sampleVersion()
		version.MinInstances = min
		service, err := HttpService(version)
		if err != nil {
			t.Fatal(err)
		}
		annotations := at(t, service, "spec", "template", "metadata", "annotations").(map[string]any)
		if annotations["autoscaling.knative.dev/min-scale"] != want || annotations["autoscaling.knative.dev/max-scale"] != "10" {
			t.Errorf("min %d: annotations %v", min, annotations)
		}
	}
}

func TestHttpService_AMinNotBelowTheMax_OrBelowZero_IsRefused(t *testing.T) {
	for name, version := range map[string]func(*FunctionVersion){
		"min equals max":   func(v *FunctionVersion) { v.MinInstances, v.MaxInstances = 5, 5 },
		"min above max":    func(v *FunctionVersion) { v.MinInstances, v.MaxInstances = 6, 5 },
		"negative min":     func(v *FunctionVersion) { v.MinInstances = -1 },
		"max 1 with min 1": func(v *FunctionVersion) { v.MinInstances, v.MaxInstances = 1, 1 },
	} {
		v := sampleVersion()
		version(&v)
		if _, err := HttpService(v); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	oneMax := sampleVersion()
	oneMax.MinInstances, oneMax.MaxInstances = 0, 1
	if _, err := HttpService(oneMax); err != nil {
		t.Errorf("min 0, max 1: %v", err)
	}
}
