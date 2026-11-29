package kube

import (
	"encoding/base32"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
)

// SystemNamespace holds the worker and the short pods that pull a runtime or function image onto each machine.
const SystemNamespace = "titan-function-system"

// The labels the worker puts on what it writes, for the reconciler and the logs to read back: a function's objects
// carry the tenant and the function, its pods the version too, a pull pod what it pulls for (a runtime, or a function
// and its version) and the attempt that started it (titan-ops features/ovc-function/design.md#k8s-templates).
const (
	LabelTenantId    = "titan/tenant-id"
	LabelFunctionId  = "titan/function-id"
	LabelVersionId   = "titan/version-id"
	LabelRuntimeId   = "titan/runtime-id"
	LabelPullAttempt = "titan/pull-attempt"
	LabelManagedBy   = "app.kubernetes.io/managed-by"
)

var lowerBase32 = base32.NewEncoding("abcdefghijklmnopqrstuvwxyz234567").WithPadding(base32.NoPadding)

// idBytes: the 16 bytes of a Titan id written as a UUID, in the order its hex digits are written.
func idBytes(id string) ([]byte, error) {
	digits := strings.ReplaceAll(strings.ToLower(id), "-", "")
	bytes, err := hex.DecodeString(digits)
	if err != nil || len(bytes) != 16 {
		return nil, fmt.Errorf("%q is not a Titan id (a UUID)", id)
	}
	return bytes, nil
}

// base32Of: the 26 characters of a Titan id in lower-case base32, as the Incus worker names a VM "vm<26>"
// (titan-ops features/vm/design.md#incus-names).
func base32Of(id string) (string, error) {
	bytes, err := idBytes(id)
	if err != nil {
		return "", err
	}
	return lowerBase32.EncodeToString(bytes), nil
}

// NamespaceOf is a tenant's namespace, "t-<32 hex>", the name of its Incus project
// (titan-ops architecture/tenancy-and-admin.md#project-name).
func NamespaceOf(tenantId string) (string, error) {
	bytes, err := idBytes(tenantId)
	if err != nil {
		return "", err
	}
	return "t-" + hex.EncodeToString(bytes), nil
}

// FunctionName is the name of a function's Knative Service, "fn<26>": unique across the cluster, so the function's URL
// fn<26>.fn.<domain> needs no namespace (titan-ops features/ovc-function/design.md#function-url).
func FunctionName(functionId string) (string, error) {
	encoded, err := base32Of(functionId)
	if err != nil {
		return "", err
	}
	return "fn" + encoded, nil
}

// MaxKeyGeneration keeps a keyed revision's name within the 63 characters of a Kubernetes name: "fn<26>-<26>-k999".
const MaxKeyGeneration = 999

// RevisionName is the Knative revision of one function version, "fn<26>-<26>", and the name of the version's Secret. A
// function whose URL has had a key carries the key's generation, "fn<26>-<26>-k<generation>": a new key is a new
// revision of the same version, and a revision's name is fixed once Knative has it
// (titan-ops features/ovc-function/design.md#function-url). Generation 0 is a function that never had a key.
func RevisionName(functionId, versionId string, keyGeneration int) (string, error) {
	if keyGeneration < 0 || keyGeneration > MaxKeyGeneration {
		return "", fmt.Errorf("key generation %d is not from 0 to %d", keyGeneration, MaxKeyGeneration)
	}
	function, err := FunctionName(functionId)
	if err != nil {
		return "", err
	}
	version, err := base32Of(versionId)
	if err != nil {
		return "", err
	}
	name := function + "-" + version
	if keyGeneration > 0 {
		name += "-k" + strconv.Itoa(keyGeneration)
	}
	return name, nil
}

// IsPinned says whether image is a registry, a repository and a digest and nothing else,
// "<registry>/<repository>@sha256:<64 hex>": the form the kubelet reports in node.status.images. A tag beside the
// digest, a Docker Hub name in a short form, or a repository with an upper-case letter (an OCI repository name is
// lower case) would never match that report.
func IsPinned(image string) bool {
	repository, digest, found := strings.Cut(image, "@sha256:")
	if !found || len(digest) != 64 || strings.Trim(digest, "0123456789abcdef") != "" {
		return false
	}
	segments := strings.Split(repository, "/")
	registry := segments[0]
	if len(segments) < 2 || !(strings.ContainsAny(registry, ".:") || registry == "localhost") {
		return false
	}
	if registry == "index.docker.io" || (registry == "docker.io" && len(segments) < 3) {
		return false
	}
	for _, segment := range segments[1:] {
		if segment == "" || segment != strings.ToLower(segment) {
			return false
		}
	}
	return !strings.Contains(segments[len(segments)-1], ":")
}
