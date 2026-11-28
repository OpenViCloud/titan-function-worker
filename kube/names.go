package kube

import (
	"encoding/base32"
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"strings"
)

// SystemNamespace holds the worker and the short pods that pull a runtime image onto each machine.
const SystemNamespace = "titan-function-system"

// The labels the worker puts on what it writes, for the reconciler and the logs to read back: a function's objects
// carry the tenant and the function, its pods the version too, a pull pod its runtime
// (titan-ops features/ovc-function/design.md#k8s-templates).
const (
	LabelTenantId   = "titan/tenant-id"
	LabelFunctionId = "titan/function-id"
	LabelVersionId  = "titan/version-id"
	LabelRuntimeId  = "titan/runtime-id"
	LabelManagedBy  = "app.kubernetes.io/managed-by"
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

// RevisionName is the Knative revision of one function version, "fn<26>-<26>", and the name of the version's Secret.
func RevisionName(functionId, versionId string) (string, error) {
	function, err := FunctionName(functionId)
	if err != nil {
		return "", err
	}
	version, err := base32Of(versionId)
	if err != nil {
		return "", err
	}
	return function + "-" + version, nil
}

// PullPodName is the pod that pulls a runtime image onto one node: "pull-<26>-<8 hex>", the hex a hash of the node,
// the request and its attempt, and the round within that attempt. A pod of an earlier request or attempt may still be
// terminating when the next one starts, and a node may be named up to 253 characters.
func PullPodName(runtimeId, node, request string, round int) (string, error) {
	encoded, err := base32Of(runtimeId)
	if err != nil {
		return "", err
	}
	hash := fnv.New32a()
	fmt.Fprintf(hash, "%s\x00%s\x00%d", node, request, round)
	return fmt.Sprintf("pull-%s-%08x", encoded, hash.Sum32()), nil
}

// IsPinned says whether image is a registry, a repository and a digest and nothing else,
// "<registry>/<repository>@sha256:<64 hex>": the form the kubelet reports in node.status.images. A tag beside the
// digest, or a name the kubelet writes otherwise (Docker Hub's short forms: "python", "docker.io/python",
// "index.docker.io/…" are all reported as docker.io/library/python), would never match that report.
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
		if segment == "" {
			return false
		}
	}
	return !strings.Contains(segments[len(segments)-1], ":")
}
