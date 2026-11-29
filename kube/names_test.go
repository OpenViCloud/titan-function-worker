package kube

import (
	"strings"
	"testing"
)

const (
	tenantId   = "0b6f4a7e-6c1d-4f2a-9e3b-2d5c8a1f7e90"
	functionId = "5f0e6b2a-1c3d-4e5f-8a9b-0c1d2e3f4a5b"
	versionId  = "a1b2c3d4-e5f6-4789-8abc-def012345678"
	runtimeId  = "7d3c2b1a-0f9e-4d8c-b7a6-958473625140"
)

func TestNamespaceOf_IsTheTenantsProjectName(t *testing.T) {
	got, err := NamespaceOf("0B6F4A7E-6C1D-4F2A-9E3B-2D5C8A1F7E90")
	if err != nil || got != "t-0b6f4a7e6c1d4f2a9e3b2d5c8a1f7e90" {
		t.Fatalf("%q %v", got, err)
	}
}

// The same base32 the Incus worker names a VM with: "vm<26>" there, "fn<26>" here, from the same 16 bytes.
func TestFunctionName_IsFnAnd26Base32Characters_OfTheIdsBytes(t *testing.T) {
	got, err := FunctionName("00000000-0000-0000-0000-000000000001")
	if err != nil || got != "fn"+strings.Repeat("a", 25)+"e" {
		t.Fatalf("%q %v", got, err)
	}
	other, _ := FunctionName(functionId)
	if len(other) != 28 || strings.Trim(other[2:], "abcdefghijklmnopqrstuvwxyz234567") != "" {
		t.Fatalf("%q", other)
	}
}

func TestRevisionName_IsTheFunctionAndTheVersion(t *testing.T) {
	function, _ := FunctionName(functionId)
	got, err := RevisionName(functionId, versionId, 0)
	if err != nil || !strings.HasPrefix(got, function+"-") || len(got) != 28+1+26 {
		t.Fatalf("%q %v", got, err)
	}
}

// A new request starts again at attempt 1, while a pod of the last one may still be terminating: the name differs by
// request too.
func TestPullPodName_DiffersByNodeAttemptAndRound_AndStaysShort(t *testing.T) {
	long := strings.Repeat("n", 253)
	names := map[string]bool{}
	for _, node := range []string{"a", "b", long} {
		for _, attempt := range []string{"r1-1", "r1-2", "r2-1"} {
			for _, round := range []int{1, 2} {
				name, err := Pull{NameId: runtimeId, Attempt: attempt}.PodName(node, round)
				if err != nil || len(name) > 63 || names[name] {
					t.Fatalf("%q %v", name, err)
				}
				names[name] = true
			}
		}
	}
}

func TestIsPinned_IsARepositoryAndADigest_WithNoTag(t *testing.T) {
	digest := "@sha256:" + strings.Repeat("ab", 32)
	for image, want := range map[string]bool{
		"ghcr.io/openvicloud/titan-function-runtimes/go" + digest: true,
		"localhost:5100/fn/t/f" + digest:                          true,
		"ghcr.io/x/go:1" + digest:                                 false,
		"localhost:5100/fn/t/f:v1" + digest:                       false,
		"ghcr.io/x/go@sha256:ab":                                  false,
		"ghcr.io/x/go:latest":                                     false,
		digest:                                                    false,
		"python" + digest:                                         false, // the kubelet reports docker.io/library/python
		"docker.io/python" + digest:                               false,
		"index.docker.io/library/python" + digest:                 false,
		"docker.io/library/python" + digest:                       true,
		"docker.io/x/go" + digest:                                 true,
		"ghcr.io/" + digest:                                       false,
		"localhost:5000" + digest:                                 false,
		"ghcr.io/x/go@sha256:" + strings.Repeat("AB", 32):         false,
		"ghcr.io/OpenViCloud/go" + digest:                         false, // the kubelet never reports an upper-case repository
		"localhost:5100/fn/T/f" + digest:                          false,
	} {
		if got := IsPinned(image); got != want {
			t.Errorf("%s: %v, want %v", image, got, want)
		}
	}
}

func TestNames_OfAnIdThatIsNotAUuid_AreRefused(t *testing.T) {
	for _, bad := range []string{"", "fn-local", "0b6f4a7e-6c1d-4f2a-9e3b-2d5c8a1f7e9", "zz6f4a7e-6c1d-4f2a-9e3b-2d5c8a1f7e90"} {
		if _, err := NamespaceOf(bad); err == nil {
			t.Errorf("namespace of %q", bad)
		}
		if _, err := FunctionName(bad); err == nil {
			t.Errorf("function name of %q", bad)
		}
		if _, err := (Pull{NameId: bad, Attempt: "r-1"}).PodName("a", 1); err == nil {
			t.Errorf("pull pod of %q", bad)
		}
	}
}

// A new key is a new revision of the same version, so Knative takes it (a template that keeps its name is fixed).
func TestRevisionName_AKeyGenerationIsItsSuffix_UpToAThousandMinusOne_AndStaysWithinAKubernetesName(t *testing.T) {
	base, _ := RevisionName(functionId, versionId, 0)
	for generation, want := range map[int]string{1: "-k1", 42: "-k42", 999: "-k999"} {
		got, err := RevisionName(functionId, versionId, generation)
		if err != nil || got != base+want || len(got) > 63 {
			t.Errorf("generation %d: %q %v", generation, got, err)
		}
	}
	for _, generation := range []int{-1, 1000} {
		if got, err := RevisionName(functionId, versionId, generation); err == nil {
			t.Errorf("generation %d: %q, want an error", generation, got)
		}
	}
}
