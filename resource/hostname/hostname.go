// Package hostname runs function.hostname-create and function.hostname-delete: a customer's own hostname routed to a
// function, as a claim and a DomainMapping on the cluster and, when the worker has Cloudflare, a custom hostname on the
// function domain's zone; and it observes them for the function reconciler
// (titan-ops features/ovc-function/design.md#function-custom-domain).
package hostname

import (
	"context"
	"fmt"
	"strings"

	"github.com/OpenViCloud/titan-function-worker/cloudflare"
	"github.com/OpenViCloud/titan-function-worker/kube"
)

// The three states the worker reads of a hostname, the only ones a report or an observation carries.
const (
	// Cloudflare does not see the customer's CNAME to the fallback origin yet.
	StateWaitingForDns = "WaitingForDns"
	// The CNAME is seen and the certificate is not issued yet.
	StateWaitingForCertificate = "WaitingForCertificate"
	StateActive                = "Active"
)

// Cluster is what a hostname needs of the function cluster.
type Cluster interface {
	Apply(ctx context.Context, object kube.Object) error
	Delete(ctx context.Context, path string) error
	ReadDomainClaim(ctx context.Context, hostname string) (kube.ClaimState, error)
	ReadDomainMapping(ctx context.Context, namespace, hostname string) (kube.MappingState, error)
}

// Edge is what a hostname needs of Cloudflare.
type Edge interface {
	Find(ctx context.Context, hostname string) (*cloudflare.CustomHostname, error)
	Create(ctx context.Context, hostname string) (cloudflare.CustomHostname, error)
	Delete(ctx context.Context, id string) error
}

// Parts are where a hostname lives. Edge is nil when the worker has no Cloudflare (dev): only the cluster part is made,
// and a hostname whose cluster part is there is Active.
type Parts struct {
	Cluster Cluster
	Edge    Edge
}

// badCommandError: a command this worker cannot run as written, whatever the cluster or Cloudflare does.
type badCommandError struct{ err error }

func (e badCommandError) Error() string   { return e.err.Error() }
func (e badCommandError) Unwrap() error   { return e.err }
func (e badCommandError) Permanent() bool { return true }

func badCommand(err error) error { return badCommandError{err: err} }

// claimTakenError: the name is claimed for another namespace. The control plane holds a name on one function only, so
// this is a claim left behind; another lease would meet it too.
type claimTakenError struct{ hostname, namespace string }

func (e claimTakenError) Error() string {
	return fmt.Sprintf("the hostname %s is claimed for namespace %s", e.hostname, e.namespace)
}
func (e claimTakenError) Permanent() bool { return true }

// checkHostname refuses a name the control plane would not send: a DNS name of two labels or more, lower case, each
// label 1 to 63 letters, digits or hyphens not at either end, 253 characters at most. It is also the name of the claim
// and the mapping, which Kubernetes takes as written.
func checkHostname(hostname string) error {
	labels := strings.Split(hostname, ".")
	if len(hostname) > 253 || len(labels) < 2 {
		return badCommand(fmt.Errorf("%q is not a hostname of two labels or more, 253 characters at most", hostname))
	}
	for _, label := range labels {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return badCommand(fmt.Errorf("%q has an empty, long or hyphen-ended label", hostname))
		}
		for _, c := range label {
			if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
				return badCommand(fmt.Errorf("%q has a character other than a lower-case letter, a digit, a hyphen or a dot", hostname))
			}
		}
	}
	return nil
}

// stateOf: the CNAME first, then the certificate. No custom hostname to read (no Cloudflare) is Active.
func stateOf(custom *cloudflare.CustomHostname) string {
	if custom == nil {
		return StateActive
	}
	if custom.Status != "active" {
		return StateWaitingForDns
	}
	if custom.SslStatus != "active" {
		return StateWaitingForCertificate
	}
	return StateActive
}

// seen is what the worker reads of one hostname in namespace.
type seen struct {
	claimOurs   bool
	mapping     kube.MappingState
	custom      *cloudflare.CustomHostname
	edgeChecked bool
}

// exists: every part is there: the claim gives the name to namespace, the mapping is there, and so is the custom
// hostname when the worker has Cloudflare.
func (s seen) exists() bool {
	return s.claimOurs && s.mapping.Exists && (!s.edgeChecked || s.custom != nil)
}

// anyLeft: some part of the hostname that a delete removes is still there.
func (s seen) anyLeft() bool {
	return s.claimOurs || s.mapping.Exists || s.custom != nil
}

func (s seen) state() string {
	if !s.edgeChecked {
		return StateActive
	}
	return stateOf(s.custom)
}

func read(ctx context.Context, parts Parts, namespace, hostname string) (seen, error) {
	claim, err := parts.Cluster.ReadDomainClaim(ctx, hostname)
	if err != nil {
		return seen{}, fmt.Errorf("read the claim of %s: %w", hostname, err)
	}
	mapping, err := parts.Cluster.ReadDomainMapping(ctx, namespace, hostname)
	if err != nil {
		return seen{}, fmt.Errorf("read the mapping of %s: %w", hostname, err)
	}
	read := seen{claimOurs: claim.Exists && claim.Namespace == namespace, mapping: mapping}
	if parts.Edge != nil {
		read.edgeChecked = true
		if read.custom, err = parts.Edge.Find(ctx, hostname); err != nil {
			return seen{}, fmt.Errorf("read the custom hostname %s: %w", hostname, err)
		}
	}
	return read, nil
}

// remove takes every part of hostname away; a part already gone is skipped, and a claim of another namespace is not
// this hostname's, so it stays.
func remove(ctx context.Context, parts Parts, namespace, hostname string) error {
	if err := parts.Cluster.Delete(ctx, kube.DomainMappingPath(namespace, hostname)); err != nil {
		return fmt.Errorf("delete the mapping of %s: %w", hostname, err)
	}
	claim, err := parts.Cluster.ReadDomainClaim(ctx, hostname)
	if err != nil {
		return fmt.Errorf("read the claim of %s: %w", hostname, err)
	}
	if claim.Exists && claim.Namespace == namespace {
		if err := parts.Cluster.Delete(ctx, kube.DomainClaimPath(hostname)); err != nil {
			return fmt.Errorf("delete the claim of %s: %w", hostname, err)
		}
	}
	if parts.Edge == nil {
		return nil
	}
	custom, err := parts.Edge.Find(ctx, hostname)
	if err != nil {
		return fmt.Errorf("read the custom hostname %s: %w", hostname, err)
	}
	if custom != nil {
		if err := parts.Edge.Delete(ctx, custom.Id); err != nil {
			return fmt.Errorf("delete the custom hostname %s: %w", hostname, err)
		}
	}
	return nil
}

// RemoveAll takes every hostname of a function away, for its delete: the names the control plane sent, each checked.
func RemoveAll(ctx context.Context, parts Parts, namespace string, hostnames []string) error {
	for _, hostname := range hostnames {
		if err := checkHostname(hostname); err != nil {
			return err
		}
		if err := remove(ctx, parts, namespace, hostname); err != nil {
			return err
		}
	}
	return nil
}

// AllGone says whether no part of any of hostnames is left, for the give-up of a function's delete.
func AllGone(ctx context.Context, parts Parts, namespace string, hostnames []string) (bool, error) {
	for _, hostname := range hostnames {
		if err := checkHostname(hostname); err != nil {
			return false, err
		}
		read, err := read(ctx, parts, namespace, hostname)
		if err != nil {
			return false, err
		}
		if read.anyLeft() {
			return false, nil
		}
	}
	return true, nil
}
