package command

import "errors"

// permanent is how an error from any package says no retry can fix it, so that package need not import this one
// (controlplane.HTTPError and kube.HTTPError for a refusal).
type permanent interface {
	Permanent() bool
}

type permanentError struct {
	err error
}

func (e *permanentError) Error() string {
	return e.err.Error()
}

func (e *permanentError) Unwrap() error {
	return e.err
}

func (e *permanentError) Permanent() bool {
	return true
}

// Permanent marks err as one no retry can fix: the command fails at once.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

// IsRetryable: every error is worth another lease unless some error in its chain says it is permanent
// (titan-ops architecture/provider-commands.md#retry-on-workflow). An error that says nothing, such as a timeout,
// counts as transient: it may pass next time.
func IsRetryable(err error) bool {
	var answer permanent
	if !errors.As(err, &answer) {
		return true
	}
	return !answer.Permanent()
}
