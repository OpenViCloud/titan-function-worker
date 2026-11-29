package function

import "github.com/OpenViCloud/titan-function-worker/controlplane"

// NewResume: function.resume, a resumed tenant's function back on the public gateway with its schedule running: the
// objects of function.suspend without the label and with suspend false, so the suspension's field manager owns nothing
// that stops the function (suspend.go).
func NewResume(cp *controlplane.Client, cluster Cluster, clusterId string) *Suspension {
	return &Suspension{cp: cp, cluster: cluster, clusterId: clusterId, suspended: false}
}
