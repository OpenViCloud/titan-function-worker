# titan-function-worker — OpenViCloud's worker on the function cluster

The worker of OVC Function, OpenViCloud's function service: it runs inside the function cluster (Kubernetes, with Kata
Containers on Firecracker and Knative Serving), leases the function service's commands from the control plane
([OpenViCloud/titan-control-plane](https://github.com/OpenViCloud/titan-control-plane)) and is the one component that
writes that cluster's Kubernetes API. The design is titan-ops features/ovc-function/design.md#components.

Each command kind belongs to exactly one worker: this one leases the kinds of the function service (`function.*`,
`function-runtime.*`); [OpenViCloud/titan-incus-worker](https://github.com/OpenViCloud/titan-incus-worker) leases every
other kind (titan-ops architecture/provider-commands.md#provider-command-table).

What it runs today:

| Kind | What the worker does |
|---|---|
| `function-runtime.sync` | Pulls one runtime image of [OpenViCloud/titan-function-runtimes](https://github.com/OpenViCloud/titan-function-runtimes), pinned by digest, onto every Ready node: a short pod per node that lacks it, pinned to the node and run in the `kata-fc` RuntimeClass (so the layers land on devmapper, where a function image built on them finds them); once each node's kubelet reports the image (`node.status.images`), or the node's pull pod of this attempt pulled it and the kubelet lists, under any name, its digest or the one of the pod's `imageID` (the kubelet lists at most five names per image id, and the same code compressed to other bytes is another digest of one image id), the pods go and the request ends `Done`. No pod stays to hold the image |
| `function.deploy` | Makes one version of a function the one it serves: applies the tenant's namespace (template 1), pulls the function image onto every Ready node the same way (its pull pods run `/titan-pull-only`, a path no image has, so the customer's code never starts in the system namespace), applies the version's immutable Secret (its environment variables, and the values of its secrets, which it reads from the control plane's `GET /internal/functions/{functionId}/versions/{versionId}/secret-values` only when the version has secrets; and `TITAN_KEY_SHA256` when the payload's optional `key {generation, sha256}` has a hash: a generation above 0 makes the revision, and the Secret named as it, `fn<26>-<26>-k<generation>`, so a new key is a new revision of the same version) and, unless the Service's template already names the version's revision (Knative's webhook refuses that template applied again), its Knative Service (template 2); once the version's revision is Ready and the one the Service serves, applies its CronJob (template 3) when the version has a schedule, or deletes the function's CronJob when it has none, and ends `Done` with the Service's name `fn<26>`. The payload's optional `cronTimeoutSeconds` (absent or 0 is `timeoutSeconds`; below 0 the command fails for good) is how long a run of the CronJob may last (`activeDeadlineSeconds` of its Job, and `TITAN_TIMEOUT_SECONDS` of its container); the URL keeps `timeoutSeconds`. The payload's optional `minInstances` (absent is 0; below `maxInstances`, else the command fails for good) is the template's `min-scale`; a deploy that runs while the Service is cluster-local (a suspended tenant's) takes the new revision's kept instances off again. Deploying an older version applies that version's templates again |
| `function.delete` | Removes the function's own hostnames that the payload's optional `hostnames` names (each as `function.hostname-delete` does), then deletes the function's Knative Service, its CronJob, any pull pod of it and whatever else of its Secrets, Revisions, Jobs and hostname objects carries its label, and ends `Done` once a read finds none of these kinds; a pod still ending goes with its owner; the tenant's namespace stays |
| `function.suspend` | A suspended tenant's function: labels its Knative Service `networking.knative.dev/visibility: cluster-local` (off the public gateway; it still answers inside the cluster) and sets its CronJob's `suspend`, each only when the cluster has it, then ends `Done`. It applies as its own field manager, `titan-function-worker-suspension`, so a deploy that applies the function's templates again keeps what it set; a deploy that makes the CronJob of a function whose Service is cluster-local suspends it. A function that has a revision serving, whose template or whose serving Revision keeps instances (`min-scale` above 0), has that Revision's `min-scale` set to 0, so no instance is kept while the tenant is suspended; a Revision that cannot be read (it is read only when the template keeps none) fails the command. A run already started goes on |
| `function.resume` | The same objects without the label, with `suspend: false`, and, when the template keeps instances, the serving Revision's `min-scale` set to the template's again: the function is back on the public gateway, its schedule runs and its kept instances come back |
| `function.hostname-create` | A customer's own hostname for a function: a `ClusterDomainClaim` named by the hostname that gives it to the tenant's namespace (a claim of another namespace fails the command for good), a `DomainMapping` of that name in the namespace that points at the function's Knative Service, a wait until the mapping is Ready, then, with Cloudflare set, the custom hostname on the zone (a DV certificate checked over HTTP), found again rather than added twice; ends `Done` with the state it reads: `WaitingForDns` until Cloudflare sees the customer's CNAME, `WaitingForCertificate` until the certificate is issued, then `Active` (`Active` at once without Cloudflare) |
| `function.hostname-delete` | Deletes the hostname's mapping, its claim (only one that gives the name to the tenant's namespace) and, with Cloudflare set, its custom hostname, skipping each part not there, and ends `Done` |

A reconciler reads the cluster every `RECONCILE_INTERVAL` and reports, for each runtime the control plane knows in the
cluster, whether every Ready node has its image (`exists`), and for each function, whether it is in its tenant's
namespace as Titan made it, only when that differs from what the control plane recorded: its Knative Service and, when
the control plane sends what the function should be (no operation waits on it), its CronJob (there, with that schedule
and version, and suspended with the tenant; none when the version has no schedule), its Service's visibility and the
revision the Service serves (`latestReadyRevisionName` named for the running version and the key generation the control
plane sends; not compared when it sends no `keyGeneration` or the Service has no Ready revision) and that revision's
`min-scale` (keeps no instance while the tenant is suspended, keeps instances when the template does while it is not; only
keeping or not keeping is compared): a key change or deploy that gave up and became Ready later, or a suspend or resume
that gave up half way, makes the function not found. On the same pass it reports, for each hostname of the function,
whether every part is there (the claim for the tenant's namespace, the mapping, and with Cloudflare set the custom
hostname) and its state, only when that differs from what the control plane recorded; a hostname not there whose state
the control plane does not know is not reported.

With a log store set (`VICTORIALOGS_*`), a loop of its own reads every `RUNS_INTERVAL` the Jobs of the worker's CronJobs:
each run the Job controller stopped at its deadline (`DeadlineExceeded`) gets one line in its function's log, stream
`titan`, written to VictoriaLogs (`victorialogs/`), then the annotation `titan/run-logged` on its Job, so the line is
written once. A run killed at its timeout prints nothing itself.

Every ten minutes, and once at the start, a loop of its own removes what is left of deleted functions: it lists the
objects that carry a function's label, of the kinds `function.delete` removes, pods aside (metadata alone, so no
Secret's value is read), asks the control plane for the state of those functions (`GET
/internal/reconcile/functions/states`) and deletes the objects of the ones it records as `Deleted`, each only while it
is still as it was read. A function in any other state, or that the control plane does not know, is left alone; the
second is logged (titan-ops features/ovc-function/design.md#leftover-sweep).

Every minute another loop lists the pods of every function that are `Running` (a pod being deleted still is: its microVM is
held until it is gone; pull pods and the pods of cron runs are not counted) and sends the control plane one batch, `POST
/internal/clusters/{clusterId}/function-usage`: for each function and memory limit, how many instances are alive, plus the
minutes of the cron runs that ended in the minute before: a run is billed when its Job ends, for the time its container ran
rounded up to the minute and one at least. A run stopped at its deadline with no pod left is billed for the deadline; a run
whose time cannot be read (a pod is left that shows the code never started, or no pod is left and the Job did not stop at its
deadline) is not billed. If the cluster's pods or runs cannot be read, the cycle sends nothing. The batch is stamped with the
minute it falls in, and the control plane's meter bills one minute of each instance a batch counts (titan-ops
features/ovc-function/design.md#function-billing). A cluster with no instance still sends its batch, with no count: the
control plane reads it as the count being alive (titan-ops features/billing/metering/design.md#meter-liveness). The interval
is not a setting.

`kube/manifest.go` also holds the three templates every function object on the cluster comes from
(titan-ops features/ovc-function/design.md#k8s-templates): a tenant's namespace with its NetworkPolicies, ResourceQuota,
LimitRange and ServiceAccount; a function with an HTTP trigger as a Knative Service; a function with a cron trigger as
a CronJob, whose runs get `TITAN_JOB_NAME`, the name of the run's Job, from which an adapter that reads it takes the
scheduled time (an older runtime image ignores it and takes the minute it starts). `function.deploy` uses
the three. `kube/testdata/*.json` is what they make, with the pull pods and a version's Secret.

## Run

The worker runs in a pod of the function cluster, under a ServiceAccount that may list nodes and the pods of every namespace; get, create, patch,
delete and delete as a collection the pods of the `titan-function-system` namespace; create and patch namespaces and,
in them, the objects of template 1; and, in every namespace, get, list, create, patch and delete (also as a collection) what a function is made
of: Secrets, Knative Services, Revisions and DomainMappings, ClusterDomainClaims, CronJobs and Jobs. It reaches the API server through the
pod's own ServiceAccount (`KUBERNETES_SERVICE_HOST`, the mounted token and CA).

| Variable | Default | |
|---|---|---|
| `CP_BASE_URL` | required | The control plane, for `/internal` |
| `CP_INTERNAL_TOKEN` | required | Sent as `X-Internal-Token` |
| `FUNCTION_CLUSTER_ID` | required | The id of this cluster among the control plane's function clusters; a command for another cluster fails for good |
| `HEALTH_ADDR` | `:8080` | `/healthz` answers `ok` |
| `POLL_INTERVAL` | `2s` | How often each idle command slot asks for a command |
| `COMMAND_SLOTS` | `4` | How many commands run at once; the control plane gives one tenant's function commands one at a time (titan-ops features/provider/design.md#tenant-lane) |
| `RECONCILE_INTERVAL` | `2m` | How often the reconciler reads the cluster |
| `VICTORIALOGS_URL`, `VICTORIALOGS_USERNAME`, `VICTORIALOGS_PASSWORD` | none | The function cluster's VictoriaLogs and its Basic Auth: all three, or none (no run's stop is written) |
| `CLOUDFLARE_API_TOKEN`, `CLOUDFLARE_ZONE_ID` | none | The Cloudflare zone of the function domain and a token that edits its custom hostnames: both, or neither (a hostname is then only claimed and mapped on the cluster) |
| `RUNS_INTERVAL` | `30s` | How often the runs of the CronJobs are read: template 3 keeps five runs of each kind and a Job goes 300 s after it ended, so a run's Job may be gone five minutes after it failed |
| `POD_CIDRS`, `SERVICE_CIDRS`, `NODE_CIDRS` | required | The cluster's pod, service and node ranges, comma-separated: a tenant's pod may not reach them (template 1's egress). Each family of the pods needs its service and node range |

Image: `ghcr.io/openvicloud/titan-function-worker:<full commit sha>`, linux/amd64, published from `main` once the tests
pass; the CI run's summary carries its digest.

## Layout

| Path | Role |
|---|---|
| `main.go` | The one place that knows every package: routes each command kind and starts the command loop, the reconciler, the count of the instance-minutes (instances alive and cron runs), the sweep of what deleted functions left and, with a log store, the loop of the runs |
| `loop/command`, `loop/reconcile` | Lease, retry and log each command · the reconcile cycle in this worker's cluster; know no resource |
| `resource/<resource>/` | One resource each: a file per verb, its report and its reconciler; `resource/function/runs.go`, the line of each run stopped at its timeout, `resource/function/usage.go`, the count of the instance-minutes, and `resource/function/sweep.go`, the removal of what deleted functions left, are passes on an interval, not commands |
| `kube/` | The port to the API server (server-side apply as `titan-function-worker`, a suspension as `titan-function-worker-suspension`), and every name and manifest Titan puts on the cluster |
| `controlplane/` | Calls the control plane's `/internal` |
| `victorialogs/` | Writes lines into the function cluster's VictoriaLogs |
| `cloudflare/` | Adds, reads and deletes the custom hostnames of the function domain's Cloudflare zone |
| `contract/` | The control plane's list of command kinds, and the commit it was copied from |
| `testsupport/` | A fake control plane and a log capture, for tests only |

A package imports only along its role (`TestPackageDependencies_FollowTheRoles`): `loop` knows no resource, `kube` and
`controlplane` know neither, and a resource uses another only through an edge named with its reason (`resource/function`
pulls with `resource/runtime`'s loop, and `resource/function` removes and observes a function's hostnames with
`resource/hostname`); `victorialogs` and `cloudflare` know neither, and only `main` and `resource` import them (titan-ops architecture/worker-structure.md#worker-layout). Each command logs
`commandId`, `leaseId`, `kind`, `key`, `clusterId`, `attempt` and `maxAttempts`; no token, password or Secret is logged, nor a
payload whole (a pull logs the image it pulls), nor a secret's value: the API server's answer to a Secret it refuses is
not kept in the error either, since it can quote the Secret.

## Development

```sh
go test ./...
go build -o function-worker .
go test ./kube -update   # rewrite kube/testdata/*.json from the templates, then read the diff
```

`contract/ProviderCommandKinds.cs` is a verbatim copy of the control plane's list of command kinds, and
`contract/SOURCE` names the control plane commit it was copied from. A test fails when a kind of the function service in
that copy has no route here, and another when a route here is not a kind of the function service. The control plane
change that adds the first function kind also makes its CI job `worker-kinds` run the first one, with the control
plane's own kinds, against this repository's `main`: from then on a control plane change adding a function kind this
repository does not route yet fails its check.
To take a newer list:

```sh
scripts/sync-kinds.sh <control-plane commit, tag or branch>
```

## License

MIT — see [LICENSE](LICENSE).
