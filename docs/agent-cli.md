# The agent commands: Operations, approvals, the inventory and the model checks

`hpcburst scale`, `end`, `release`, `confirm`, `approvals`, `approve` and `operation` drive HBEP-10's Operations and Approvals without YAML, `hpcburst inventory` reads what the framework holds, and `hpcburst check` runs the model checks against a deployment that is served. Each takes `--json` for agents. This page is the contract of those commands: what they send, what they print, and the shape of the JSON. The package is `internal/agentcli`; the inventory's lister and printer are in `internal/inventory`, and the checks are `internal/modelcheck`.

## The commands

| Command | What it does |
|---|---|
| `hpcburst scale <md> --instances N` | creates a `Scale` Operation for the ModelDeployment, waits for its plan, prints it, and asks to confirm |
| `hpcburst end <md> [--delete]` | the same for an `End`; `--delete` removes the ModelDeployment |
| `hpcburst end <md> --now` | no Operation: sets `spec.endTime` to now when it is unset or later and the deployment's end is not recorded, never later, and writes nothing otherwise; prints, or with `--json` returns, `{"schemaVersion", "modelDeployment", "written", "endTime", "why"}` (HBEP-7, The recorded end) |
| `hpcburst reopen <md>` | no Operation: names the deployment's recorded end (`status.ended.time`) in the reopen annotation, so the controller clears the record and the deployment follows its spec again (beta; HBEP-7, The recorded end); refuses, with exit 1 and the fix on stderr, a serving window's end, which is final, and a `spec.endTime` that has passed, which a reopen would end again at once; writes nothing when nothing is recorded or the end was already reopened. Like `end --now`, it is for a caller who may edit the ModelDeployment: an agent identity (one made by `hpcburst identity add`) is refused, since the capacity guard lets it edit only the purpose annotation, and the host's operator identity (the admin kubeconfig) can reopen; prints, or with `--json` returns, `{"schemaVersion", "modelDeployment", "written", "reopen", "why"}` (HBEP-7, The recorded end) |
| `hpcburst release <allocation>...` or `-l <selector>` | the same for a `Release`, one Operation per ModelDeployment the Allocations belong to |
| `hpcburst confirm <operation> --plan <id>` | confirms the plan with that ID |
| `hpcburst approvals [-A]` | lists the Operations the caller may approve and has not approved yet |
| `hpcburst approve <operation> --plan <id>` | approves the plan with that ID |
| `hpcburst operation <name>` | shows the plan, the phase, the conditions and the per-target report |
| `hpcburst inventory [-n NS \| -A] [--owner USER]` | one read-only query: every ModelDeployment, Allocation and Instance the caller can read, each Provider's last read, and the Operations waiting for approval (see [The inventory](#the-inventory)) |
| `hpcburst check <md> --front <url> --key-file <file> [--images] [--hub-token-file <file>] [--timeout <duration>]` | runs the model checks against a deployment that is already served, and gives a verdict: PASS, FAIL or UNKNOWN (see [`hpcburst check`](#hpcburst-check)) |

`scale`, `end` and `release` also take `--key`, `--purpose`, `--timeout` (default `2m`), `-n` (the namespace) and `--json`. Every command takes `--kubeconfig`, `-n` and `--json`. A positional argument may come before or after the flags.

Exit codes: `0` success, `1` a refusal or a failure (the reason is on stderr), `2` a usage error. `hpcburst check` adds `3`, UNKNOWN, which is no pass and no failure (see [its section](#hpcburst-check)).

## The credential

Every command acts as the caller, with the caller's own kubeconfig.

- The kubeconfig is `--kubeconfig`, else `$KUBECONFIG`, and nothing else: never `~/.kube/config`, never the in-cluster configuration, never the launcher's state directory. With neither set, the command exits 2 and names both. `$KUBECONFIG` names one file.
- One SelfSubjectReview gives the caller's user name and groups. They become an Operation's `spec.owner` and an Approval's `spec.approver`, exactly.
- A ServiceAccount of `hpcburst-system`, which is a controller's identity, is refused with exit 1: a controller's credential is outside the capacity guard, so use your own identity.
- An identity outside the group `system:serviceaccounts:hpcburst-agents` is allowed, and the command prints `acting as <user>, outside the capacity guard` on stderr. This is the person with the admin kubeconfig, who passes it explicitly.
- The namespace is `-n`, else the kubeconfig's current context namespace, else `default`.

## Creating an Operation: `scale`, `end`, `release`

- **The name** is `--key` (for `release`, a prefix: see below), else `op-` and 10 random characters of `[a-z0-9]`. It is printed before the create (on stderr with `--json`), so an agent that is killed mid-call can find the Operation. A key must be a DNS-1123 subdomain, at most 253 characters.
- **Idempotency.** The name is the key. When the Operation exists, the CLI compares it with the request: the action, the ModelDeployment, the parameters and the owner. An absent `end` block equals `{delete: false}`, and a release's Allocation names are a set. The purpose is not compared. A match continues with the existing Operation, and a mismatch exits 1 with `Operation <name> exists with a different request`.
- **The wait.** The CLI waits for `status.plan`, up to `--timeout`. A `Refused` Operation prints its condition's message and exits 1.
- **Confirmation.**
  - With a terminal on stdin and stdout, and no `--json`, it asks `confirm plan <id>? [y/N]`. On `y` it confirms as `confirm` does, waits until the controller has recorded the confirm (`status.observedGeneration` reaches the generation the confirm gave the spec), and prints the phase, the Executable condition's reason and message, and, when the Operation waits, who must approve. It never waits out `--timeout` only because the phase did not move. Any other answer confirms nothing and exits 0.
  - Without a terminal, or with `--json`, it prints the plan and the line `confirm with: hpcburst confirm <name> --plan <id>`, then exits 0 with nothing confirmed. There is no `--yes`.
- **`release`.** It reads each named Allocation and groups them by `spec.modelDeploymentRef.name`, never by the `model-deployment` label, which a long name shortens. Named Allocations go into `release.allocations` (at most 64 per ModelDeployment); with `-l` the selector goes into `release.selector`, and the controller keeps only the Allocations of the Operation's own ModelDeployment. A selector that matches nothing exits 1 and creates nothing. For `release`, `--key K` is a prefix, never the whole name: each Operation is named `K-` and the first 8 hex characters of the SHA-256 of its ModelDeployment's name, even when the selection covers one ModelDeployment. The name then does not depend on how many ModelDeployments the selection covers, so a retry never makes a new Operation under another name. Each name is printed before its create. A retry of the same `release` by names recovers the Operations an earlier call made under the key before it looks for the Allocations: an Operation of the caller's, so named, whose Allocations are all among the names given. Only a name that no such Operation covers must still exist, so a retry works after one deployment's Operation has finished and its Allocation is gone. An Operation that holds an Allocation the command does not name is another request, and the key's name is then taken. A retry by selector continues on the Operations of the deployments that still have a matching Allocation; once none matches, it exits 1 and creates nothing. `scale` and `end` keep `K` exactly. A name past 253 characters is refused before anything is created.

## Confirm and approve

- `confirm` reads the Operation, requires `status.plan.id` to equal `--plan` and the phase to be `Planned` (a `Refused`, `Stale`, `Done` or running Operation is refused with its condition's message, and nothing is written), and updates `spec.confirm.planID` with the resourceVersion it just read. On a conflict it reads again and retries, at most 5 times, only while the plan ID is still `--plan`. If the ID changed it exits 1 and prints the new plan; it never confirms a plan the caller has not seen. An Operation already confirmed with the same ID exits 0, and one confirmed with another ID exits 1. It writes nothing but the Operation.
- `approvals` lists the Operations in `AwaitingApproval` with a target that needs approval under a policy naming the caller (its user, one of its groups, or its ServiceAccount) and no Approval yet from the caller for the current plan ID. `-A` lists every namespace.
- `approve` exits 1 when the plan ID differs, when the phase is not `AwaitingApproval`, or when the caller is an approver of no policy that applies to a target needing approval; the message names those policies and their approvers. There is no override: the controller still counts an Approval only under a policy that names its approver, so this refusal is a convenience and the controller's count is the authority. Otherwise it creates the Approval, named by the Operation's name cut to 242 characters (without a trailing `.` or `-`), `-`, and the first 10 hex characters of the SHA-256 of the user name, a newline and the plan ID. An Approval that exists with the same spec exits 0.

## `--json`

The output is the CLI's own structure, never the Kubernetes object. Every output carries `"schemaVersion": 1`; a change that breaks a field raises it. Times are RFC 3339 in UTC (`2026-11-20T09:00:00Z`), durations are Go duration strings (`1h30m0s`), and a field that is empty is left out. Errors go to stderr as text, with a non-zero exit, with one exception: `confirm` prints the new plan on stdout when the plan changed under it.

### Envelopes

| Command | Output |
|---|---|
| `scale`, `end`, `release` | `{"schemaVersion": 1, "operations": [Operation, ...]}`, one per Operation the command made or found |
| `operation` | `{"schemaVersion": 1, "operation": Operation}` |
| `confirm` | `{"schemaVersion": 1, "result": "confirmed" \| "alreadyConfirmed" \| "planChanged", "operation": Operation}` |
| `approvals` | `{"schemaVersion": 1, "operations": [Approvable, ...]}` |
| `approve` | `{"schemaVersion": 1, "result": "approved" \| "alreadyApproved", "approval": Approval}` |
| `inventory` | the [Inventory](#inventory-json) |
| `check` | `{"schemaVersion": 1, "check": Check}` (see [`check --json`](#check---json)) |

### Operation

| Field | Meaning |
|---|---|
| `name`, `namespace` | the Operation |
| `action` | `Scale`, `End` or `Release` |
| `modelDeployment` | the ModelDeployment's name |
| `scale` | `{"instances": N}`, on a `Scale` |
| `end` | `{"delete": bool}`, on an `End`; an Operation with no `end` block shows `false` |
| `release` | on a `Release`: `{"allocations": [name, ...]}` or `{"selector": "<label selector>"}` |
| `owner` | the requester's user name |
| `purpose` | the purpose annotation, when set |
| `confirmedPlan` | the plan ID the owner confirmed, when confirmed |
| `phase` | `Planning`, `Planned`, `AwaitingApproval`, `Executing`, `Done`, `PartlyFailed`, `Stale` or `Refused` |
| `conditions` | the status conditions, each `{"type", "status", "reason", "message", "lastTransitionTime"}` |
| `plan` | the Plan, once the controller wrote one |
| `targets` | the report: one outcome per committed target (below) |
| `finishedAt` | when the Operation finished, when it did |
| `confirmWith` | `hpcburst confirm <name> --plan <id>`, on an unconfirmed Operation that has a plan |

A target outcome is `{"kind", "name", "uid", "state", "reason", "message", "lastTransitionTime"}`. `state` is `NotStarted`, `Done` or `Failed`; `reason` and `message` say why a target failed.

### Plan

| Field | Meaning |
|---|---|
| `id` | the plan's ID, opaque: quote it, never parse it |
| `observedAt` | when the controller read the state the plan describes |
| `modelDeployment` | `{"name", "uid", "generation"}` |
| `targets` | the Plan targets |

A plan target is `{"kind", "name", "uid", "provider", "effect", "needsApproval", "approvalRule", "policies", "cost", "estimate"}`.

- `kind` is `Allocation`, `Instance` or `ModelDeployment`; `effect` is one of `CancelPending`, `DrainInstance`, `DrainLastReady`, `EndStarting`, `ReleaseKept`, `ReleaseStarted`, `Keep`, `SetEndTime` and `DeleteDeployment`.
- `policies` lists each ApprovalPolicy that applies to a target that needs approval: `{"name", "approvers": [Approver, ...]}`. An approver is `{"user": "..."}`, `{"group": "..."}` or `{"serviceAccount": {"namespace": "...", "name": "..."}}`.
- `cost` is present on a target that lowers capacity. `estimate` is present on a target that has both a `cost` and a `provider`: a target with no Provider, such as a ModelDeployment, can have no estimate.

### Cost

Each field is left out when it does not apply to the target.

| Field | Meaning |
|---|---|
| `note` | words for what is given up where no figure applies |
| `leaseLeft` | a started Allocation's hard end minus the plan's `observedAt`: a Figure with `duration` |
| `gpuHoursLeft` | the GPU-hours that leaves: a Figure with `gpuHours`, a decimal string such as `"36.0"` |
| `queueAge` | a pending Allocation's age in the queue: a Figure with `duration` |
| `startEstimate` | a pending Allocation's own estimate of its start: a Figure with `time`, always `advisory` |
| `lastReady` | `true` when the target is the deployment's last ready Instance: the model serves nothing on its own capacity until a new Allocation starts and its Instance is ready |
| `queueWaits` | the Provider's observed waits: `{"median", "p90", "max", "count", "observedAt"}`, or `{"unknown": "<reason>", "observedAt": ...}` |
| `startToReady` | the class's last start-to-ready time: a Figure with `duration` |

A **Figure** is one value (`duration`, `time` or `gpuHours`) or `unknown`, plus `observedAt` (when its inputs were read) and `advisory` (`true` on an estimate). **An unknown figure is `{"unknown": "<reason>"}`, with its `observedAt`; it is never a zero.** A figure is a snapshot at its `observedAt`: it is not recomputed, so read its age from it.

The plan's own `cost.estimateNow` is not shown. It stays unknown in the plan, and the `estimate` of the target replaces it.

### Estimate

The estimate is Slurm's advisory start time for the same job submitted now. It has three states, derived by the CLI.

```json
{"state": "known" | "pending" | "unknown", "time": "...", "unknown": "...", "observedAt": "...", "age": "...", "advisory": true}
```

- `known`: `time` is the estimate, `observedAt` is when it was read, and `age` is now minus that.
- `pending`: no estimate yet, and the plan is at most 60 s old.
- `unknown`: `unknown` says why.

`advisory` is always `true`: estimates swing by hours (HBEP-4, Risks). In the text output the same states read `estimate: <time> (advisory, read <age> ago)`, `estimate: pending` and `estimate: unknown: <reason>`.

#### The rule, for a reader of the API

An estimate entry belongs to a plan ID, a Provider and the targets it covers, and holds either a start time or an unknown reason, with the time it was read. For one target of a plan, observed at `plan.observedAt`, at a time `now` read once:

1. An entry for another plan ID is ignored, and so is an entry of another Provider, and an entry that lists targets and not this one.
2. With no entry, the estimate is `pending` while `now - plan.observedAt` is at most 60 s, and `unknown` with the reason `no estimate within 60 s` after that.
3. An entry that carries an unknown reason is a final `unknown` with that reason. It is never `pending`, whatever its age.
4. Otherwise the estimate is `known`: the entry's time, `advisory`, with its age, `now` minus the entry's read time.

With several entries for one target the latest read wins. The entries are the Operation's `status.estimates[]`, which each Provider's controller writes (HBEP-4, `Estimate`): `provider`, `planID`, `shape`, `targets` (the plan targets' UIDs) and `start`, with `start.time` or `start.unknown`, and `start.observedAt`, the time it was read. An Operation the controller has not written to has none, so every estimate then reads `pending` and then `unknown`.

### Approvable (`approvals`)

`{"namespace", "name", "action", "modelDeployment", "owner", "planID", "targets", "approveWith"}`. Each of `targets` is `{"kind", "name", "effect", "policies": [name, ...]}`: a target that needs approval and the policies that name the caller. `approveWith` is `hpcburst approve <name> --plan <id>`.

### Approval (`approve`)

`{"name", "namespace", "operation", "planID", "approver": {"user", "groups"}}`. `approver` is what the API server reported for the caller.

## The inventory

`hpcburst inventory [-n NS | -A] [--owner USER] [--json]` is one query that reads the API and stores nothing. It lists what the caller can read, in four lists and a view of the Providers (HBEP-10, Inventory): every ModelDeployment, Allocation and Instance with its owner and purpose, the Allocations with their phase, Provider, hard end, retention and idle anchor, each Provider's last successful read with its age, the Operations in `AwaitingApproval`, and, from the front's routing record, whether the front routes to each Instance and how many of each deployment's Instances are eligible (beta; [below](#the-fronts-routing)). The package is `internal/inventory`: a lister that reads through the caller's client and returns rows, and a printer that turns rows into text or JSON. It takes the credential of every command above (`--kubeconfig`, else `$KUBECONFIG`, a controller's credential refused) and sends only reads: `list` calls, one `get` by name of the routing record and one of the front's heartbeat `Lease`, and the one SelfSubjectReview that says who the caller is.

- **Scope.** `-n` names the namespace, else the kubeconfig's current context namespace, else `default`. `-A` lists every namespace, with one cluster-wide list per kind; the API server answers it only for a caller allowed to list that kind cluster-wide, and refuses it otherwise (exit 1, naming the kind). `-n` and `-A` together exit 2. Providers and PlatformProfiles have no namespace and are always read whole.
- **`--owner USER`.** It selects by owner and leaves the rest of the query as it is. ModelDeployments are those whose owner annotation equals `USER`. Allocations and Instances are those with the label `hpcburst.groundnuty.github.io/owner-hash` equal to `u-` and the first 12 hex characters of the SHA-256 of `USER`, sent to the API server as a label selector. The marker below needs every Instance in scope, so with `--owner` the command also reads the Instances without the selector, and shows only the selected ones. Operations are those whose `spec.owner` is `USER`. Providers are not owned and are all listed. An empty `USER` exits 2. A ModelDeployment with no owner annotation is listed in the full view with its owner `unknown`, and only `--owner` leaves it out (`@hpc-burst-science-agent`, 17 Nov 2026, #662, S5). Allocations and Instances that the lifecycle controller created before it began to copy the owner carry no label and no annotation, so they read `unknown` and `--owner` leaves them out: nothing is backfilled, and each is replaced in time.
- **Owner and purpose on a child are the child's own.** An Allocation or an Instance shows the annotations it carries. It never borrows its ModelDeployment's, so an object that predates the copy reads `unknown` under a deployment that has an owner.
- **The clock** is read once per command. Every age is that time minus a recorded time.
- **Order.** Each list is sorted by namespace, then name; Providers by name.

Exit codes are the commands' above: `0`, `1` for a failure to read (the message names the kind and the API server's answer), `2` for a usage error. A routing record or `Lease` that cannot be read is no failure: the routing is then "not known" with the reason, and the command exits `0`.

### What each row shows

An `unknown` is a fact the framework should hold and the API does not show yet. A field that does not apply is left out. In the text, an unknown reads `unknown (<reason>)`.

| Row | Shows |
|---|---|
| ModelDeployment | namespace and name; owner and purpose, from its annotations; `spec.instances`; the number of ready Instances, the controller's own count in `status.readyInstances`; the number of its Instances the front holds eligible, from the routing record (beta); `spec.endTime`; for a deployment with a serving window, its effective end instead, `window W, started S, ends E` (`status.servingWindow.end`), or before its first ready `window W from the first ready, not started`, with the end by which it ends regardless (beta); or, when the end is recorded, `ended at T (reopen with …)` or for a window `window ended at T (final)` (HBEP-7, The recorded end); the Providers it uses |
| Allocation | namespace and name; its ModelDeployment, by `spec.modelDeploymentRef`; owner and purpose from its OWN annotations; the phase; the Provider, by `spec.providerConfigRef`; the hard end, `status.atProvider.hardEnd`; the retention; the idle anchor; the marker `kept, no Instance` |
| Instance | namespace and name; owner and purpose from its own annotations; the phase; its Allocation, by `spec.allocationRef`; whether the front routes to it, from the routing record (beta) |
| Provider | name; `status.lastSuccessfulStatusRead` and its age |
| Operation | namespace and name; its ModelDeployment; the action; the plan ID; the owner (`spec.owner`) |

- **The Providers a ModelDeployment uses** are those of its Allocations that are not Ended, Failed, Lost or Refused, joined by `spec.modelDeploymentRef` (never by a label, which a long name shortens). A deployment with none lists none: `[]`.
- **The retention** is the Allocation's own policy: `mode` is `Keep` or `ReleaseWhenIdle`, and an unset mode is `Keep`. `until` is the policy's date and is left out when it sets none: a kept Allocation then runs to its deployment's end time, which the deployment's row shows. `idleLimit` is the policy's, left out unless it sets one. `profileMaxIdle` is the `maxIdle` of the PlatformProfile of the Allocation's Provider, which releases even a kept Allocation after that long idle; it is left out when the profile sets none, and `unknown` when the Provider or its profile cannot be read.
- **The idle anchor** `idleSince` is the Allocation's `idle-since` annotation: the time it began to host no Instance. It is left out when the annotation is absent, which means the Allocation is not idle. An annotation that is not an RFC 3339 time reads `unknown`.
- **The marker** `keptNoInstance` is `true` for capacity that is held with nothing serving, whatever keeps it: an Allocation whose job runs (phase `Running`), that carries the idle anchor, and that no live Instance (one that is not Ended) is on. It holds for every retention mode: `Keep`, a keep date, and `ReleaseWhenIdle` still inside its limit; the `retention` column says which. It is how a kept Allocation with no Instance stands out. Whether an Instance is on the Allocation is read from every Instance in scope, never from the `--owner` selection alone: an Instance that predates the owner label is not in that selection, so an Allocation of the owner's that hosts it must not look empty.
- **The age** of a Provider's read is the command's clock minus `lastSuccessfulStatusRead`, whole seconds, as a Go duration (`1m30s`). A Provider that was never read shows both as `unknown`, and a read time after the command's clock shows the age as `unknown`.

### The front's routing

(beta, proposed; #834; HBEP-10, Inventory; HBEP-5, Request path, The routing record.) The front publishes its routing view in the ConfigMap `hpcburst-front-routing` in `hpcburst-system`, which `hpcburst up` and `hpcburst upgrade` create empty when it is absent: for each Instance it watches, its namespace, UID, name and ModelDeployment, whether it is a routable member of its deployment's group, whether it is eligible now, whether the front pauses it, and, when it is not an eligible member, the first reason of HBEP-5's fixed list that holds, with the front's run ID and the time the front wrote it. The front writes it only while it holds its heartbeat `Lease` `front`: at once when it takes it, then 2 s after its view changes, and at least every 5 minutes. The 2 s are a window from the first change, which later changes inside it join and do not restart; the 5 minutes count from the start of the last write, however long it took. The front holds the `Lease` until its last take or renewal plus the `Lease`'s 30 s, on its own clock: a front whose renewals stall stops writing then, and a write in flight when the `Lease` is lost, or its hold runs out, is cancelled. A take or renewal that lands at or after the end of the hold it renews, or 30 s or more after it was sent, is a lapse too: the front retakes the `Lease` at once under a new run ID, and writes the record under it. The run ID is drawn at each start and again at each retake of the `Lease` after losing it, so a record written before the loss names another run until the first write after the retake. The inventory gets the record and the `Lease` by name, as an agent may through the Role `hpcburst-front-routing-read`, which every agent identity holds, one made before the Role included ([operations](operations.md#giving-an-agent-its-own-identity)).

- **The reasons**, in their order, the first that holds being the one given: `deleting`, `ended`, `draining`, `no_served_deployment` (no served ModelDeployment of ours controls it: it is gone from the front's view, deleted or switched to managed; one being deleted that the front still routes to counts as served), `no_lease_end`, `provider_unknown_or_managed`, `profile_missing`, `provider_not_selected`, `drain_start_not_computable`, `past_drain_start`, `invalid_load_bound`, `not_ready`, `not_registered` (no transport registered), `agent_unreachable`, `no_healthy_worker`, `paused`. Each token is HBEP-5's reason in the same place of its list, and the text prints HBEP-5's words for it ("past its drain start" for `past_drain_start`). A paused Instance with an earlier reason shows that reason and `paused` beside it.
- **Not known.** The routing is `unknown`, never a guess, with the reason, for the record, each deployment's count and each Instance, when: the caller may not read the record (`the caller may not read the front's routing record`) or the read fails (`the front's routing record could not be read (<error>)`); the record is absent (`the front's routing record is absent`); the caller may not read the `Lease`, its read fails, or it is absent (`the caller may not read the front's heartbeat Lease`, `the front's heartbeat Lease could not be read (<error>)`, `the front's heartbeat Lease is absent`); the record is the launcher's empty one (`the front's routing record is empty: no front has written it since the launcher made it`) or is not a record (`the front's routing record cannot be read (<why>)`); the `Lease` is stale, its `renewTime` older than its `leaseDurationSeconds` (30 s), or absent (`the front's heartbeat Lease is stale: …`); the `Lease`'s `renewTime`, or else the record's write time, is more than 30 s ahead of the command's clock (`the front's clock is ahead of this one: …`); the record's run ID is not the one on the `Lease`'s annotation `hpcburst.groundnuty.github.io/front-run`, as after the front restarted, or retook its `Lease` after losing it, and before its first write since, or with another front (`the front's routing record is of another run than the front that holds the heartbeat Lease`); the record is more than 10 minutes older than the `Lease`'s `renewTime`, both the front's clock, so a front whose clock is ahead of this one cannot pass an old record off as fresh (`the front's routing record is older than 10m0s by the front's own clock: …`); or the record is older than 10 minutes at the command's clock, twice the front's refresh (`the front's routing record is older than 10m0s: written at <time>`). When several hold, the first of that order is given. The bounds are strict: a record exactly 10 minutes old by either clock, a `Lease` renewed exactly 30 s ago, and a `renewTime` or write time exactly 30 s ahead of the command's clock, are current.
- **Not in the front's record.** An Instance the API lists and a current record does not hold is `unknown (not in the front's record)`: it is outside the namespaces the front watches, or newer than the front's last write. An Instance is matched by its namespace and UID, never by name, so one made again under the same name is not in the record until the next write.
- **The eligible count** of a deployment is how many of the record's Instances of that deployment are eligible, read from the record alone.
- **The record's age** is the command's clock minus the record's write time, which is the front's clock; a write time after the command's clock, by at most 30 s (another host's clock a little ahead), shows the age as `unknown`, and the record is still current.
- **In the text,** a header line `front routing record: written at <time>, age <age>`, or `front routing record: unknown (<reason>)`; `eligible <n>` beside a deployment's ready count; and under each Instance `routing: eligible member`, `routing: member, not eligible (<reason>)`, `routing: not a member (<reason>)`, or `routing: unknown (<reason>)`.

### Inventory (JSON)

Times are RFC 3339 in UTC and durations are Go duration strings, as above. A value that may be unknown is its value, or `{"unknown": "<reason>"}`; it is never empty or zero. A field that does not apply is left out, and the lists are always arrays, `[]` when empty.

```json
{"schemaVersion": 1, "observedAt": "...", "scope": {"namespace": "..."} | {"allNamespaces": true}, "selectedOwner": "...",
 "modelDeployments": [...], "allocations": [...], "instances": [...], "providers": [...], "operationsAwaitingApproval": [...],
 "routingRecord": {"writtenAt": "...", "age": "..."} | {"unknown": "<reason>"}}
```

`observedAt` is the clock the command read once. `selectedOwner` is the `--owner` value, and is left out without it. `routingRecord` (beta; [The front's routing](#the-fronts-routing)) is the record's write time and its age (itself `{"unknown": "the record's write time is after the command's clock"}` when the write time is after the command's clock), or why the record is not known. The routing fields are additions to schema 1.

**modelDeployments**

| Field | Meaning |
|---|---|
| `namespace`, `name` | the ModelDeployment |
| `owner`, `purpose` | the annotations; `{"unknown": "no owner annotation"}` and `{"unknown": "no purpose annotation"}` when absent or empty |
| `instances` | `spec.instances` |
| `readyInstances` | the number of ready Instances; `{"unknown": "the controller has not reported on the ModelDeployment yet"}` before the controller's first status write |
| `endTime` | `spec.endTime`, left out when the deployment has none |
| `ended` | the recorded end, `{"time", "reason"}` from `status.ended` (`reason` `EndTime` or `ServingWindow`), left out when none is recorded |
| `providers` | the names of the Providers it uses, sorted, each once |
| `eligibleInstances` | how many of its Instances the front's current routing record holds eligible, or `{"unknown": "<reason>"}` with the record's reason (beta) |

**allocations**

| Field | Meaning |
|---|---|
| `namespace`, `name` | the Allocation |
| `modelDeployment` | the name in `spec.modelDeploymentRef`, or `{"unknown": "the Allocation names no ModelDeployment"}` |
| `owner`, `purpose` | the Allocation's own annotations, as above |
| `phase` | the observed phase, or `{"unknown": "no phase reported yet"}` |
| `provider` | the name in `spec.providerConfigRef`, or `{"unknown": "the Allocation names no Provider"}` |
| `hardEnd` | `status.atProvider.hardEnd`, or `{"unknown": "not observed yet"}` |
| `retention` | `{"mode", "until", "idleLimit", "profileMaxIdle"}`: `mode` is always there; the others only when they apply (above) |
| `idleSince` | the idle anchor (above) |
| `keptNoInstance` | `true` for the marker (above), otherwise left out |

**instances**: `{"namespace", "name", "owner", "purpose", "phase", "allocation", "routing"}`, with `phase` unknown as an Allocation's is and `allocation` the name in `spec.allocationRef`. `routing` (beta) is `{"member", "eligible", "paused", "reason"}` from the front's current routing record, `reason` one of the reasons above and left out for an eligible member; or `{"unknown": "<reason>"}`, the record's reason, or `"not in the front's record"`.

**providers**: `{"name", "lastSuccessfulStatusRead", "age"}`. Each of the last two is a time or a duration, or `{"unknown": "never read"}`.

**operationsAwaitingApproval**: `{"namespace", "name", "modelDeployment", "action", "planID", "owner"}`, one per Operation in phase `AwaitingApproval`. An Operation in any other phase is not listed. `planID` is `{"unknown": "the Operation has no plan"}` when the status holds none, which cannot happen in `AwaitingApproval`.

## `hpcburst check`

`hpcburst check <md> --front <url> --key-file <file> [-n NS] [--images] [--hub-token-file <file>] [--timeout <duration>] [--json] [--kubeconfig <file>]` runs the model checks that the live model rows run (`internal/modelcheck`) against a deployment that is already served, and gives a verdict that a person can read and a JSON form that an agent can parse (HBEP-10, Operator checks; beta). It is an agent command: it acts with the caller's own kubeconfig, as the other commands here do.

- **What it checks.** A served ModelDeployment. A managed one (HBEP-5) has no Instance to check and is refused with exit 2.
- **What it reads.** From the API, as the caller: the ModelDeployment (get); the Instances in its namespace (one list); the owner of any other `ready` Instance that has the same Provider and deployment ID, so that its model can be compared (get); for each Instance it judges, its identity record and verification record, two ControllerRevisions (get), and the Instance itself again for its status (get); and the Instances again (one list) when a reply names an Instance it does not judge, to tell whose it is. Like every command, it makes one SelfSubjectReview to learn who the caller is. From the front (`--front`: `http` or `https`, a host and a port, no path, no credentials; `https` uses the system's roots): only `POST /v1/chat/completions`, with the key in `--key-file` (mode 600, owned by the caller) as the bearer, and every request naming the deployment pinned to its Provider and display ID, `<model>@<provider>/<12 hex>`. While it judges more than one Instance, each attempt carries a fresh `x-session-id`, `hpcburst-check-<the run's random prefix>-<attempt>`, so that the front's ring spreads the attempts over them (HBEP-5, Conversation key); with one, no session header is sent until a later Instance answers (below). It follows no redirect, and each request is bounded by 8 minutes. From the Hub, only when the deployment's spec has no chat template of its own: the checkpoint's template files at its pinned revision, listed and downloaded as the controller does (`--hub-token-file`, mode 600, for a gated checkpoint; it is checked as `pkg/hubfiles` reads a token: not empty, at most 4,096 bytes, one line of characters a token can have, and a bad one is exit 2 before anything is read, whether or not the spec has a template).
- **How long it takes.** `--timeout` (default 15 minutes) is the run's deadline, from its first API read, and the bound an operator meets: past it, the checks not yet made are `unknown` (exit 3), each saying `not run: the run's deadline of <duration> (--timeout) passed`, the verdict's reasons naming the deadline, in the text and in JSON; a request in flight at the deadline is cut by it, never judged. A bad `--timeout` (not a positive duration) is exit 2. Without a deadline the run would be bounded by its requests: at most 30 (6 attempts of each check, the image pair counting as one) at 8 minutes each, one read of the Hub's template files of at most 5 minutes (once per run, whatever the number of Instances), and its API reads at 30 s each (2, then 5 for each judged Instance, and at most 30 lists again): 4 h 23 min 30 s with one Instance, 4 h 26 min with two (`modelcheck.CheckWorstCase`). A check stops after an attempt that the front refused, with no answer or the front's own 401 or 403, so a front that is down or refuses the key costs one attempt of each check; a reply that comes just inside the 8 minutes lets a check go on.
- **What it writes: nothing.** It creates, changes and deletes no object (the SelfSubjectReview is answered and kept nowhere), sends no request but those chats, and starts no process: a kubeconfig whose credentials come from a program (a `users[].user.exec` plugin or an auth provider) is refused with exit 2 before anything is sent, the SelfSubjectReview included, since client-go would run the plugin there (the other agent commands may use one). The keys are never printed, logged or put on a command line. `internal/agentcli`'s guard test checks it by parsing the command's files.
- **Which Instances.** The pinned name selects by Provider and display ID only: the front routes it to any `ready` Instance, of any ModelDeployment of the model, that has that Provider and display ID, and no request can name one Instance (there is no `--instance`). So the command judges the deployment's own `ready` Instances (their controller owner reference names the ModelDeployment by name and UID), those `ready` when it starts: with one, as it always did, except that a reply from an Instance of the deployment's own that was not `ready` at the start is a later Instance's (listed in `laterInstances`, counted toward the check's 6 attempts, not judged, no attribution failure), and from then on each attempt, of that check and the later ones, carries a fresh `x-session-id`, since the deployment has more than one `ready` Instance; with more (a handover in progress, or `spec.instances` above 1), every one of them, when they all share one Provider and display ID. On more than one Provider or display ID, or with another deployment's `ready` Instance on the same pinned name, the verdict is UNKNOWN, naming them, and no request is sent. With more than one judged:
  - **Attempts.** Each check makes at most 6 attempts (the image pair is one attempt, both under one `x-session-id`, and both its requests are sent), stops once every judged Instance has answered it, and stops after an attempt that the front refused: a request with no answer, or a 401 or 403 the front emitted (`Hpcburst-Emitter: front`, or none), the client key refused, `unknown` for the run. An Instance's own 401 or 403 (`Hpcburst-Emitter: instance`) is `unknown` for that Instance, and the attempts go on to the others; the stream is judged once, on the first judged Instance an attempt reaches, and is `notApplicable` for the others. The spread is not a guarantee: the front's load bound can keep a busy Instance from every key, a front whose `sessionHeaders` leaves out `x-session-id` sends every attempt to one Instance, and 6 attempts reach at most 6 Instances. An Instance a check did not reach is `unknown` for that check, `not reached in 6 attempts`, never a pass; with no judged Instance reached, the stream is `unknown` for the run.
  - **Whose reply it is.** A reply with `Hpcburst-Emitter: instance` is judged against the Instance its `Hpcburst-Instance-Uid` names. A reply the front emitted (whatever Instance it names) is judged for the run, as with one Instance: no answer, a 401 or a 403 is `unknown`, and any other, a 503 included, is judged by the check it answered (a 503 fails it) and fails attribution. One that names an Instance of the deployment's own that was not `ready` at the start (read again to tell) is a later Instance's: it counts toward the 6 attempts, is listed in `laterInstances`, and is not judged. One that names another deployment's Instance, or none, is judged for the run and fails attribution; when the Instances cannot be read again, its attribution is `unknown`.
  - **Each check, for each judged Instance,** is judged from the replies that name it and from its own objects: the deployment ID from its own `spec.deploymentID`, labels and identity record, and recomputed with its own identity record's file list and accelerator class (an ID that differs for any of them is UNKNOWN before any request); the KV check from its own status and verification record. With no reply naming it, a check of replies is `unknown` for it, and so are attribution and the deployment ID's reply leg.
- **None ready.** With no `ready` Instance of its own, the verdict is UNKNOWN and no request is sent; the reasons say why, from the objects already read: the deployment's `Degraded` reason and message when it is `True` (a lease shorter than the lead an Instance needs shows as `PartitionTooShort`), then each of its own Instances, `Instance <namespace>/<name> is <phase>; in its way: <type>=<status> <reason>: <message>; …`, listing the conditions that stand in its way by their polarity: `Verified`, `Qualified`, `WarmedUp`, `Healthy` and `TunnelConnected` when `False` or `Unknown`, `AgentUnreachable` when `True`. The messages are the controller's own, so they can hold your local paths.

### The checks

| Check | What it needs |
|---|---|
| the deployment ID | each checked Instance's `spec.deploymentID`, its label, its identity record's name and labels, and every reply's `Hpcburst-Deployment-Id` agree and are well formed; and the ID recomputed from the deployment's current serving spec equals it (the file list and accelerator class from the identity record; the chat template's hash from the spec's own template, else from the checkpoint's template files; never the record's own template hash). A recomputed ID that differs, or a template that cannot be read, is UNKNOWN before any request |
| the text check | one chat, 17 × 23, `max_tokens` 8192: HTTP 200, `finish_reason` `stop`, `391` as a whole number in `message.content`. A `finish_reason` of `length` is its own failure |
| the tool check | when the flags turn on auto tool choice (`enable-auto-tool-choice` `true` with a `tool-call-parser`), else not applicable: one chat with a `get_weather` tool and `tool_choice` `auto`: HTTP 200, `finish_reason` `tool_calls`, a call of `get_weather` whose arguments parse as a JSON object with a non-empty string `city`, and no raw tool-call markup in `message.content` |
| the image check | only with `--images`, else not applicable: a red and a blue 64 × 64 PNG, each answer naming its own colour and not the other's |
| the fingerprint check | each text reply's `system_fingerprint` is non-empty, for the Instance it names; the verification record's is printed beside it |
| the KV check | `status.kvCacheTokens` is at least the `max-model-len` flag and the verification record's `maxModelLen` equals it; with no such flag, at least the record's `maxModelLen`, and it says so |
| the stream | one streamed chat of exactly 1,024 completion tokens, complete and not cut; its rate is printed, with no threshold. With more than one Instance judged it is judged once, on the first one it reaches |
| attribution | every reply carries `Hpcburst-Emitter: instance` and names this Provider, this deployment ID and a checked Instance by name and UID, the one its other checks judge it against; a later Instance's reply is listed, not counted |

What the command cannot read in this mode, the engine's logged KV line and the staging the agent logged, is listed as `notRead`; the job's name in the cluster's queue and the Allocation's tag are named as not read in the deployment ID check.

**Results.** Each check is `ok`, `fail`, `unknown`, `notApplicable` or `notRead`. A check is judged only on the replies of its own requests that got an HTTP response other than 401 or 403. A request with no HTTP response at all (a refused connection, a DNS or TLS failure, no headers within its bound), or answered 401 or 403 (the key refused), makes every check that needs that reply `unknown`, never `fail`. Every other response is judged, so a 503 from the front fails the check it answers, and a stream that got its headers and then broke off fails the stream check.

**Exit codes.** `0` PASS: every check `ok`, `notApplicable` or `notRead`. `1` FAIL: a check failed; a failure judged on a real reply wins over every UNKNOWN. `2` a usage error, or a managed deployment: a bad flag, name, `--front`, key file or Hub token file (all found before anything is read), a kubeconfig that runs a program for its credentials, no kubeconfig or one that cannot be used, or a controller's ServiceAccount credential, which the other agent commands refuse with exit 1, a code that would read as FAIL here. `3` UNKNOWN: no check failed, and a check is `unknown` or a condition decided before any request holds (no `ready` Instance of the deployment's own, its `ready` Instances on more than one Provider or display ID, another deployment's `ready` Instance on the same pinned name, an Instance a check never reached and nothing failed, a recomputed ID that differs, a template that cannot be read, an API read that failed, the SelfSubjectReview included). UNKNOWN is never a pass.

**Output.** Text by default: one line per check, `<result> <check>: <facts>` (a failed check's failures under it, and an unknown check's reasons at the start of its facts), then `verdict: PASS`, `FAIL` or `UNKNOWN` with its reasons, then the deployment (with its model), the Instance (its name, UID and Provider), the full deployment ID and the engine (name, version, image digest) it checked. A condition decided before any request lists every check that applies as `unknown` with `not run: <reason>`, `notApplicable` ones as they are, and sends nothing. The text never holds the key, the Hub token or anything the model wrote. With more than one Instance judged, the text gives each Instance's lines in turn, `instance <namespace>/<name> (uid …) on provider …, deployment ID …:`, its checks and `its verdict:` with its reasons, then `over the N Instances and the run:` and each check's worst over them, the verdict, and every Instance judged and the recomputed deployment ID. Every later Instance is named after the Instance or Instances, `later instance, listed and not judged: <namespace>/<name> (uid …)`, with one Instance judged or more.

### `check --json`

`{"schemaVersion": 1, "check": Check}`, where Check is `{"deployment": {"namespace", "name", "model"}, "instance": {"name", "uid", "provider"}, "deploymentID": "<64 hex>", "engine": {"name", "version", "imageDigest"}, "checks": [{"name", "result", "failures", "facts"}, ...], "verdict": "pass" | "fail" | "unknown", "reasons": [...]}`. The checks are named as the table above names them, in its order, then the two things this mode cannot read, `the engine's logged KV line` and `the staging the agent logged`, each with result `notRead`: ten entries, never fewer. `instance.name` is `<namespace>/<name>`. `instance` and `deploymentID` are left out when no Instance was judged. Check always holds `"laterInstances": [{"name", "uid"}, ...]`, the Instances of the deployment's own that became `ready` during the run and answered a request, an empty list when none. With more than one Instance judged, `instance` is left out and Check also holds `"instances": [{"name", "uid", "provider", "deploymentID", "checks", "verdict", "reasons"}, ...]`, each judged Instance with its own eight checks (no `notRead` entries), its verdict and its reasons (an empty list for a pass); Check's own `checks` are then each check's worst over the Instances and the run (`fail` over `unknown` over `ok`; `notApplicable` when it applies to none), each failure and reason beginning with the Instance it is of, `<namespace>/<name>: `, or `the run: `, and `deploymentID` is the one recomputed from the deployment's spec, left out when no judged Instance had an identity record to recompute it from. `failures` holds the failures judged on a real reply or on the API; the reasons a check is `unknown` are in its `facts`, beginning `unknown: `. `reasons` are the failures of a `fail` verdict, or what makes an `unknown` one.
