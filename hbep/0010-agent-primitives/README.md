# HBEP-10: Agent primitives

## Summary

Coordination stays with agents: the framework does not decide whose work matters more. It gives agents, and the people they act for, a small set of primitives that make shared resources safe to operate:
- one inventory query;
- owner leases, which carry an owner and a purpose;
- reservations;
- event subscriptions with guaranteed delivery;
- dry run and explicit confirmation;
- approvals for irreversible actions;
- idempotency keys;
- reports of partial failure for operations across providers;
- an audit log;
- stable names.

This HBEP decides what each primitive guarantees, and builds each on the Kubernetes API (HBEP-11) wherever the API already has the mechanism. Beta builds first what guards against an eager release: an identity per agent, an approval policy, Operations that plan a release, show what it costs and run only once confirmed and approved, and an audit trail kept for the grant. Subscriptions, owner-lease expiry, reservations and orphans in the inventory come after, at stable. A tool server for language-model agents is later work (owner, 14 Nov 2026).

## Motivation

Agents act at stage 2 (get resources), stage 3 (keep instances running) and stage 7 (pay and give back) of the user story in HBEP-2, and read at stages 4 and 6.

**Releases are the costly mistake** (owner, 14 Nov 2026, [issue #10](https://github.com/groundnuty/plgrid-llmlab-hpc-burst/issues/10)). Agents that operated HPC capacity released it too eagerly, without weighing that getting it back can take days. They worked as on Kubernetes, where capacity is fixed and work can be scheduled whenever it is wanted. A Slurm queue is not like that: a freed slot goes to another user at once, and a resubmission starts with no queue age and a multi-day estimate (L-1.2). So the tool shows what a release costs before it runs, and guards it.

A past project ran a fleet of agents against several Slurm clusters, sharing one Unix user and hand-made state files. Its failures were coordination failures more than serving failures:
- No inventory said who had started what across hosts and clusters. Our own jobs competed with each other for nodes.
- Every agent ran as one Unix user, so jobs, processes and scheduled entries could not be attributed.
- Kill by pattern killed the wrong processes, including other agents' work. Recorded process IDs pointed at a parent or at another agent's process.
- A dry check ran for real: a refusal test wrote a real hold, and a defaulted empty key turned a "dry" run into a live one.
- An interrupted command across three clusters was reported as rejected, while two of its parts had already cancelled jobs before the owner chose the scope.
- A directive relayed by another agent was taken as the owner's decision. A conditional go was acted on while its condition was still open.
- A request channel went unwatched for long stretches. Messages addressed to a session were lost when the session restarted.
- Agents failed mid-operation from exhausted context, and their successors could not tell what had been done.
- Clean-up by keyword sweep missed many tunnels and loops, and a scheduled respawner revived killed processes the next day.
- Clients did not coordinate their load: two runners each kept to their own budget and together doubled the load on a shared gateway.

### Goals

- **Inventory:** one query returns every resource the framework holds, with owner, purpose, state and provider facts, across all providers.
- **Owner leases:** nothing the framework starts is anonymous. Every resource has an owner identity, a purpose and an expiry the owner renews.
- **Reservations:** an owner can book capacity for a window, and the framework honours the booking against other clients.
- **Subscriptions:** an agent receives every event it subscribed to, in order per resource, across restarts of both sides, or learns explicitly that it missed some.
- **Dry run and confirm:** every operation that lowers capacity can be planned without side effects, and executed only as planned.
- **Approvals:** an irreversible action runs only with an approval recorded from an approver's own identity.
- **Release cost:** before an irreversible action, its actor sees what it gives up and what getting the capacity back costs.
- **Idempotency:** a retried operation, by the same agent or a successor, does its work once.
- **Partial failure:** an operation over several targets reports each target's outcome.
- **Audit:** every action records who asked, for whom, what was planned, who approved it and what happened.
- **Stable names:** agents address resources by framework names (HBEP-3), never by job ID, process ID, node, port or session.

### Non-goals

- Scheduling between agents or between purposes. The framework enforces what agents book; it does not rank them.
- An agent runtime, or messaging between agents.
- Replacing the provider's own access control. A provider credential still bounds what any agent can do there.
- Event types and their content. HBEP-8 owns them; this HBEP owns delivery.
- A tool server for language-model agents. It comes last, and is postponed (owner, 14 Nov 2026; Design details, Later work).

## Proposal

### User stories

- An agent starting its shift runs the inventory query and sees every deployment, Allocation and Instance, which owner holds each, why, and when each Allocation ends. Allocations that a retention policy keeps with no Instance are listed too.
- An agent wants to scale `example-27b` from two Instances to one. The plan shows that this cancels a pending Allocation that has waited two days, that the Provider's observed queue waits reach three days at p90, and that Slurm's advisory estimate for the same job submitted now is four days. The plan needs approval. The person who operates the framework, the default approver, reads the plan and declines.
- The operator lets one agent approve on the Sano Provider alone. That agent scales its Sano deployments down and approves its own plans. Its plan on Helios waits for the operator.
- An agent's session dies mid-operation. Its successor holds the same identity, finds the Operation by its name, and reads what was done; nothing runs twice.
- An agent plans the release of three kept Allocations of one deployment, on two providers. The plan lists exactly which jobs would be cancelled, and what each costs to get back. The owner approves that plan. The confirm runs it, and the report shows one cancellation failed on one provider.
- An agent repurposes an Allocation under the agreed policy. No approval is asked, and the plan still shows what the move costs.
- Two experiment runners reserve sessions on one deployment for the same night. The front admits each up to its booking, and neither can double the load (stable).
- An agent subscribed to "ending soon" is restarted. It resumes from its cursor and receives the events it missed (stable).
- After a project ends, deleting its ModelDeployments, once approved, ends their Instances, cancels their pending Allocations and releases their started ones (HBEP-7, Release). No keyword sweep is needed.

### Notes, constraints and caveats

- **Owner lease is not Allocation.** HBEP-3 calls an Allocation "one lease on a provider". An owner lease is an agent's claim of responsibility for a framework resource. This HBEP always writes "owner lease".
- **Identity is a credential,** not a session, a process or a Unix user. Two agents on one host have two identities; a restarted agent keeps its own. On the Kubernetes API it is the authenticated user that the API server sees: `request.userInfo` in admission, and `user` in the audit log.
- **Facts come from the server.** Every answer carries the server's observation time in UTC and the server's IDs. An agent quotes them; it does not compute times or hashes.
- **The inventory includes what does not match** (stable). Provider jobs that carry the framework's tag but have no owning resource, and resources whose provider job is gone, are listed as orphans.
- **The inventory says how fresh each fact is.** Each provider fact carries when it was last observed, so a stale view looks stale.
- **"Guaranteed delivery":** at least once, ordered per resource, durable across restarts, resumable from a cursor, each event with a unique ID for de-duplication. A subscriber that falls behind retention receives an explicit gap marker and must re-read status (HBEP-8, HBEP-11). Nothing is dropped silently, with one known exception: the lost-tail case below.
- **How, from spike S8 (issue #25, PR #28).** Decided at this status change. The durable log itself is HBEP-8's, built with HBEP-8's beta for events and usage; this HBEP's subscriptions over it, with their cursors and gap markers, are built at stable (Graduation criteria; open question 13):
  - The log is embedded NATS JetStream with `sync_interval: always`, CloudEvents 1.0.2, and one subject per resource.
  - **Cursors are the subscriber's own.** Each subscriber keeps a cursor (stream sequence plus last event id) in the control plane and saves it after handling. A server-side durable consumer is not enough: S8 found that a message delivered, not acknowledged and then evicted vanishes from its state with no marker.
  - **Gaps and rewritten history are derived, not read from JetStream.**
    - A gap is the range of sequences evicted unread. It is found from the sequence jump, or from the stream's first sequence.
    - **The subscriber reads the whole stream and filters events on its own side.** A server-side subject filter would make other subjects' sequences look like gaps. That is S8 Finding 2, holding by construction; it was not tested.
    - A cursor whose event id no longer matches the log means rewritten history, and the subscriber re-reads status.
    - **Lost-tail exception:** that check catches a lost tail only for a cursor already past the lost range. A subscriber still behind it reads the refilled sequences as the originals, and cannot see the loss. This arises only if acknowledged writes are lost, that is, on power loss or a kernel crash, which is not tested.
  - **Handlers de-duplicate by event id,** because a crash replays recently handled events.
  - **Not yet tested:** power loss or a kernel crash, the only cases where the fsync policy differs from the default. S8 did not test them; a FUSE test without root might work but was not attempted.
- **Dry run is enforced by the server.** An Operation does nothing until its requester confirms its plan, whatever the client sends. Its plan reads provider facts but never changes a provider: it uses only status the controllers already keep, and Slurm's `sbatch --test-only`, which submits no job (Design details, The release cost).
- **Actions under an agreed spec need no approval.** The lifecycle controller (HBEP-7) cancels hedge losers, releases an old Allocation once its replacement serves, releases what over-allocation does not keep or retain, releases an Allocation when its retention policy says, and ends a deployment at its "until when" without approval, because the ModelDeployment's spec and the retention policy already agreed to them. Approvals apply to actions outside the spec. Replacement before release (HBEP-3) holds regardless of approvals while the deployment keeps its desired capacity. It does not cover shutdown at the end time, scale-down, deletion, an approved early termination or a repurpose: their Instances drain and end without a replacement, because they lower a deployment's capacity rather than keep it. Each Allocation left with no Instance then follows its retention policy.
- **An agent's edit that lowers capacity is not an agreed spec.** It is the request. Scale-down, an earlier end time, deletion and several other edits make the controller release by following the new spec, so the capacity guard accepts from an agent only the edits that cannot release, and the rest go through an Operation or a person (Design details, The capacity guard).
- **The release cost is shown, never decided on.** Observed queue waits are the number planning uses (HBEP-7, open question 2), and a start estimate is advisory (HBEP-4, Risks: "Start estimates are trusted"). The plan shows both with their observation times, and neither decides anything.
- **Bulk actions select by label,** with a dry run that lists every match by name. There is no pattern matching on process or job names.

### Risks and mitigations

- **A relayed approval.** An approval counts only from the approver's own identity, checked at admission, and bound to one plan; a message saying someone approved is not one.
- **An approval applied to a changed plan.** The approval names the plan's ID. If state changes before execution, the recomputed plan has another ID, and the Operation turns stale.
- **An agent releases by editing the spec.** Scale-down, an earlier end time, deletion, a switch to a managed source, a longer drain window and an owner reference for the garbage collector all make the controller release or drain early (HBEP-7, Release). Mitigation: the capacity guard is an allowlist, which accepts from an agent only edits that cannot release.
- **An agent writes itself into the approval policy.** Mitigation: the policy is a cluster-scoped kind that only persons may write (Design details, Identities and roles).
- **An agent keeps using the admin kubeconfig.** The guard matches agent identities only, so it never sees such an agent. Mitigation: each agent gets its own identity in beta's first step, and the admin kubeconfig stays with the person as the break-glass credential. Its writes show in the audit log under the admin's name.
- **A controller path added later releases on an allowed edit.** Mitigation: a controller change that makes an allowlisted edit release capacity takes that edit off the allowlist in the same PR.
- **Plans turn stale too often.** A plan that changes between confirm and approval wastes the approver's time. Mitigation: the plan's ID covers what is done and who must approve, never the cost figures, which age (Design details, The plan). Beta measures how often plans turn stale (Open questions 7).
- **An owner lease expires while others depend on the resource.** Expiry must not release a serving deployment that other clients use. See Open questions.
- **Owner leases that never expire** recreate the clean-up problem. Every owner lease has an expiry, and the inventory shows leases near it.
- **Idempotency keys reused for a different request** would return the wrong result. An Operation's name is its key, and the CLI refuses a name that exists with a different request.
- **Subscriptions nobody reads** give senders false comfort. Each subscription's backlog (the stream's last sequence minus its cursor) is visible to its owner and to the inventory. Under subscriber-kept cursors, an unread subscription holds no storage of its own. The events stream never evicts, by the owner's retention rule (HBEP-8, Retention, In the durable log), so a subscriber gets a gap marker only when it fell behind the stream's first sequence, which a person's confirmed prune moves (erratum, 16 Nov 2026).
- **Agents treat a timed-out call as failed** while it ran. Every request that lowers capacity is an Operation with a name, so the agent can read what happened. Every other write is a declarative update the agent re-reads.
- **Too many approvals stall work overnight.** Only actions listed as irreversible need one; everything else is dry run and confirm. The operator can let an agent approve in a scope.
- **An estimate reads as a promise.** A `--test-only` estimate swings as the queue changes. Mitigation: it is labelled advisory and shown beside the Provider's observed waits.
- **The audit log fills the disk.** It is kept for months. Mitigation: rotated files are compressed, Lease renewals and the controllers' reads are not logged, and beta measures the growth (Design details, Audit). The host's disk is shared with HBEP-8's usage files, whose free space `hpcburst_usage_dir_free_bytes` shows.
- **A person's confirmation of a deletion is procedural.** An agent with a shell as the person's Unix user could run the prune. Accepted: agents that share a Unix user are mutually trusted (Security), and the prune asks at a terminal.

### Open questions

Each question ends Decided, with its source, or Open, with what decides it. A "Lean" under an open item is a proposal, not a decision. Where Design details builds a lean, the review round of the PR that makes this HBEP implementable approves it as the design (HBEP-1, Roles and approval); it is not an owner decision, and the owner can reverse it by amendment.

1. **The interface agents use.**
   - **Decided** (owner, 14 Nov 2026, issue #10): a tool server for language-model agents comes last, and is postponed ("I agree with you that definitely tool server comes last").
   - **The Kubernetes API first, and a command-line tool over it,** is the science agent's reading of the owner's words, approved by this HBEP's review round (PR #582). The owner said a CLI "might be nicer for me", and was not sure what a model using the tool would prefer.
   - Today the `hpcburst` CLI has launcher commands only, `up`, `status`, `upgrade`, `restore`, `down`, `guard` and `version` (`cmd/hpcburst/main.go:48`), and the API has none of this HBEP's kinds. Design details names the CLI's first commands.
2. **Which actions are irreversible.**
   - **Decided** (HBEP-7, open question 8; owner, 29 Oct 2026, PR #14): releasing or cancelling a started Allocation before its hard end, outside the spec; any release while a retention policy says keep. None is needed for cancelling pending hedge losers, releasing at the deployment's end time, restarts and handovers, or for releasing a failed Allocation or one with `RelayEndedForGood` (owner, 10 Nov 2026, recorded on PR #331).
   - **Decided** (the science agent, in the review round of PR #582, 14 Nov 2026): a drain whose Allocation its retention then releases before its hard end counts as releasing a started Allocation before its hard end, so it needs approval. A scale-down under `ReleaseWhenIdle` was otherwise the eager release, ungated. Every target that lowers capacity shows its cost, approval or not.
   - **Decided** (owner, 14 Nov 2026): deleting audit records needs a person's confirmation. HBEP-11 already lets only an operator delete identity, verification and accounting records (Ownership, records and deletion).
   - **Open. Lean (Design details builds it):** cancelling a pending Allocation other than a hedge loser, since its queue age is lost; and taking a deployment's last ready Instance before its end time. Checked against what the controller does:
     - scale-down cancels pending Allocations first, newest first (`internal/lifecycle/handover.go:154`);
     - a pending Allocation left with no live Instance is cancelled at once (`internal/lifecycle/retention.go:71`);
     - deleting a deployment releases its empty Allocations at once, whatever their policy (`internal/lifecycle/retention.go:78`);
     - an earlier end time moves the date that a kept Allocation with no date of its own is kept until (`internal/lifecycle/retention.go:188`).

     So a scale-down, an earlier end or a deletion can each cause one of these. What decides: the owner, if beta shows the lean too wide or too narrow.
3. **Whether a repurpose under an agreed policy needs approval.**
   - **Decided** (owner, 14 Nov 2026): no. Agents decide and steer repurposes, with no person.
   - **The policy** is HBEP-7's repurposing rule (open question 7, owner, 29 Oct 2026): the fit check, and a repurpose only of an Allocation whose deployment has no remaining work, reservation or fallback role, when the time saved exceeds the cost. The lifecycle controller checks it, and refuses a repurpose that fails it.
   - **Who may ask** is whoever RBAC lets create Operations in the namespace, which the operator sets (Design details, Identities and roles). Placing Instances of the same deployment on warm capacity needs no request at all (HBEP-7, open question 14).
   - Repurposing is built with HBEP-7's beta. HBEP-7's beta criterion says "with HBEP-10's approvals"; it changes by amendment with that code.
4. **Who may approve.**
   - **Decided** (owner, 14 Nov 2026): approvers are set globally, and overridden per Provider (site), per namespace and per ModelDeployment, the narrowest winning. An approver may be a person or an agent. The default is a person, the human operator.
   - **Decided: a Provider and a namespace, which don't nest** (owner, 15 Nov 2026, asked in the science agent's terminal; issue #10): both must approve. A ModelDeployment policy overrides its namespace's, since they nest, and global is the fallback. Where both a Provider policy and a namespace or ModelDeployment policy apply, the target needs an approval under each, so neither overrides the other (Design details, Approval policy). With only the global policy beside a Provider policy, the Provider's applies alone, so the owner's example (an agent approving its own plans on Sano) holds.
   - At a grant's end, an approver approves an early termination or a scale-down. That is not an override of replacement before release, which applies only while desired capacity is kept (HBEP-3).
5. **What an owner lease's expiry does.** Open, for stable. Lean: the resource becomes "orphaned", stops taking new Allocations and emits an event; release then needs the usual approval. Another identity may take the owner lease over. What decides: the owner, before stable's build.
6. **The unit of a reservation.** Open, for stable. Lean: concurrent sessions on a deployment for a window; future capacity is a ModelDeployment with a start time. The front admits by booking, so HBEP-5 changes with it. What decides: the owner, with HBEP-5.
7. **How confirm binds to a plan.** Open. Lean (Design details builds it): the confirm and every approval name the plan's ID; the confirm is written with the Operation's `resourceVersion` read with the plan, so a re-plan in between makes the API server refuse it; and the executing pass recomputes the plan, refusing to run on a different ID. The plan's ID hashes the targets' UIDs and `metadata.generation`, not their `resourceVersion`: every status write moves a `resourceVersion`, and the lifecycle controller writes each ModelDeployment's status on every pass (`internal/lifecycle/status.go:118`), at least every 30 s (HBEP-7, Reconcile loop, step 11). What decides: beta's measurement of how often plans turn stale before they are confirmed and approved.
8. **Push or pull delivery for subscriptions.**
   - **Decided** (spike S8, issue #25, PR #28): pull, as a long-lived ordered read from the subscriber's stored cursor. A callback with acknowledgement needs a re-sequencer, and cannot mark ranges that were delivered, not acknowledged and then evicted.
   - **Open, for stable:** retention per event class, and competing consumers of one subscription, which need partitioning by resource. The store is HBEP-11's choice, with JetStream its candidate (HBEP-11, open question 4).
9. **How long idempotency keys are kept, and their scope.** Open. Lean (Design details builds it): the key is the Operation's name, so its scope is the namespace, where Kubernetes refuses a second object of one name. It is kept until the Operation is removed, 7 days after it finishes. What decides: beta's build, from the longest Operation's retries.
10. **Audit retention and who may read it.**
    - **Decided** (owner, 14 Nov 2026): kept for the grant's length; deleted only after a person confirms; compressed when it is no longer in use, since grants last months.
    - **Decided: who may read it** (owner, 15 Nov 2026, asked in the science agent's terminal; issue #10): whoever may read the launcher's state directory on the host, where the API server writes it: the person, and agents that share the person's Unix user (Security).
11. **Whether names are ever reused.**
    - **Decided in part** (Kubernetes, and built code): an object's name can be reused once it is deleted; its UID never is. Allocation names carry a random suffix (`internal/lifecycle/provision.go:500`; HBEP-3, Allocation and job identity), records are named by UID (`ver-`, `acct-`; HBEP-11), and the controller deletes an Allocation with a UID precondition (`internal/lifecycle/writes.go:111`).
    - **Open. Lean (Design details builds it):** every plan, approval and release cause names its targets by namespace, name and UID, so a reused ModelDeployment name, which a person chooses, never matches an old record. What decides: this PR's review round.
12. **How the grant's length is known.** **Decided** (the amendment following this HBEP, 15 Nov 2026): an optional grant end, `grantEnd`, in the Provider settings (HBEP-4, Provider settings; HBEP-11, API). Until a Provider records one, nothing is offered for deletion, so the retention holds without it. When several Providers hold one, the latest applies, and a Provider with none means nothing is offered (proposed, HBEP-11's log retention, amended 2026-12-29), for `hpcburst logs prune --audit` in beta.
13. **When subscriptions come, against HBEP-8's beta.** **Decided** (the science agent, 15 Nov 2026, by the amendment following this HBEP, which the owner may reverse by amendment): the durable log for events and usage is HBEP-8's, and comes with HBEP-8's beta, which HBEP-5's beta criterion "usage records go to HBEP-8's log" already needs. This HBEP's subscriptions, which read that log, come at stable. Neither of the two ways the merged text offered fitted alone, since the log has a beta consumer beside subscriptions. So the log and its subscriptions are split, and the guard comes first, as the owner's "deliver what we can" (#145) asks.

## Design details

### What Kubernetes gives, and what is new

The API server already holds identities, access control, admission, concurrency, dry run and an audit log (HBEP-11, Notes). This design uses each where it fits, and adds three kinds and three admission policies: the capacity guard, the owner pin and the approver pin.

| Primitive | Reused from Kubernetes | New here |
|---|---|---|
| Identity | ServiceAccounts and their tokens; the authenticated user in `request.userInfo` and the audit log | one identity per agent, which the launcher issues |
| Owner and purpose | annotations; a ValidatingAdmissionPolicy that pins the owner to the requester | the annotations' names |
| Dry run | server-side dry run (`dryRun=All`) for direct writes | Operations, whose plan shows effects that a dry-run write cannot |
| Confirm binds to plan | optimistic concurrency on the confirm write; UID preconditions on deletes | the plan's ID |
| Approvals | RBAC for who may write; a ValidatingAdmissionPolicy that pins the approver to the requester | the ApprovalPolicy and Approval kinds |
| The capacity guard | a ValidatingAdmissionPolicy, as HBEP-11's CRD guard | its allowlist |
| Idempotency | object names: the API server refuses a second create of one name | none |
| Partial failure | the status subresource | per-target outcomes |
| Audit | the API server's audit log, its policy and its rotation | the release cause |
| Inventory | list calls with label selectors | the CLI's view |
| Stable names | UIDs | none |
| Subscriptions (stable) | list and watch from a `resourceVersion`, for level state | cursors and gap markers over HBEP-8's durable log (S8; HBEP-8's beta), since a watch cannot resume past compaction (HBEP-11, Notes) |
| Owner leases (stable) | the `Lease` kind's holder and duration | what expiry does |
| Reservations (stable) | none | admission by booking at the front (HBEP-5) |

### Identities and roles

- **Each agent has its own identity:** a ServiceAccount in the namespace `hpcburst-agents`. The API server names it `system:serviceaccount:hpcburst-agents:<name>` and gives it the groups `system:serviceaccounts` and `system:serviceaccounts:hpcburst-agents`. Such tokens "are perfectly valid to use outside the cluster and can be used to create identities for long standing jobs that wish to talk to the Kubernetes API" ([authentication](https://github.com/kubernetes/website/blob/main/content/en/docs/reference/access-authn-authz/authentication.md), accessed 2026-11-14).
- **`hpcburst identity add <name>`** creates the ServiceAccount, binds the agent role, requests a token as `kubectl create token` does, and writes a kubeconfig of mode 600 under the launcher's state directory. Lean: a token lasts 30 days, and `hpcburst identity renew <name>` replaces it.
- **Today every user and every controller share one kubeconfig,** k3s's admin credential, copied into the state directory (`internal/launcher/state.go:35`). HBEP-11 (Single-user host) already says the launcher issues one kubeconfig per identity; this builds it.
- **The person** keeps the admin kubeconfig on the single-user host. It stays the break-glass credential and is never given to an agent.
- **The controllers get their own ServiceAccounts** in `hpcburst-system`, so the audit log tells a controller's write from a person's.
- **Roles.** The launcher installs three ClusterRoles. A namespace's RoleBinding cannot grant cluster-scoped kinds, so the reads of those are a role of their own:
  - `hpcburst-agent-read`, bound cluster-wide by a ClusterRoleBinding: read Providers, PlatformProfiles and ApprovalPolicies, the cluster-scoped kinds.
  - `hpcburst-agent`, bound per namespace by a RoleBinding in the team option, and cluster-wide on the single-user host: read the namespaced framework kinds, ControllerRevisions and Events (no Lease: an agent reads only the `front` Lease, through `hpcburst-front-routing-read`, below); create and update ModelDeployments, their scale subresource included; create Operations, and update them to confirm; create Approvals.
  - `hpcburst-operator`, bound cluster-wide by a ClusterRoleBinding to persons other than the admin, in the team option: write ApprovalPolicies.
  - `hpcburst-front-routing-read` (beta, proposed; #834; amended 2026-12-29), a Role in `hpcburst-system`: `get` on the ConfigMap `hpcburst-front-routing` and the `Lease` `front`, by name and nothing else, for the inventory's routability (Inventory). It is bound once, by the RoleBinding `hpcburst-front-routing-read` in `hpcburst-system`, to the group of every agent identity, `system:serviceaccounts:hpcburst-agents`, so an identity made before it, or by another install, holds it too; the launcher installs both at every `up` and `upgrade` that creates or keeps `hpcburst-system`, after it creates the namespace (HBEP-11), and in the team option the install does.

  Agents get no write to Allocations, Instances, Providers, PlatformProfiles, records, ApprovalPolicies, RBAC objects, admission policies or namespaces, and no delete of anything.

### Owner and purpose

- **On a ModelDeployment,** two annotations: `hpcburst.groundnuty.github.io/owner`, the owner's user name as the API server reports it, and `hpcburst.groundnuty.github.io/purpose`, free text (Lean: at most 256 characters). The owner policy, a ValidatingAdmissionPolicy:
  - refuses an agent's create whose owner differs from `request.userInfo.username`;
  - refuses any update, from any identity, that changes the owner annotation, comparing it with `oldObject`'s. So the owner is fixed at create.

  A policy sees the whole object, annotations included, which a CRD's own rules cannot reach (HBEP-11, Admission).
- **On an Operation,** the owner is `spec.owner`. The owner policy refuses its create, from any identity, unless `spec.owner` equals `request.userInfo.username`, and the spec is immutable after (Operations). The purpose is the same annotation as on a ModelDeployment.
- The CLI fills the owner in from a SelfSubjectReview, stable since Kubernetes 1.28 (authentication, above).
- The lifecycle controller copies the ModelDeployment's owner and purpose to the Allocations and Instances it creates, so the inventory shows them on every object.
- A person's create of a ModelDeployment may leave the owner out. The inventory then shows it as unknown, and the audit log names the creator.
- **Selection by owner** uses the label `hpcburst.groundnuty.github.io/owner-hash`: `u-` and the first 12 hex characters of the SHA-256 of the user name. A ServiceAccount's name holds `:`, which a label value refuses, so HBEP-11's long-value rule does not apply.

### The capacity guard

A ValidatingAdmissionPolicy, `hpcburst-capacity-guard`, with `failurePolicy: Fail`, written and installed like the CRD guard (`config/admission/crd-deletion-guard.yaml`). Its match condition takes every request whose user carries the group `system:serviceaccounts:hpcburst-agents`: every agent identity, and nothing else. Match conditions can read `request`, the admission request's attributes, user included ([ValidatingAdmissionPolicy](https://github.com/kubernetes/website/blob/main/content/en/docs/reference/access-authn-authz/validating-admission-policy.md), accessed 2026-11-14).

**It is an allowlist.** An agent's update to a ModelDeployment, through the object or its scale subresource (`modeldeployments/scale`, `api/v1alpha1/modeldeployment_types.go:644`), is accepted only if every change in it is one of these:
- a higher `spec.instances` (`:311`);
- a later `spec.endTime`, or its removal (`:341`);
- an edit of the serving spec, `spec.source.served` (`:304`), which stays present with `spec.source.managed` absent; it rolls out make-before-break (HBEP-3);
- a change of `spec.hedgeWidth` (HBEP-7, Hedging), either way. Neither direction releases capacity: lowering it applies to later members only and cancels none, and raising it adds hedge members, which reserves capacity and costs grant hours on a started loser kept as a spare. The owner chose that cost over releases ("Keep it, as warm spare", 15 Nov 2026) and allowed reserving without asking ("Can always reserve the slots without my permission") (science-agent ruling on #606, 15 Nov 2026);
- an edit of the purpose annotation.

Everything else must be unchanged: in metadata, the owner references, the finalizers, the labels and every annotation but the purpose; in the spec, `spec.source` apart from the serving spec, `spec.routing`, `spec.retentionPolicy`, `spec.providers` and every other field. An agent's delete of a ModelDeployment is refused. At create, an agent may set any field: what it creates is the agreed spec.

- **Why an allowlist.** The first draft refused three edits by name, a denylist, and the review round of PR #582 found real paths it missed. Each of these releases capacity or brings a drain forward through the controller:
  - a switch of `spec.source` to `managed`, which shuts the deployment down (`internal/lifecycle/reconcile.go:179`; `internal/lifecycle/instances.go:255`);
  - raising or removing `spec.routing.maxRequestDuration`, which lengthens the drain window and so brings every drain start forward (`internal/lifecycle/instances.go:541`, used at `:436`);
  - an owner reference or a finalizer that lets the garbage collector delete the ModelDeployment, an identity outside the guard, after which its empty Allocations are released at once (`internal/lifecycle/retention.go:73-78`);
  - an edit of `spec.retentionPolicy`, which the Allocations created after it copy (`internal/lifecycle/provision.go:388`).

  Besides those, a lower `spec.instances` cancels pending Allocations first (`internal/lifecycle/handover.go:154`), an earlier end time moves the keep date (`internal/lifecycle/retention.go:188`), and a delete releases at once (`:78`). An allowlist admits only edits that cannot release, so a path nobody listed is refused rather than open.
- **Refusals.** A lower count, an earlier end and a delete get a message naming the command that does the same through an Operation: `hpcburst scale`, `hpcburst end`. Any other refused edit is made by a person directly, or by a later Operation action.
- **Left to RBAC,** which denies agents every write to Allocations and Instances, and namespace deletion.
- The controller's own releases under an agreed spec stay ungated (Notes).
- **Persons and the controllers are outside the guard.** A person's direct edit is their own decision, and it shows in the audit log. The CLI sends a person's request through an Operation as well, so the person sees its cost.
- `hpcburst status` reports whether the guard is installed, as it does for the CRD guard.

### Operations

An Operation is a namespaced kind: one request to lower capacity, planned before it runs. Its name is its idempotency key.

- **Spec,** immutable once created (`self == oldSelf`), except `confirm`, which may be set once:
  - `action`: `Scale`, a ModelDeployment to fewer Instances; `End`, a ModelDeployment's end now, with `delete: true` to remove it; or `Release`, Allocations of one ModelDeployment that host no live Instance, named or selected by label. `Repurpose` joins with HBEP-7's repurposing.
  - the target and the action's parameters;
  - `owner`, the requester, pinned to its creator at admission (Owner and purpose);
  - `confirm.planID`, absent until the owner confirms.

  The purpose is an annotation (Owner and purpose).
- **Phases,** in status (Lean names): `Planning`, `Planned` (waiting for confirm), `AwaitingApproval`, `Executing`, `Done`, `PartlyFailed`, `Stale`, `Refused`.
- **Who runs it.** The lifecycle controller, in the reconcile pass of the one ModelDeployment it acts on. One worker holds a key at a time (HBEP-7, Controllers), so executing a plan never races the controller's own handover.
- **One ModelDeployment per Operation.** A `Release` covers one ModelDeployment's Allocations, found by `spec.modelDeploymentRef.name`, as the controller maps an Allocation to its deployment (`internal/lifecycle/manager.go:457-462`), never by the `model-deployment` label, which a long name shortens (HBEP-11, API, Long values). The CLI creates one Operation per ModelDeployment.
- **Removal.** An Operation is removed 7 days after it finishes, as a Job's `ttlSecondsAfterFinished` removes a finished Job ([TTL after finished](https://github.com/kubernetes/website/blob/main/content/en/docs/concepts/workloads/controllers/ttlafterfinished.md), stable since Kubernetes 1.23, accessed 2026-11-14). The audit log holds its content by then (Audit).

#### The plan

The lifecycle controller writes `status.plan` without side effects:
- **each target:** its kind, name, UID and generation; its effect: cancel a pending Allocation, drain an Instance, drain the deployment's last ready Instance, end an Instance that is still starting on a started Allocation, release a kept Allocation, or keep an Allocation under its policy; whether the effect needs approval (What needs approval), and if so, each ApprovalPolicy that applies, with its generation and approvers;
- **the release cost** of every target that lowers capacity, whether or not it needs approval (The release cost);
- **the observation time** of every fact;
- **`id`:** a hash over the targets' UIDs and generations, their effects, which of them need approval, and the policies that apply. Cost figures are left out, since they age; the CLI shows their age instead.

The plan comes from the same code that executes: a `Scale` plan runs the controller's scale-down selection (`internal/lifecycle/handover.go:158`) on the state it read. It reads providers only through the status the controllers already keep, plus the proposed estimate, which submits nothing. The lifecycle controller writes an Operation's status only when its plan or phase changes. Another writer, such as the Provider's controller filling in an estimate, still moves the Operation's `resourceVersion`, so a confirm refused with a conflict re-reads the Operation and is retried when the plan ID is unchanged.

#### Confirm

- The requester sets `confirm.planID` by an update carrying the `resourceVersion` it read with the plan. A re-plan in between moves that version, and the API server refuses the update with a conflict, so the requester reads the new plan. The executing deletes carry a UID precondition (`Preconditions`, [`pkg/apis/meta/v1/types.go`, lines 749–756](https://github.com/kubernetes/apimachinery/blob/v0.35.3/pkg/apis/meta/v1/types.go#L749-L756), accessed 2026-11-14), as the controller's releases already do (`internal/lifecycle/writes.go:111`).
- **A confirm exists only by an update that follows a written plan.** The CRD refuses `confirm` at create; the owner pin refuses it at create too, and on update requires `oldObject.status.plan`; and the lifecycle controller refuses, as `Refused`, an Operation it finds confirmed with no plan it wrote, or with a plan ID it never wrote. So an agent can't create an Operation already confirmed with a plan ID it computed itself, though the ID's inputs are readable (science-agent ruling on #593's review, 15 Nov 2026).
- An empty plan ID, or one that is not the current plan's, is refused.
- Only the Operation's owner may confirm it. The owner policy refuses an update that sets `confirm` unless the requester is `oldObject.spec.owner`. That field was pinned to the Operation's creator at create and is immutable with the rest of the spec, so no other identity can make itself the owner, and one agent cannot run another's plan on its own word (L-14.3).
- An Operation that is never confirmed never runs. A plan is the default, and running takes an explicit act that names the plan (L-11.6).

#### Approval and execution

- A plan with no target that needs approval runs once confirmed.
- Otherwise it waits in `AwaitingApproval` until each target that needs approval has an Approval for the plan's ID from an approver of each policy that applies to it. Nothing runs before then.
- **The stale check runs once, before execution starts.** The pass recomputes the plan from what it has just read. A different ID, as when a pending Allocation has started, another Instance has become ready or a policy has changed, turns the Operation `Stale`. Nothing runs, its approvals no longer count, and the requester plans again.
- **Then the targets are committed.** In one status write the controller records the approved targets, each with its UID, generation and effect, and sets `phase: Executing`. From then on it never re-plans. It acts target by target: a target already done is skipped, a target whose UID is gone counts as done, and a failed target is retried.
- **How each action acts,** as the lifecycle controller, with a UID precondition on every delete:
  - `Scale`: it cancels or drains exactly the committed targets, and lowers `spec.instances` in the same pass. While an Operation is `Executing` on a ModelDeployment, the controller's own scale-down selection (`internal/lifecycle/handover.go:158`) takes the committed targets instead of choosing its own;
  - `End`: it sets `spec.endTime` to now, or deletes the ModelDeployment, and applies HBEP-7's shutdown case. In beta, on a deployment whose end is recorded (HBEP-7, The recorded end) it writes nothing, and its effect holds while the record stands, whatever `spec.endTime` says (amended 2026-12-27); the committed targets are everything the shutdown takes. An approved `End` is HBEP-7's approved early termination: as shutdown, before the end time (HBEP-7, Release);
  - `Release`: it deletes the committed Allocations.
- **A restart** resumes from the committed targets in status, never from a new plan.

#### The report

- `status.targets[]` holds one outcome per target: done, failed with its reason, or not started.
- A target that fails is retried with backoff until it succeeds, when a retry can succeed: a refused cancel, or the controller's own write error. The Operation is `PartlyFailed` meanwhile, never a single "rejected" (L-11.7).
- **A failure no retry can fix is final** (science-agent ruling on #664, 16 Nov 2026). A committed `CancelPending` target whose job started between the commit and the act is never released under that approval, since the approval was to cancel a queued job: it's kept warm (below), and its target is reported `Failed` with reason `JobStartedSinceCommit`. A started job's lease was never priced in a plan that approved cancelling a queued one. Once every target is done or finally failed, and any count given back is recorded (below), the Operation is `PartlyFailed` and finished, so it frees its deployment for the next Operation and is removed 7 days later. A target is never reported done when its approved act didn't happen. `OperationPartlyFailed` is raised either way.
- **Kept warm: protect first** (the owner's choice of 17 Nov 2026, after two review rounds of #707 found release paths in every design that inferred the protection after the commit; science-agent rulings on #664's and #707's reviews). The protection is in place before any window opens, and it has one lifetime.
  - **Marked before acting:** before an Operation's spec write and before any act on a committed target, every committed Allocation target approved only as a queued cancel (`CancelPending`) carries the mark `hpcburst.groundnuty.github.io/kept-warm` (proposed), holding the Operation in the release cause's form, `operation <namespace>/<name> <uid>`. No spec write and no act happen until every such mark has landed; a target whose Allocation is gone needs no mark. A failed mark write is retried on the next pass, and the Operation stays `Executing` meanwhile. From an Operation's commit until its spec write lands, the controller creates no Allocation or Instance for its deployment (HBEP-7, Reconcile loop, steps 7 and 8), so nothing unmarked appears in that window.
  - **The mark is the Allocation's own,** an annotation on it, so removing an Operation, finished or not, by its 7 days or by a person, never removes a mark.
  - **What the mark does:** retention's policy rules (a keep date, the end time, an idle limit) and the shutdown skip a marked Allocation whose job has started, and so does the deployment-deletion rule while its deployment holds the `held-by-kept-warm` finalizer (below). A marked Allocation whose job is still pending follows the usual rules, since its queued cancel was approved.
  - **The Operation's own cancel** of a marked Allocation happens only while its job is still pending. A job seen started then is never released under that approval, and its target fails finally with `JobStartedSinceCommit`.
  - **What still releases a marked, started Allocation,** each with its own release cause: the profile's `maxIdle`; its hard end; HBEP-7's failure releases (Reconcile loop, step 5: `Failed`, `Lost`, `Refused`, `SubmittedAsOther`, `RelayEndedForGood` and `Ended`; and an Allocation whose Instance failed, Release); a person's direct delete of its deployment while no finalizer holds; and an approved `Release`, which may be planned while its deployment is being deleted.
  - **Cleared,** by conditions evaluated every pass: the mark is removed when an Instance is placed on the Allocation (a replacement, an added Instance or a repurpose), and when the Allocation hosts a live Instance that the spec keeps, with its deployment not in shutdown (HBEP-7, Reconcile loop, step 4) and no committed, unfinished Operation targeting it, which is the serving pair of a `Scale` above zero. Under an `End` or a `Scale` to zero the spec ends that Instance, so the mark stays. An Operation whose approved plan releases a marked, started Allocation (priced, as `ReleaseStarted`) may release it by whichever path its action uses (its act, the shutdown or retention) while it's committed and not finished and its spec write has landed: the mark doesn't block that approved release. The mark itself isn't cleared before the release, so if the Operation finishes without releasing it, as when it fails with `SpecChangedSinceCommit`, the mark still protects the Allocation.
  - **The finalizer, as a level rule:** a ModelDeployment carries `hpcburst.groundnuty.github.io/held-by-kept-warm` (proposed) exactly while it has an `End` with `delete` that is committed and not finished, or while it's being deleted and one of its Allocations is marked and started. The controller adds it at that `End`'s commit, before its delete, since a finalizer can't be added once deletion has begun, and removes it on any pass where neither holds. Neither condition reads an Operation that's gone, so removing a finished Operation, by its 7 days or by a person, changes nothing. A delete made while the finalizer holds, a person's included, waits for the marked, started Allocations, which an approved `Release` can free, and `status` says why.
  - **A committed Operation is kept until it finishes:** the controller adds the finalizer `hpcburst.groundnuty.github.io/operation-unfinished` (proposed) at its commit and removes it once it's finished, so a person's delete of an unfinished Operation waits, and its committed targets and its count to give back aren't lost.
  - **The target's report is historical:** its "kept warm" outcome records what the Operation did, and a later clearing of the mark doesn't change it.
  - **Stated limits,** which no design here closes:
    - a job that starts after its Provider last read the queue (30 s by default), or while a refused cancel is being retried, is released started and unpriced by its queued cancel, whether the Operation's or retention's release of a pending Allocation. Closing it needs a cancel that the scheduler applies only to a pending job (HBEP-4, a proposed question);
    - a mark is cleared when an Instance is placed on its Allocation, so a later shutdown of that Instance follows retention as for any serving Allocation. An agent that extends a deployment's end time, which needs no approval, can therefore have the controller reuse a kept-warm Allocation and release it at the new end time. The capacity guard allows extending an end time by any amount, so closing this belongs to the guard's design (Open questions);
    - where the profile sets no `maxIdle` (Helios outside `now`, Sano), a marked, started Allocation idles until its hard end, past its keep date, its idle limit and the deployment's end, unless an approved `Release` frees it. The report names each one, with its hard end, so its requester can repurpose it or plan a `Release`.

  **A stated risk:** where the profile sets `maxIdle` (Athena, 30 min), a kept-warm started job is still released after that long idle, unpriced, since the site's rule comes first. The report names it, so its requester can repurpose or re-plan in time.
- **The committed effect is checked by value before anything is released** (science-agent ruling on #664's delta review, 16 Nov 2026). Every pass of an Operation that is committed and not finished (`Executing`, or `PartlyFailed` while a target is being retried), before it acts, checks that the Operation's effect holds in the spec as it reads it: for `Scale`, `spec.instances` at most the plan's count, or equal to its count given back (below); for `End`, `spec.endTime` set and not after now; for `End` with `delete`, the ModelDeployment gone or being deleted. Its own spec write landing meets this, and so does a person's edit in the same direction. If the effect doesn't hold, as when a person's spec edit made the write conflict and was not in its direction, nothing is released: every target not yet done is finally failed with reason `SpecChangedSinceCommit`, and the Operation finishes `PartlyFailed`. The requester files the Operation again on the new spec. An unrelated edit in that window fails it too; that's the safe side. Because the check runs on every pass, a person who raises the count while a `Scale` drains stops its remaining releases, rather than the `Scale` draining on while step 7 provisions the capacity back.
- **An untaken unit gives back its share of the count** (science-agent rulings on #664's Carbon review and #698's Fable and Carbon reviews, 17 Nov 2026). Only a `Scale` to a count above zero gives back; a `Scale` to zero is the shutdown, and its count stays zero.
  - **Units:** a plan's targets come in units, each the capacity of one primary: its Instance and Allocation, its hedge's members, and its pending replacement (HBEP-7, Hedging; Handover).
  - **Untaken:** a unit is untaken when one of its Instances remains live after the Operation's acts, because a target failed finally with `LastReadySinceCommit` or `JobStartedSinceCommit`, or by their knock-on failures. Under a `Scale` above zero, a `CancelPending` Instance and its Allocation whose job started since the commit are neither taken: both fail with `JobStartedSinceCommit`, and the Instance keeps starting and serving.
  - **The write:** with N the plan's count and U the untaken units, the controller writes `spec.instances` = N + U, an absolute value, with the ModelDeployment's `resourceVersion`, and records `status.countGivenBack` (proposed): its units, U, and the count written, N + U. If `spec.instances` still equals N, the value the Operation wrote, it writes N + U. If it has been raised to some V above N, which needs no approval, it writes the larger of V and N + U, so a raise never takes back the untaken units. If a person has lowered it below N, theirs stands and nothing is given back: the record then holds its units with no count written, and the report says "a person set V; it stands". The record is set once and never changed or removed. A restarted controller that finds N + U written and no record writes the record, so a unit is never given back twice.
  - **The finish:** the Operation finishes only after the record lands, in either case. So the controller's own scale-down never meets a lowered count by taking an Instance the plan didn't name.
- **Knock-on failures.** When a target fails finally and its Instance stays live, the committed Allocation target it would have emptied can never empty, so it fails finally too, with the same reason. A target already failed with `JobStartedSinceCommit` keeps that reason.
- **A committed target that became the last ready Instance** (`Scale` to a count above zero only): a committed `CancelPending`, `EndStarting` or `DrainInstance` Instance that is now the deployment's last ready one isn't drained, since that would be a `DrainLastReady` the plan didn't approve. It fails finally with reason `LastReadySinceCommit`. A `Scale` to zero is planned as the shutdown, as `End` is, and its approval is that no Instance remains, so the rule doesn't apply to it (science-agent ruling on #664, 17 Nov 2026). Under it, a `CancelPending` target whose job started still fails with `JobStartedSinceCommit`, and isn't released under that approval: its Instance drains because the spec says zero, and its Allocation is kept warm, as above.
- **A target with a recorded final outcome is never acted on again,** by any later pass, and a final outcome is recorded only by a pass that acts.
- A released Allocation is done when its object is gone. Its finalizer allows that only once every job with its tag is cancelled (HBEP-11, Ownership, records and deletion).

### What needs approval

| Effect in a plan | Needs approval | Source |
|---|---|---|
| Cancel a pending Allocation, other than a hedge loser | yes | Lean (Open questions 2) |
| Drain a deployment's last ready Instance before its end time | yes | Lean (Open questions 2) |
| Release a started Allocation before its hard end, outside the spec | yes | HBEP-7, open question 8 |
| Release an Allocation that its retention policy keeps | yes | HBEP-7, open question 8 |
| Drain an Instance whose Allocation its retention then releases before its hard end: under `ReleaseWhenIdle`, a keep date before the hard end, or the profile's `maxIdle` | yes: a release of a started Allocation before its hard end | the science agent, review round of PR #582 |
| Drain an Instance while another stays ready, its Allocation kept until its hard end | no | |
| End an Instance that is still starting on a started Allocation (a scale-down's rank 1, HBEP-7, Reconcile loop, step 7), its Allocation then following retention | the drain's rule: yes when retention then releases the Allocation before its hard end, as in the two rows above; no when it is kept until its hard end | the science agent, ruling on question 10 of #589's plan, 15 Nov 2026 |
| The controller's own release, under `ReleaseWhenIdle` after its idle limit, of an Allocation emptied under the agreed spec (a handover, a failure), with no Operation | no: the policy agreed to it | HBEP-7, open question 8 |
| Repurpose under the agreed policy | no | owner, 14 Nov 2026 |
| Delete audit records | a person, outside any policy | owner, 14 Nov 2026 |

So an `End` of a deployment that serves, or that waits in a queue, always needs approval: it drains the last ready Instance or cancels a pending Allocation. A `Scale` needs it when it cancels a pending Allocation, leaves no ready Instance, or drains an Instance whose Allocation its retention then releases before its hard end, as a scale-down under `ReleaseWhenIdle` does: that is the eager release this HBEP guards against. A `Release` of a kept Allocation needs it.

### The release cost

For every target that lowers capacity, whether or not it needs approval (the science agent, review round of PR #582), the plan shows:
- **what is given up:**
  - a started Allocation's lease left, its hard end minus now (`status.atProvider.hardEnd`, `api/v1alpha1/allocation_types.go:404`), and the GPU-hours that leaves;
  - a pending Allocation's queue age, now minus its submit time (`submitTime`, `:382`), and its own advisory start estimate (`startEstimate`, `:392`);
  - for the last ready Instance: that the model serves nothing on its own capacity until a new Allocation starts and its Instance is ready;
- **what getting it back costs:**
  - the Provider's observed queue waits: the median, the p90 and the largest of the last 20 in its status (`api/v1alpha1/provider_types.go:132`; HBEP-4, Provider status). Planning uses this number (HBEP-7, open question 2);
  - Slurm's advisory estimate for the same job submitted now: `sbatch --test-only` with the Allocation's submission parameters, which "return[s] an estimate of when a job would be scheduled to run given the current job queue and all the other arguments specifying the job requirements. No job is actually submitted." ([`doc/man/man1/sbatch.1`, lines 2356–2359, Slurm 24.11.5](https://github.com/SchedMD/slurm/blob/slurm-24-11-5-1/doc/man/man1/sbatch.1#L2356-L2359), accessed 2026-11-14). It is labelled advisory, since estimates swing by hours (HBEP-4, Risks);
  - the class's last start-to-ready time (`api/v1alpha1/modeldeployment_types.go:604`), so the time to serve again is about the wait plus that.
- **An unknown figure** is shown as unknown, with why, never as zero (HBEP-8, Notes: unknown is a value).

The scale of the stake: on Helios a 1-GPU short job under QOS `now` started at once, where the normal QOS estimated a start in 16 days (HBEP-4, Platform profile schema, the facts from the first real-engine run, issue #94).

**The estimate needs a provider operation HBEP-4 lacks** (HBEP-4, open question 1, lists the core operations). Proposed, by an amendment to HBEP-4: an `estimate` operation that runs `sbatch --test-only` with an Allocation's parameters, read-only, over the same connection and within the same bounds as the other commands. It is the operation behind the capability flag "gives start estimates", which HBEP-4 lists and does not need for alpha (HBEP-4, open question 2); a managed provider has none. Only the Provider's controller holds the credentials (HBEP-11, Risks), so it runs the estimate when a plan asks, and writes the answer and its time into the Operation's status under its own field manager, as HBEP-11 has one controller own a single entry of another's status (HBEP-11, Controllers, Field managers). The plan does not wait for it: the plan's ID leaves cost figures out, so the lifecycle controller writes the plan at once with the estimate pending, and an estimate not filled in within a bound (Lean: 60 s) reads as unknown. Until that amendment and its code merge, plans show the estimate as unknown.

### Approval policy

ApprovalPolicy is a cluster-scoped kind, so only cluster-wide RBAC can write it: persons, never agents (Identities and roles).
- **`spec.scope`:** exactly one of `global`, a Provider's name, a namespace's name, or a ModelDeployment's namespace and name. One policy per scope. Its name is a plain form that the CRD's rules check: `global`, `provider.<p>`, `namespace.<n>`, or `modeldeployment.<n>.<m>`, with `<n>` the namespace and `<m>` the ModelDeployment (a namespace name holds no dot, so the first dot after the kind splits them). A ModelDeployment scope whose name would pass 253 characters is refused, with a message saying so. As a backstop, the lifecycle controller treats two policies of one scope as unapprovable (fail-closed): that scope's targets wait, with a condition that names both.
- **`spec.approvers`:** users, groups and ServiceAccounts, in any mix. A ServiceAccount is a user to the API server, so an agent approves as a person does.
- **Resolution** (Open questions 4, the owner's decision of 15 Nov 2026). For a target on Provider P, in namespace N, assigned to ModelDeployment M:
  - the namespace side is M's policy if it exists, else N's, since a ModelDeployment nests in its namespace;
  - the Provider side is P's policy, if it exists;
  - where both sides have a policy, the target needs an approval under each, so neither overrides the other;
  - where only one side has a policy, that one applies;
  - where neither has, the global policy applies.

  The plan lists every policy a target needs, and an Approval counts toward each policy that names its approver.
- **The default.** `hpcburst up` writes the global policy when none exists, naming the identity of the person's kubeconfig as a SelfSubjectReview reports it. With no policy at all, a target that needs approval waits: nothing is approvable without a policy.
- **The owner's example.** The operator writes a Provider policy for Sano that names one agent. Where no namespace or ModelDeployment policy also applies, that agent approves its own plans on Sano; its plans elsewhere wait for the operator.
- A plan records each policy it applied, with its generation, so a change to the policy makes the plan stale at execution.

### Approvals

An Approval is a namespaced kind, in its Operation's namespace, immutable once created:
- `spec.operation`: the Operation's name and UID;
- `spec.planID`;
- `spec.approver`: the approver's user name and groups.

A ValidatingAdmissionPolicy refuses an Approval's create unless `spec.approver` equals the request's user name and groups. So an approval is accepted only from the approver's own identity, and a message saying someone approved is not one (L-14.3).

- The lifecycle controller counts an Approval toward a policy that applies to a target only when that policy names its approver, and its plan ID is the current plan's. A target under two policies needs an Approval counted toward each.
- One Approval covers every target of the plan whose policy names its approver.
- An approver may approve their own Operation. The approval is still a separate act, bound to the plan.
- **No webhook.** Admission only pins identities and refuses the guarded writes; the controller that executes checks approvals against the state it has just re-read. HBEP-11 (Admission) expected a webhook for these gates after alpha; this design needs none.

### Repurposes

A repurpose is an Operation with action `Repurpose`, built with HBEP-7's repurposing. It is planned, its cost is shown and it is confirmed like any other, and it needs no Approval (owner, 14 Nov 2026). The lifecycle controller refuses one that fails HBEP-7's rule (open question 7). The Allocation is kept, so no capacity is given back.

### Audit

The audit is the API server's audit log together with the release cause that the lifecycle controller writes. With both, the record says who asked, for whom, what was planned, who approved it and what happened.

- **Today** the launcher logs every API request at the Metadata level, with no bodies (`internal/launcher/k3s.go:55`): the user, the verb, the object, the time and the response code. That names who asked and who approved, but not the plan.
- **The policy** (proposed, by an amendment to HBEP-11). Audit policy levels run from `None` to `RequestResponse`, which logs "request metadata, request body and response body" ([auditing](https://github.com/kubernetes/website/blob/main/content/en/docs/tasks/debug/debug-cluster/audit.md), accessed 2026-11-14):
  - this HBEP's kinds, Operation, Approval and ApprovalPolicy: their writes (create, update, patch, delete and deletecollection) at `RequestResponse`, so the log holds each write with its purpose, the plan and the per-target outcomes from the controller's status writes, and each Approval with the plan it names; their reads at `Metadata`, since the controllers list them on every pass; and no logged body carries `managedFields`;
  - the lifecycle controller's writes to Allocations (update, patch, delete and deletecollection; a create stays at `Metadata`) at `Request`, so the release cause is logged before the delete that follows;
  - the controllers' Lease renewals and reads in `hpcburst-system` at `None`: they carry no decision, and they would fill most of the log;
  - everything else at `Metadata`, so a Secret's content is still never logged (HBEP-11, Security).
- **The release cause.** Before the lifecycle controller deletes an Allocation, it writes the annotation `hpcburst.groundnuty.github.io/release-cause`. It holds the rule followed, the reason the controller already computes (`internal/lifecycle/writes.go:106`, such as "released when idle, after 30m" or "its deployment was deleted"), or the Operation's namespace, name and UID. So a retention release names its policy in the log, with no approval asked. A committed target that a failure releases first (a gate miss, `RestartLoop`, an Allocation failed or lost) keeps the failure's own cause, and its outcome is `Done` naming the failure; the plan, not the cause, shows that the Operation would also have released it.
- **What happened at the provider** is the Allocation's accounting record, `acct-<UID>`, with its job's final state and hours (HBEP-8, Provider accounting). The log holds the delete that cancelled it.
- **Kept for the grant** (owner, 14 Nov 2026). The launcher keeps every rotated file, with `--audit-log-maxbackup=0` and `--audit-log-maxage=0`. Today it keeps three old files of 100 MB (`internal/launcher/k3s.go:106-110`), and the API server's default removes files after 366 days. For both flags, 0 means no limit ([kube-apiserver](https://github.com/kubernetes/website/blob/main/content/en/docs/reference/command-line-tools-reference/kube-apiserver.md), accessed 2026-11-14).
- **Compressed when cold.** `--audit-log-compress`: "the rotated log files will be compressed using gzip" (same source). Only the file being written stays plain.
- **Deleted only after a person confirms.** Nothing in the framework deletes an audit file. `hpcburst logs prune --audit` (beta, proposed; HBEP-11, Single-user host; amended 2026-12-29) lists the rotated files older than its `--older-than` whose newest entry (`stageTimestamp`) is also older than the grant's end, the latest `grantEnd` of the stack's Providers, and deletes them only after a person types their number, asked at a terminal; it refuses to delete when its input or output isn't one, so no scripted run deletes an audit file (with `--json` it only lists). That confirmation stays procedural (Notes). With no Provider, any Provider recording no grant end, a Provider the stack has had now gone, or the Providers not readable, it lists none (Open questions 12).
- **Size.** Not measured. Beta measures a week of the log on the alpha host under this policy, before the policy is fixed.

### Server-side dry run

A direct write sent with `dryRun=All` (`kubectl --dry-run=server`) runs admission, the capacity guard included, and stores nothing: "dry-run requests will not be persisted in storage or have any other side effects" ([API concepts](https://github.com/kubernetes/website/blob/main/content/en/docs/reference/using-api/api-concepts.md), accessed 2026-11-14). So an agent checks a ModelDeployment edit, or whether the guard refuses it, with no effect. A dry-run write cannot show what the controllers would do, since they never see it; an Operation's plan does. The admission policies have no side effects, so they need no dry-run case.

### Inventory

`hpcburst inventory` reads the API and stores nothing. For every ModelDeployment, Allocation and Instance in the namespaces the caller can read, it lists:
- the owner and purpose;
- the phase, the Provider and the hard end;
- the effective retention policy, and the `idle-since` anchor (HBEP-7, Retention), so kept Allocations with no Instance stand out;
- each Provider's last successful read, with its age (HBEP-4, Provider status);
- the Operations waiting for approval;
- for each Instance, whether the front routes to it (beta, proposed; #834; amended 2026-12-29), from the front's routing record (HBEP-5, Request path): whether it is a routable member and eligible, whether it is paused, and the reason when it is not; for each deployment, how many of its Instances are eligible; and the record's age. It says "not known", never a guess, with the reason, when the record is absent, older than 10 minutes (twice the front's refresh), when its run ID is not the one on the heartbeat `Lease` `front`, when that `Lease` is stale (HBEP-8, Observers), when that `Lease`'s `renewTime` or the record's write time is more than 30 s ahead of the command's clock ("the front's clock is ahead of this one"; within 30 s ahead, a record written after the command's clock is current, its age not known), or when either could not be read (a refusal or a failed read is "not known", and never fails the inventory), so an old record, or another front's, never poses as current. An Instance the API lists and a current record does not is "not in the front's record": outside the namespaces the front watches, or newer than its last write. The record is an API object, so the inventory stays a read of the API and works off the host; the agents read it, and the `Lease`, through the role `hpcburst-front-routing-read` (Identities and roles).

`--json` gives agents the same. Orphans come at stable: HBEP-11 (Risks) has controllers report tagged jobs with no Allocation, and no code does yet; `TunnelOrphaned` covers tunnels only (HBEP-8, Reasons in alpha).

### The CLI

The first commands, in beta. They use the caller's own kubeconfig (`KUBECONFIG`, or `--kubeconfig`), and never fall back to the launcher's admin kubeconfig, so an agent never acts as the admin by accident:
- `hpcburst inventory`;
- `hpcburst scale <md> --instances N`, `hpcburst end <md> [--delete]` and `hpcburst release <allocation>... | -l <selector>`. Each creates an Operation, named by `--key` or else by a generated name that it prints, waits for the plan, prints it with its costs, and asks for confirmation at a terminal. Without a terminal it prints the plan and exits;
- `hpcburst end <md> --now` (proposed; HBEP-7, The recorded end; amended 2026-12-27): no Operation. It sets `spec.endTime` to now when it is unset or later than now and the deployment's end is not recorded, with a resourceVersion precondition. It never moves the end later, and writes nothing on a deployment whose end is recorded or whose end time is already past. It is for a caller who may edit `spec.endTime` directly; an agent identity's earlier end is refused by the capacity guard, as above, and the agent uses `hpcburst end`;
- `hpcburst reopen <md>` (beta; HBEP-7, The recorded end; #834; amended 2026-12-29): no Operation. It sets the annotation `hpcburst.groundnuty.github.io/reopen` to the deployment's recorded end, `status.ended.time` exactly, with the resourceVersion it read as the precondition. It refuses, naming the fix, a serving window's end, which is final, and a `spec.endTime` that has passed, which a reopen would end again in the same pass; it writes nothing when nothing is recorded or the end was already reopened. It never moves the end time itself: an `--end-time` flag would make an agent command move an end later, a lifetime extension, and `end --now` is approval-free only because it is earlier-only. Like `end --now`, it is for a caller who may edit the ModelDeployment: an agent identity (one made by `hpcburst identity add`) is refused, since the capacity guard lets it edit only the purpose annotation, and the command says so; the host's operator identity (the admin kubeconfig) can reopen.
- `hpcburst confirm <operation> --plan <id>`;
- `hpcburst approvals`, the Operations that the caller may approve, and `hpcburst approve <operation> --plan <id>`;
- `hpcburst operation <name>`: the plan and the per-target report;
- `hpcburst identity add|renew <name>`, a launcher command on the host;
- `hpcburst check <md>`, the model checks against a served deployment, read-only (Operator checks; amended 2026-12-26);
- `hpcburst keys issue|revoke|list|reload` and `hpcburst restart front`, launcher commands on the host (Client keys and the front's restart; amended 2026-12-29);
- `hpcburst staging list|prune`, a launcher command on the host that lists what each cluster Provider's staging directory holds and prunes what no deployment uses (HBEP-11, What is staged; amended 2026-12-29). `prune --confirm` deletes files on shared HPC storage: an agent operator takes its human's go before it confirms, as for any act it can't undo. Prune when the Provider has no warm capacity, typically after the deployments there have ended: `prune` refuses a Provider with a warm, kept or kept-after-failure Allocation, and names it.

### Client keys and the front's restart (beta, proposed)

Added 2026-12-29 (#834; the science agent's rulings of 29 Dec 2026 (#834, comments 8170730852 and 8170753546)). The front's client keys change without a restart (HBEP-5, Request path, step 1), and the front restarts alone, as commands, where an operator wrote a key script, deleted files and sent SIGTERM to a process ID read from the supervisor's state.

- **The file** is the one the front's configuration names (`clientKeysFile`). The commands find that configuration in this order: `--front-config FILE`; else the running host's record of `up`'s front configuration (the state directory's); else the last start's options, `last-up.json`, which `down` keeps (HBEP-11). With none, or with a front configuration that names no file, a command is a usage error (exit 2). A relative `clientKeysFile` is resolved against the state directory, where the supervisor runs the front, so the commands and the front read one file. The file's format is unchanged (HBEP-5, Parameters).
- **Every read of the file** is the front's own loader (`O_NOFOLLOW`, a regular file, mode 600, owned by the caller, at most 1 MiB, every entry checked), before `list`, before an edit and after it; a file the loader refuses is a failure (exit 1) that names the problem, never a key. The one exception: `issue` on a file that does not exist creates it, with its one key, so the first key needs no hand-made file.
- **`hpcburst keys issue <id> (--out FILE | --key-file FILE) [--front-config FILE] [--state-dir DIR] [--json]`** adds a key, and takes exactly one of the two, else a usage error. With `--out`, a new key, 256 bits from the system's random source as 64 hex digits, is written to FILE, created exclusively with mode 600. With `--key-file`, the operator's own key is imported from FILE, read with the same checks as the keys file (`O_NOFOLLOW`, a regular file, mode 600, owned by the caller): its one line, without its line end, must be printable ASCII with no space, so that a bearer header can carry it, and at least 32 characters, since `/healthz` publishes the keys file's sha256 on loopback, which every local user can reach, and a shorter key could be guessed from it (amended 2026-12-29, a rider). An issued key has 64; a hand-written keys file is not checked for length. It prints the id and the paths, never the key. It refuses an id or a key already present.
- **`hpcburst keys revoke <id>`** removes the key, and refuses the last one: the front refuses a file with no key. A revoked id may be issued again, since the records carry times.
- **`hpcburst keys list`** prints the ids, never a key.
- **The lock:** each command holds an exclusive lock on `<keys file>.lock` beside the file, waiting up to 30 s for another command's, from before it reads the file until its reload's result is known (`list` and `reload` included), so two commands never interleave their edits or their checks.
- **Each edit** writes an exclusive mode-600 temporary file in the file's directory, checks it with the front's own loader, renames it over the file and syncs the directory, then reloads.
- **The reload** (`hpcburst keys reload`, for a hand edit, and each edit's) signals the running front only when it reads the configuration the command found: when the command was given another one with `--front-config`, it signals nothing and exits 3, saying the running front reads another configuration. It waits, within its 30 s, until `/healthz` answers with `keys` (HBEP-8, Usage records), so the front has read its keys and catches the signal. It then reads `keys.attempts`, opens a pidfd for the supervised front, checks through it, as the launcher's handles do (`internal/launcher/handle.go`), that the process is the front the supervisor recorded (its boot and start time) and is still running, and sends SIGHUP through it. It waits for an attempt past the count it read whose `lastAttemptSha256` is the sha256 of the file as it holds it under its lock: an attempt that read other bytes (another reload's, from before) is not its own, and it waits on. **Exit 0** when that attempt took (`generation` advanced, `sha256` the file's). **Exit 1** when the front refused it (`lastError` from that attempt; the old set stays in force). **Exit 3, the outcome unknown**, as `can-submit`'s and `check`'s exit 3 is: no attempt that read the file within the wait (the front may never have had the signal, or reads another file, its path changed without a restart), `/healthz` not answering, or no front running. The edit then stands. With no front running, it takes effect at the front's next start, which the command says; otherwise the command says to run `hpcburst keys reload` once the front answers.
- **`hpcburst restart front [--state-dir DIR] [--json]`** first runs the front's own start-time checks of its configuration, short of binding its ports (the front's loader, the dial-home address for its mode, the bulk path's settings), and the keys file's loader, and refuses to stop the front when one fails (exit 1, naming it). It then reads the supervisor's record of the front (its restarts and last exit), opens a pidfd for the supervised front, checked as above, and sends SIGTERM through it. The front stops as on `down`; if it has not exited within `FrontTermGrace`, the supervisor's own grace between SIGTERM and SIGKILL on `down` (`internal/launcher/front_supervise.go`), long enough for the front to cut its requests and close its usage sink (HBEP-5, Time-outs and keep-alive, the stop order), the command sends SIGKILL through the same pidfd, since the supervisor kills only on its own stop. The supervisor then starts it again, after its backoff, and the command waits up to 2 minutes for a new process ID, `/healthz` healthy, and the keyless probe's 401 (HBEP-11). Exit 0 when it is back. Exit 1 when it came back but `/healthz` or the probe says otherwise, or when the supervisor's record shows the new front exited again (more restarts than one, and its last exit after the command's signal): it crashes at start, and the command names that last exit. Exit 3 when no host runs, when the supervisor holds the front in its backoff with no process to stop, or when the wait ends with nothing known. Exit 2 when no front is configured. **It cuts the clients' streams and drops every Instance's frpc tunnel until each registers again** (HBEP-5, Time-outs and keep-alive, the stop order; Operational readiness), so a key change uses `keys reload`, never a restart: the restart is for a change to the front's configuration, or for a front that misbehaves.
- No command raises an Event. The front logs each reload with its generation.



### Operator checks: `hpcburst check` (beta)

Added 2026-12-26 (#834; the owner's principle there: "if the framework is good enough then you should not be needed"). `hpcburst check` runs the model checks that the live model rows run (#735, #822; attach mode #829; the parsers' markers #832) against a deployment that is already served, as an operator command with a verdict a person can read and a JSON form an agent can parse. It is an agent command (The CLI): it acts with the caller's own kubeconfig, never the launcher's admin one.

The study operator's own runbook of December 2026 shows the need: its `verify` judged a stack only by its front's answers (a keyless request refused, a keyed one answered) and its health, and nothing it ran judged whether a deployment served correctly; that took the test harness. This command is that judgement, per deployment.

    hpcburst check <md> --front <url> --key-file <file> [-n NS] [--images] [--hub-token-file <file>] [--timeout <duration>] [--json] [--kubeconfig <file>]

It checks a served deployment. A managed one (HBEP-5) has no Instance to check, and is refused with exit 2.

**What it reads, and nothing else.**
- From the API, as the caller (`--kubeconfig`, else `KUBECONFIG`, as The CLI says): the ModelDeployment (get); the Instances of every ModelDeployment of the same model in the namespace (list), since the pinned name below reaches them all; and the Instance's identity record (`spec.identityRecord`; HBEP-11, Ownership, records and deletion) and verification record (`status.verificationRecord`), two ControllerRevisions (get), for each Instance it judges. Like every agent command it also makes one SelfSubjectReview to learn who the caller is (`docs/agent-cli.md`, The credential), which Kubernetes allows every authenticated identity and which stores nothing. The agent role already grants every read (`config/rbac/agents-narrow.yaml`).
- From the front (`--front`: `http` or `https`, a host and a port, no path, no credentials; https uses the system's roots): only `POST /v1/chat/completions`, with the key in `--key-file` (mode 600, owned by the caller; HBEP-5, Request path) as the bearer, and every request naming the deployment pinned to its Provider and display ID, `<model>@<provider>/<12 hex>` (HBEP-3, Naming levels). It follows no redirect. Each request is bounded by 8 minutes, whatever the deployment's `routing.maxRequestDuration` says, and the run by `--timeout`, 15 minutes by default (a rider of 29 Dec 2026): past it the checks not yet made are `unknown` (exit 3) and the output names the deadline that cut them, in the text and in JSON; a request in flight at it is cut by it.
- From the Hub, only when the deployment's spec has no chat template of its own: the checkpoint's template files at its pinned revision, read as the controller reads them (with `--hub-token-file`, mode 600, for a gated checkpoint; HBEP-3).

**What it writes: nothing.** It creates, changes and deletes no object (the SelfSubjectReview is answered and kept nowhere), sends no request but those chats, and starts no process. The keys are never printed, logged or put on a command line.

**Which Instances it checks.** The pinned name selects by Provider and display ID only (`internal/front/route.go`, `levelMatches`): the front routes it to any `ready` Instance, of any ModelDeployment of the model, that has that Provider and display ID, and no request can name one Instance. So the command judges the deployment's own `ready` Instances (its controller owner reference names the ModelDeployment by name and UID), those `ready` when the run starts: with one, as before; with more (a handover in progress, or `spec.instances` above 1; amended 2026-12-29), every one of them, when they all share one Provider and display ID, which is the pinned name. When they span more than one Provider or display ID (instances on two Providers or accelerator classes, or a handover from an old ID to a new one), the run is UNKNOWN naming them, and no request is sent, since one pinned name cannot reach them all and judging some of them would pass the others unseen. Each attempt is sent with a fresh `x-session-id`, a prefix of the run and a counter, so that the requests spread over the ring (HBEP-5, Conversation key). A check makes at most 6 attempts in all, whatever answers them (the image check's pair counts as one), and stops early once every judged Instance has answered it. It also stops after an attempt, both requests of the image pair sent, that the front refused: a request with no HTTP response, or a 401 or 403 the front emitted (`Hpcburst-Emitter: front`, or none: the client key refused), which is `unknown` for the run, since the front would answer the next attempt no better; an Instance's own 401 or 403 (`Hpcburst-Emitter: instance`) is `unknown` for that Instance, and the attempts go on to the others (a rider of 29 Dec 2026, made precise the same day). The spread is not a guarantee: the front's load bound can keep a busy Instance from every key, a front whose `sessionHeaders` leaves out `x-session-id` sends every attempt to one Instance, and 6 attempts cannot reach more than 6 Instances. An Instance a check did not reach is `unknown` for that check, "not reached in 6 attempts", never a pass.
- **Whose reply it is.** A reply is an Instance's when it carries `Hpcburst-Emitter: instance`, and is judged against the Instance its `Hpcburst-Instance-Uid` names. A reply the front emitted (`Hpcburst-Emitter: front`, whether or not it names an Instance) is judged as today with one Instance, for the run: no answer, or a 401 or 403 (the key refused), is `unknown`; every other front reply, a 503 included, fails the check it answered and fails attribution. An Instance's reply that names an Instance of the deployment's own that was not `ready` at the start (it became `ready` during the run; the command reads the deployment's Instances again to tell) is listed as a later Instance's: it counts toward the check's 6 attempts, is not judged, and is no attribution failure. One that names another deployment's Instance fails attribution. This holds with one judged Instance too (a rider of 29 Dec 2026): once a later Instance has answered, the deployment has more than one `ready` Instance, so that check's next attempts and every later check's carry a fresh `x-session-id` (HBEP-5, Conversation key), and a run that hears from no later Instance sends the requests it always did.
- **Each check, for each judged Instance,** is judged from the replies that name it and from its own objects: the deployment ID (1) from its `spec.deploymentID`, labels and identity record, and the ID recomputed from the current spec with its own identity record's accelerator class and files (`internal/modelcheck/recompute.go`), as with one Instance; the KV (6) from its `status.kvCacheTokens` and verification record. With no reply naming it, a check of replies is `unknown` for it, and attribution (8) too. The stream (7) is judged once: its attempts, up to 6, go on until one reaches a judged Instance, whose result it is; it is not applicable for the other judged Instances, and with no judged Instance reached it is `unknown` for the run.
- **The verdict** is FAIL when a check failed for the run or for any judged Instance, else UNKNOWN when one is `unknown`, else PASS (The verdict and exit codes).
- None: UNKNOWN naming why, and no request is sent. The reason comes from what the command already reads, the ModelDeployment and the Instances, with no further read: the deployment's `Degraded` condition's reason and message when it is `True` (a deployment that never provisions, such as one whose lease is shorter than the lead an Instance needs, `PartitionTooShort`, shows it there), and each of the deployment's own Instances with its phase and every condition that stands in its way, judged by that condition's own polarity: `Verified`, `Qualified`, `WarmedUp`, `Healthy` and `TunnelConnected` stand in its way when they are `False` or `Unknown`, and `AgentUnreachable` when it is `True` (`api/v1alpha1/conditions.go`). Each is given with its reason and message as the controller wrote them, which can hold the operator's own local paths. With no Instance at all, the reason says so. (Added 2026-12-26, from #834's live run.)
- Another deployment's `ready` Instance on the same pinned name (another deployment of the same model and ID on that Provider): UNKNOWN naming it, and no request is sent, since the pinned name cannot tell them apart and a reply from it is not this deployment's. (The science agent's ruling of 26 Dec 2026 allowed an `--instance` choice; it is left out, since no request can be steered to one Instance.)

**The checks.** This section defines them; the live model rows run the same code.
1. **The deployment ID.** Each checked Instance's `spec.deploymentID` (64 hex), its deployment-ID label, its identity record's name (`id-<12 hex>`) and labels, and every reply's `Hpcburst-Deployment-Id` agree and are well formed. And the ID recomputed with `pkg/deploymentid`'s `Compute` equals the Instance's: from the ModelDeployment's current serving spec, built by the one function the lifecycle controller also builds it with (exported for both), with the checkpoint's file list and accelerator class from the identity record's canonical object, and the chat template's hash from the spec's own template when it has one, else from the checkpoint's template files read from the Hub as the controller resolves them (`pkg/deploymentid`, `ResolveChatTemplate`). The record's own template hash is never reused: it may be that of a template the spec has since removed. So a stale Instance from before a spec change does not pass under the deployment's name (the limit reported on #735, 16 Dec 2026). A recomputed ID that differs is UNKNOWN naming both IDs, not a failure: the Instance serves a spec the deployment no longer holds, which a handover can leave for a while. A template that cannot be read from the Hub leaves the comparison UNKNOWN. Both are decided before any request, so none is sent. The job's name in the cluster's queue and the Allocation's tag are not read (they need the cluster), and the output says so.
2. **The text check.** One chat asking 17 × 23, `max_tokens` 8192 (a reasoning model's trace must finish): HTTP 200, `finish_reason` `stop`, and `391` as a whole number in `message.content`. A `finish_reason` of `length` is its own failure, "reasoning cut at max_tokens", never a wrong answer.
3. **The tool check**, when the deployment's flags turn on auto tool choice (`enable-auto-tool-choice` with a `tool-call-parser`); without them it is not applicable. One chat with a `get_weather` tool and `tool_choice` `auto`, `max_tokens` 8192: HTTP 200, `finish_reason` `tool_calls`, a function call of `get_weather` whose arguments parse as a JSON object with a non-empty string `city`, and no raw tool-call markup in `message.content`. The markers are the engine's parsers' own (the shipped package lists each with its source), so a call the parser did not take out fails even beside a parsed one. The call's `id` is not read.
4. **The image check**, only with `--images`; otherwise not applicable. A red and a blue 64 × 64 PNG, inline as base64: each answer names its own colour and not the other's.
5. **The fingerprint check.** Each text reply's `system_fingerprint` is non-empty, judged for the Instance it names. The verification record's fingerprint is printed beside it as information, not compared (as the rows check it today).
6. **The KV check.** Each checked Instance's `status.kvCacheTokens` is at least the deployment's `max-model-len` flag, and the verification record's `maxModelLen` equals that flag (HBEP-7, What the controller reads: the KV cache size). An engine that lowered its context fails. With no `max-model-len` flag, the check needs `status.kvCacheTokens` at least the verification record's `maxModelLen`, the engine's own context, and says the flag is absent.
7. **The stream.** One streamed chat of exactly 1,024 completion tokens (`max_tokens` and `min_tokens` both 1,024, `ignore_eos`, and `stream_options.include_usage` for the usage chunk the count is read from), complete and not cut. Its rate is printed, with no threshold.
8. **Attribution.** Every reply carries `Hpcburst-Emitter: instance` and names this Provider, this deployment's display ID, and one of the judged Instances by name and UID (HBEP-5, Attribution), the one its other checks judge it against; a later Instance's reply is listed, not counted (Which Instances it checks). A reply the front emitted, or one naming another deployment, Provider or Instance, is not attributed.

What a check cannot read in this mode (the engine's logged KV line, the staging the agent logged) is printed as not read, never as passed.

**Each check's result** is one of `ok`, `fail`, `unknown`, `notApplicable` or `notRead`, the same words in the text and in JSON. A check is judged only on the replies of its own requests that got an HTTP response other than 401 or 403. A request with no HTTP response at all (a refused connection, a DNS or TLS failure, no headers within its bound), or answered 401 or 403 (the key refused), makes every check that needs that reply `unknown`, never `fail`. Every other response is judged, so a 503 the front sends fails the check it answers, and a stream that got its headers and then broke off fails the stream check. The shared package reports these results; the live rows, which made the deployment themselves, count `unknown` as a failure, as they do now, so their verdicts do not change.

**The verdict and exit codes.**
- `0` PASS: every check `ok`, `notApplicable` or `notRead`.
- `1` FAIL: a check `fail`ed. A failure judged on a real reply wins over every UNKNOWN.
- `2` a usage error, or a managed deployment.
- `3` UNKNOWN: no check failed, and a check is `unknown` or a condition decided before any request holds (no `ready` Instance of the deployment's own, its `ready` Instances on more than one Provider or display ID, another deployment's `ready` Instance on the same pinned name, an Instance a check never reached (and nothing failed), an ID recomputed from the spec that differs, a template that cannot be read, an API read that failed). UNKNOWN is never a pass. (`hpcburst status`'s 3, "stopped", is another command's.)

**Output.** Text by default: one line per check with its result and facts, then the verdict and the deployment, Instance, ID and engine it checked. With more than one Instance judged (amended 2026-12-29), the text gives each Instance's lines in turn, and Check also holds `instances`: per Instance `{name, uid, provider, deploymentID, checks, verdict, reasons}`, its checks as `{"name", "result", "failures", "facts"}`; Check's own `checks` are then each check's worst over the Instances and the run, each failure naming its Instance or the run, and its `deploymentID` the one recomputed from the spec. It also holds `laterInstances` (`{name, uid}`, replies from Instances that became `ready` during the run). `--json` gives `{"schemaVersion": 1, "check": Check}`, where Check holds the deployment, the Instance (when one was checked), the full ID, the engine's version and image digest, each check as `{"name", "result", "failures", "facts"}`, and `"verdict": "pass" | "fail" | "unknown"` with its reasons.

**The code lives in one place.** The checks, the requests and the verdict are one shipped package, which `hpcburst check` and the live model rows both call. The rows' harness (`internal/alpha`) is not shipped and pulls in test harnesses, so nothing shipped imports it; the attach row (`alpha-sano-model-attach`) becomes a thin wrapper over the shipped package.

**Test plan.** Dry tests through the command, against a fake front and engine, where each check can fail on its own (a wrong answer, a cut reply, a missing or unparsed tool call, raw markup, a wrong colour, an empty fingerprint, a lowered context, a short stream, an unattributed reply), a handover's two `ready` Instances (each judged by the replies naming it; one a check never reaches is UNKNOWN for that check; one failing a check fails the run; a front-emitted reply fails its check; a reply from an Instance that became `ready` during the run is listed, not judged, and counts toward the 6; a front 401 is UNKNOWN; Instances on two Providers or IDs are UNKNOWN; a stream that reaches only a later Instance is UNKNOWN), and the UNKNOWN cases (no `ready` Instance, another deployment's Instance on the same pinned name, a recomputed ID that differs, a spec template removed since the Instance started, the front unreachable, a 401). A fake that always answers correctly proves nothing and does not count. **No ready Instance, with its reasons:** a deployment `Degraded=True PartitionTooShort` with no Instance names that reason and message; a deployment with `Degraded=False AsDesired` (as the controller writes it on a deployment that is not degraded) names no `Degraded` reason; an Instance `verifying` with `Verified`, `Qualified` and `WarmedUp` `True`, `AgentUnreachable=False` and `TunnelConnected=Unknown ProxyListUnreadable` names the Instance, its phase and only `TunnelConnected`; the same Instance with `TunnelConnected=False` names it too, and one with `Healthy=False` names that; one with `AgentUnreachable=True` names it; and a non-ready Instance of another ModelDeployment of the model in the namespace, and one of an earlier deployment of the same name (another UID), are not named. Each is UNKNOWN (exit 3), and the fake front takes no request. A reason that lists every condition whatever its polarity, none, only the `Unknown` ones, a `True` positive condition, the `AsDesired` reason, or another deployment's Instance, fails. A guard test checks that the command calls no API write but the SelfSubjectReview and sends no request but the chats and the Hub reads.

**Graduation, beta to stable** (the science agent's ruling on #840, 26 Dec 2026): an operator uses `hpcburst check` and `hpcburst can-submit` through one study's serving windows in place of its own scripts (in December 2026, the study operator's `verify` and `idle` targets), with no developer help.

### Stable: subscriptions, owner leases, reservations, orphans

- **Subscriptions** follow S8 (Notes). Until they exist, agents follow state as controllers do: a list, then a watch from its `resourceVersion`, and a new list when the watch falls behind compaction (HBEP-11, Test plan). Status conditions are the truth, and Events, kept 7 days, are best-effort edges (HBEP-8, Events, Retention).
- **Owner leases.** Lean: a `Lease` per owned ModelDeployment, owned by it so that garbage collection removes it, with the owner as holder and the owner lease's duration; an admission policy lets only the holder renew it, and a take-over sets the new holder to the requester. What expiry does is open question 5.
- **Reservations** follow open question 6.
- **Orphans** in the inventory need the Provider's controller to list tagged jobs with no Allocation (HBEP-11, Risks).

### Later work: the tool server

A tool server for language-model agents is postponed (owner, 14 Nov 2026: "tool server comes last in this and we can postpone building such a thing"). It is in none of this HBEP's stages. Lean: when it is built, it is a thin layer over the same API calls and the CLI's plan, confirm and approve steps, never a second path around the guard.

### Proposed event reasons

HBEP-8's Reasons table gains these only with the code that raises them:
- `PlanStale` (`degraded`, regarding the Operation): an approved or confirmed plan turned stale at execution;
- `OperationPartlyFailed` (`failing`, regarding the Operation): a target failed.

Events for stops that an Operation asked for keep their existing reasons, carry the Operation in `related`, and name it in the note, so a planned stop names its actor and its operation (HBEP-8, Notes). A plan waiting for approval shows in the Operation's phase and in `hpcburst approvals`, with no event.

### What other HBEPs change

Each change is an amendment, merged in its own PR before the code that needs it (HBEP-1, Building from an HBEP):
- **HBEP-1:** its lifecycle table names `alpha` as the stage the `implemented` PR records (HBEP-1, Lifecycle, step 6), and this HBEP's first stage is beta. The amendment lets an HBEP whose Graduation criteria start at beta record `implemented` with stage `beta`. Like every change to HBEP-1, it merges only on the owner's word, and before HBEP-10's first `implemented` PR.
- **HBEP-11:** the three kinds in the API table; under Admission, the capacity guard and the two identity pins, and its sentence on a webhook for these gates; under Single-user host, the agent and controller identities, the roles, the global policy and the audit policy and rotation; and its Risks line "An approval for it comes with HBEP-10". Lean for that line: removing the CRD guard stays a person's explicit step (`hpcburst guard remove`), outside approvals, since no agent may write admission policies.
- **HBEP-4:** the `estimate` operation (The release cost), and an optional grant end in the Provider settings (Open questions 12).
- **HBEP-7:** Operations executed in the ModelDeployment's reconcile pass; the release cause written before each delete; and its beta repurposing with no approval (Open questions 3).
- **HBEP-8:** the reasons above, with their code, and the durable log's stage (Open questions 13).

### Test plan

Beta, against S4's fake Slurm and the single-user host, with two agent identities and one person:
- **The guard.** As an agent identity, each of these updates is refused:
  - a lower `spec.instances`, through the object and through `kubectl scale`, an end time set or moved earlier, and a delete, each with a message naming the command;
  - a switch of `spec.source` to `managed`;
  - raising or removing `spec.routing.maxRequestDuration`;
  - adding an owner reference or a finalizer to the ModelDeployment;
  - an edit of `spec.retentionPolicy`, of `spec.providers`, of a label, or of the owner annotation.

  Raising `spec.instances`, a later end time or its removal, an edit of `spec.source.served`, and an edit of the purpose annotation are accepted, and so is an agent's create with any fields. The same refused writes from the person's identity pass, except a change of the owner annotation, which is refused for everyone. A test run under the admin or a controller identity proves nothing about the guard, since neither is in its group.
- **RBAC.** An agent identity cannot update or delete an Allocation or an Instance, write an ApprovalPolicy, or delete a namespace.
- **A plan has no side effects.** An unconfirmed Operation of each action is planned, and the fake Slurm's call log shows no submit, cancel or hold release, only reads and `--test-only`. Nothing in the API changes but the Operation's status. The plan lists every target by name.
- **Confirm.** A confirm whose `resourceVersion` predates a re-plan is refused with a conflict; one refused after only an estimate was filled in is retried with the same plan ID and accepted. An empty or wrong plan ID is refused. A confirm from an identity other than `oldObject.spec.owner` is refused at admission, and so is any update that changes `spec.owner`. An Operation never confirmed never runs.
- **Stale plans.** Between approval and the start of execution, start the pending Allocation, make another Instance ready, or edit the policy that applies: the Operation turns `Stale`, nothing runs, and its approval no longer counts.
- **What needs approval,** in fixtures whose expectations are worked out by hand from HBEP-7's rules, never by the planner's code: a scale-down that cancels a pending Allocation needs approval; one that drains a ready Instance while another stays ready, its Allocation under `Keep` with no date before its hard end, on a profile with no `maxIdle`, does not; the same drain under `ReleaseWhenIdle`, or under a keep date before the hard end, does; every target that lowers capacity shows its cost, approval or not; an `End` does; releasing a kept empty Allocation does; one under `ReleaseWhenIdle` past its limit is released by the controller with no Operation, and its release cause names the rule.
- **Approvers.** An Approval that names another identity as approver is refused at admission. One from an identity outside every policy that applies does not count. A ModelDeployment policy overrides its namespace's, and the global policy applies only when no other does. Where a Provider policy and a namespace policy both apply, an approval under one alone does not run the plan, and one under each does. With no policy at all, the Operation waits. A test in which the requester approves its own plan proves nothing about relayed approvals; the test uses two identities, one outside the policy.
- **The owner's example.** A Provider policy names agent A for one Provider, and no namespace or ModelDeployment policy applies. A's plan there runs on A's own approval; A's plan on another Provider waits for the person.
- **The cost.** With the fake's fixed queue waits, the plan shows the median, the p90 and the largest, the lease left and the queue age, each worked out by hand from the fixture's times, and the fake's `--test-only` answer labelled advisory. A failing or slow estimate shows as unknown, never as zero. An expected value computed by the planner's own code proves nothing.
- **Partial failure.** Release two kept Allocations of one deployment, on two Providers, with one Provider failing its cancel: the report shows one done and one failed and retried, never a single refusal. A `Release` naming an Allocation of another deployment is refused. An Allocation whose deployment's name is long, so that its `model-deployment` label is shortened, is found by its `spec.modelDeploymentRef.name`.
- **Idempotency.** Create an Operation, kill the client, and create it again under the same name: one Operation, and one execution. The same name with a different request is refused by the CLI.
- **Restart and retry.** Kill the lifecycle controller mid-execution of a `Scale`: on restart it resumes from the committed targets in status, without re-planning. A target already done is skipped, one whose UID is gone counts as done, and a failed one is retried. Nothing is released twice, and no target outside the committed list is touched, even when the controller's own selection would now pick another (`internal/lifecycle/handover.go:158`).
- **Audit.** After an approved `End`, the API server's audit log holds the Operation's create by the requester, the Approval's create by the approver with its plan ID, the plan and outcome writes, the release cause and each Allocation's delete, each under its own identity. Two agents running as one Unix user are told apart.
- **Rotation.** With a small `audit-log-maxsize`, rotated files are gzipped and none is removed.
- **Owner.** An agent's create of a ModelDeployment that names another owner is refused, and so is anyone's create of an Operation whose `spec.owner` is not the requester. The Allocations and Instances the controller creates carry the owner and purpose.

Stable:
- Stop a subscriber, emit events, restart it: it receives them all, in order per resource; past retention it receives a gap marker.
- Let an owner lease expire on a deployment that serves other clients: it is not released without approval.
- Create a provider job with the framework's tag and no owning resource: the inventory lists it as an orphan.
- Two runners reserve sessions on one deployment: the front admits each up to its booking.
- `hpcburst logs prune --audit` (HBEP-11) with no grant end recorded lists nothing; with one, it deletes only after a person types the count at a terminal.

### Compatibility and upgrades

- The three kinds start at `v1alpha1` and follow HBEP-11's versioning. Operations and Approvals are short-lived; the record that outlives them is the audit log, in Kubernetes' own `audit.k8s.io/v1` format.
- The guard matches agent identities only, so installing it changes nothing for a person or a controller.
- ModelDeployments created before the owner annotation show their owner as unknown.
- **Downgrade:** removing the kinds removes Operations and Approvals in flight; the audit log keeps what they recorded. Removing the guard's binding returns agents to direct edits, the unsafe practice of Motivation.

### Security

- Agent credentials are kubeconfigs of mode 600, one per identity, issued by the launcher; never on command lines or in logs. Agents never get the admin kubeconfig. Agents that share a Unix user are mutually trusted; separate credentials give them attribution only.
- An Approval is accepted only when the writing identity is its named approver, checked at admission, and it counts only toward a policy that applies and names that approver. A confirm is accepted only from the Operation's owner, checked at admission. Operation status, plans included, is written only by the controllers.
- ApprovalPolicies are written only by persons.
- The audit log logs bodies only for this HBEP's kinds and the lifecycle controller's writes to Allocations, which hold no credentials. Purposes are free text that others read; they must not hold credentials, prompts or private data.
- Admin operations (attaching providers, adding and removing models) are Kubernetes API writes under RBAC (HBEP-5, HBEP-11). This HBEP's approvals add a second gate for the irreversible ones.

### Graduation criteria

- **Alpha: none.** The release `v0.1.0-alpha.1` ships none of these primitives: no Operation, Approval or ApprovalPolicy kind in `api/v1alpha1/`; launcher commands only in the CLI (`cmd/hpcburst/main.go:48`); one admin kubeconfig for every user and controller (`internal/launcher/state.go:35`); and an audit log capped at four files of 100 MB (`internal/launcher/k3s.go:106-110`). The framework's alpha needs none: its controller takes no action that needs approval, and the single user changes the spec instead (HBEP-7, open question 8). This HBEP's first stage is beta, so its first `implemented` PR records stage `beta`, once the HBEP-1 amendment allows it (What other HBEPs change).
- **Beta,** built in this order, each step usable on its own:
  1. **The guard:** agent identities and roles, the capacity guard, ApprovalPolicy with the person as default approver, Operations (`Scale`, `End`, `Release`) with a plan, a confirm and a per-target report, Approvals, and the release cost from status (lease left, queue age, the Provider's observed waits, start-to-ready).
  2. **The CLI** for it: `scale`, `end`, `release`, `confirm`, `approvals`, `approve`, `operation`, and `identity add`.
  3. **The audit:** the controllers' own identities, the audit policy and its rotation, and the release cause.
  4. **The estimate:** HBEP-4's `estimate` operation, shown in plans.
  5. **The inventory,** with the owner and purpose annotations.

  `Repurpose` comes with HBEP-7's beta repurposing, whenever that's built, as an Operation action (Repurposes).

  Beta is reached when the Test plan's beta rows pass on the single-user host with two agent identities and one person, and one approved `End` runs end to end on Athena, with its audit trail read back.
- **Stable:** owner leases with expiry and take-over; subscriptions over HBEP-8's durable log (S8); orphans and freshness in the inventory; reservations; and the whole Test plan across two providers, with two agents working at once.

## Operational readiness

1. **Working:** the guard is installed (`hpcburst status`); a test Operation of a test agent identity is planned with current observation times; a guarded write from that identity is refused; the audit log grows, and its rotated files are compressed. A missing guard, a plan that stays `Planning`, or an audit log with no `RequestResponse` entries for Operations says it is not working.
2. **Restart:** Operations, Approvals and policies live in the control plane (HBEP-11), so a restarted controller re-reads them. An executing Operation resumes in its ModelDeployment's next pass, from the targets committed in its status, and is never re-planned.
3. **Silent failure:**
   - a plan that changed a provider: the provider plugin's call log shows it;
   - an execution that ran a different plan than the approved one: the plan IDs in the audit log show it;
   - an approval counted from an identity outside the policy: the audit log names both;
   - a guard that is not installed, so agents edit freely: `hpcburst status` reports it;
   - an agent still on the admin kubeconfig: its writes show in the audit log under the admin's name.
4. **Provider limits:** each `--test-only` estimate is one login-node command per Provider and plan, through the Provider's bounded connection (HBEP-4, Transport). The inventory reads the control plane's last observation and shows its age, never every provider live.
5. **Capacity:** the audit log grows for the whole grant; rotated files are gzipped, and the noisiest entries are not logged. The store holds Operations only for 7 days after they finish. With subscriptions (stable), the events stream never evicts, by the owner's retention rule: a full one refuses new events (HBEP-8, Retention, In the durable log). A subscriber gets a gap marker when it fell behind the stream's first sequence, which a person's confirmed prune moves. Retention per event class is decided at stable within that rule (erratum, 16 Nov 2026).
6. **Idle cost:** the three kinds' objects, the admission policies, and the audit log's disk. No grant hours, and no provider connections until a plan asks for an estimate. Subscriptions, at stable, read HBEP-8's durable log, which comes with HBEP-8's beta.
7. **Rollback:** removing the guard's binding returns agents to direct edits. Operations in flight finish or are deleted. The primitives can be switched off only together with agent access, since agents without them fall back to the unsafe practices in Motivation.

## Drawbacks

- Agents must carry identities and Operation names, and wait for approvals.
- A plan and a confirm double the calls for every request that lowers capacity.
- A person's direct edit bypasses the guard, by design.

## Alternatives

- **A central scheduler that ranks agents' work.** It would decide whose run matters more, which the user, not the framework, knows. Rejected: coordination stays with agents.
- **Rules in agents' instructions only.** The past project fixed most of the problems above by written rules. Rules are skipped under pressure and do not bind new agents; primitives in the server do.
- **Provider access control alone.** A Slurm account says who may cancel a job, not why it runs, who approved its release, or what else belongs to the same purpose.
- **Gate only the controller's delete of an Allocation.** Rejected: an agent releases through the spec edits the controller follows (The capacity guard).
- **Approvers as RBAC grants of a custom verb `approve`,** checked through a ValidatingAdmissionPolicy's `authorizer`, as CertificateSigningRequest approvers are granted `approve` on `signers` ([CSR](https://github.com/kubernetes/website/blob/main/content/en/docs/reference/access-authn-authz/certificate-signing-requests.md), accessed 2026-11-14). It would add no kind. Rejected: RBAC is additive, so a wider grant can never be overridden, and the owner decided that the narrowest scope wins.
- **An admission webhook that checks an approval on every guarded write.** Rejected: it puts a server of ours in the request path that must look up plans and approvals, and the controller that executes already re-reads the state. HBEP-11 runs no webhook.
- **Audit records as ControllerRevisions in the API store.** Rejected: months of records would grow the store, and the lifecycle controller caches every ControllerRevision (HBEP-11, Single-user host, `/readyz`'s `caches`).

## Prior art and reuse

The primitives replace www-2027 practices: a shared gate on a common host (slots per class, load and memory floors, a hold file), scripts that ran dry by default and acted only with an explicit go flag, and restart notices and approvals sent by message.

### Community software reused

| Component | Origin (project, URL) | Licence | How used (dependency, copied code, optional) |
|---|---|---|---|
| Kubernetes API: RBAC, ServiceAccounts, ValidatingAdmissionPolicy, server-side dry run, optimistic concurrency and delete preconditions, SelfSubjectReview, the audit log with its policy and gzip rotation, `Lease` | [kubernetes/kubernetes](https://github.com/kubernetes/kubernetes); [k3s](https://github.com/k3s-io/k3s) | Apache-2.0 | Dependency (HBEP-11): k3s as the single-user host and the team option. Identities, roles, the capacity guard, the identity pins, plan binding and the audit, with no code of ours in the request path |
| NATS JetStream | [nats-io/nats-server](https://github.com/nats-io/nats-server) | Apache-2.0 | Candidate, confirmed by spike S8 (PR #28), for stable: an embedded log; subscriptions are subscriber-kept cursors over stream sequences, with a thin layer of our own for gaps and order |

### Designs and published work borrowed

| Idea | Origin (project, paper or document) | Where it lands here |
|---|---|---|
| A request object that a separate approver approves, and a controller that acts only on approved requests | Kubernetes CertificateSigningRequest ([CSR documentation](https://github.com/kubernetes/website/blob/main/content/en/docs/reference/access-authn-authz/certificate-signing-requests.md)) | Operations and Approvals |
| Removing a finished object after a TTL | Kubernetes Job `ttlSecondsAfterFinished` | Operations are removed 7 days after they finish |
| Audit levels per resource, and rotation that compresses | Kubernetes audit policy; kube-apiserver's `--audit-log-*` flags | The audit |
| Pre-drain and pre-terminate hooks; `paused`, `skip-remediation` and `remediate-machine` annotations | Cluster API ([kubernetes-sigs/cluster-api](https://github.com/kubernetes-sigs/cluster-api)) | Approval gates and switches |
| Management policies; Observe-only import | Crossplane ([crossplane/crossplane](https://github.com/crossplane/crossplane)) | Orphans imported without being managed (stable) |
| Usages for deletion ordering and protection | Crossplane (beta, needs Crossplane core) | Our own kind, when Crossplane core is absent |
| A lease with a holder identity and a duration; server-side dry run | Kubernetes `Lease`; Kubernetes API dry run | Owner leases (stable); dry run of direct writes |
| Dry-run estimates of a submission | Slurm's `sbatch --test-only` | The release cost's advisory estimate |
| Queue fields `guarantee` and `capability`; Open, Closing and Closed states | Volcano | Reservation vocabulary (stable) |

### Field lessons answered

| Lesson | Lesson ID (from the lessons catalogue, HBEP-15) | How this HBEP answers it |
|---|---|---|
| A freed slot went to another user at once; the replacement waited days. | L-1.2 | A release that gives up capacity needs approval, and its plan shows what getting the capacity back costs. |
| Releases and grants pull against each other. | L-13.5 | The plan shows both: the grant hours a release gives back, and the queue time to get the capacity again. |
| No inventory said who had started what. | L-10.17 | One inventory query across providers. |
| Every agent ran as one Unix user. | L-11.1 | Identity is a credential, not a Unix user: one ServiceAccount per agent. |
| Our own job took nodes our pinned follow-on needed. | L-1.3 | The inventory shows every holder and purpose; reservations book capacity. |
| Kill by pattern killed other agents' work. | L-11.2 | Bulk actions select by label, never by pattern. |
| Recorded process IDs pointed at the wrong process. | L-11.3 | Agents address resources by stable names, never by process ID. |
| A dry check ran for real. | L-11.6 | An Operation runs only once confirmed with its plan's ID. |
| An interrupted command had already acted on two clusters. | L-11.7 | Per-target reports; every request that lowers capacity is an Operation with a name. |
| A relayed directive was taken as the owner's decision. | L-14.3 | An approval is accepted only from the approver's own identity. |
| Rules changed mid-run, so earlier rulings went stale. | L-14.5 | An approval names its plan, and a changed plan turns stale. |
| Messages to a session were lost when it restarted. | L-14.1 | Subscriptions survive restarts and resume from a cursor. |
| A request channel went unwatched for long stretches. | L-14.4 | Each subscription's backlog is visible to its owner and the inventory. |
| Agents failed mid-operation, and successors could not tell what was done. | L-14.9 | Operation names as idempotency keys, and per-target reports. |
| Restart announcements were sent by hand. | L-14.7 | Subscribed events replace manual notices. |
| Clients did not coordinate their load on a shared gateway. | L-5.8 | Reservations, which the front honours. |
| Watchers died with the session that started them. | L-10.2 | Durable subscriptions resume from a cursor. |
| Alert pipes delivered late or never. | L-10.4 | At-least-once delivery, durable, with explicit gap markers. |
| Keyword sweeps missed processes, and a respawner revived killed ones. | L-15.2, L-15.1 | Deleting a ModelDeployment ends what it owns; no sweep is needed. |

## Implementation history

- 2026-10-28: proposed (provisional), tracking issue #10.
- 2026-10-28: owner decisions folded in (naming hierarchy, providers behind model names, reassignable allocations, qualification, retention, keys).
- 2026-10-30: Prior art and reuse filled from the state-of-the-art evaluation.
- 2026-10-30: spike S8 (PR #28) findings carried in.
- 2026-10-30: aligned with HBEP-11 becoming implementable: the API host row.
- 2026-10-30: HBEP-7's alpha takes no action that needs approval and repurposes nothing; noted under the repurpose question.
- 2026-10-30: admin operations are Kubernetes API writes in alpha, as HBEP-5 now says.
- 2026-11-14: implementable. The owner's decisions of 14 Nov 2026 on issue #10 folded in: approvers set globally and overridden per Provider, namespace and ModelDeployment, a person by default; no approval for a repurpose under policy; the audit kept for the grant, compressed when cold and deleted only after a person confirms; a tool server last, postponed. Design details written for beta on the Kubernetes API: agent identities and roles, the capacity guard, Operations with plans, release costs and confirms, ApprovalPolicy and Approvals, and the audit on the API server's log. S8's subscriptions decided for stable. Every other open question decided with its source, or left open with what decides it.
- 2026-11-14: revised by its review round (Astra and Fable, PR #582): the capacity guard is an allowlist; every target that lowers capacity shows its cost, and a drain that its retention turns into an early release needs approval; an Operation's owner is `spec.owner`, and a ModelDeployment's owner annotation is immutable; execution commits its targets and never re-plans; a `Release` covers one ModelDeployment; the roles split for cluster-scoped reads; a Provider policy and a namespace policy both apply until the owner decides their order; the interface's record relabelled; and an HBEP-1 amendment listed for a first stage of beta.
- 2026-11-15: two owner decisions (issue #10): where a Provider policy and a namespace-side policy both apply, both must approve; and the audit log is readable by whoever may read the launcher's state directory on the host.
- 2026-11-15: errata: three admission policies, not two; open question 12 decided by the amendment following this HBEP; `Repurpose` comes with HBEP-7's beta repurposing, not at stable.
- 2026-11-15: open question 13 decided: the durable log is HBEP-8's, at its beta, and this HBEP's subscriptions over it come at stable (an amendment, PR #588).
- 2026-11-15: erratum (the science agent's ruling on #589's plan, Q7): ApprovalPolicy names are plain forms that admission checks, in place of a hashed long-value name, which CEL cannot compute.
- 2026-11-15: a confirm exists only by an update that follows a written plan (for #589).
- 2026-11-15: the capacity guard's allowlist admits an agent's change of `spec.hedgeWidth` (for #604, #589).
- 2026-11-16: erratum (the science agent's ruling on #589's plan, Q10): `EndStarting` joins the plan's effects and What needs approval, with the drain's rule. A scale-down ends an Instance that is still starting on a started Allocation (HBEP-7, Reconcile loop, step 7), which neither drains nor cancels a pending Allocation, and the effect list had no entry for it.
- 2026-11-16: erratum: the events stream never evicts, so a gap marker marks a subscriber behind a confirmed prune (HBEP-8's amendment of the same day, revised by its Fable review, PR #615).
- 2026-11-16: a failure no retry can fix is final, and an Operation with only done and finally failed targets finishes `PartlyFailed` (for #664).
- 2026-11-16: the committed effect is checked by value before anything is released; if a spec edit undid it, the Operation fails finally with `SpecChangedSinceCommit` (for #664).
- 2026-11-17: `LastReadySinceCommit` applies only to a `Scale` above zero; a final outcome is never acted on again (for #664).
- 2026-11-17: an untaken unit gives back its share of the count, absolute and recorded; a target whose job started since the commit is kept warm by a durable mark, with a finalizer for `End` with `delete` (for #664; revised by its Fable and Gemini Carbon reviews, PR #698).
- 2026-11-17: kept warm, protect first: every committed `CancelPending` Allocation target is marked before any act, a marked and started Allocation is skipped by retention and the shutdown, and the finalizer is a level rule (the owner's choice; for #664's fix round).
- 2026-11-17: erratum (the science agent's ruling on #664, 17 Nov 2026): a committed target that a failure releases first (a gate miss, `RestartLoop`, an Allocation failed or lost) keeps the failure's own release cause, and its outcome is `Done` naming the failure; The release cause had no entry for a release that a failure and an Operation both reach.
- **2026-11-17: erratum** (Audit). By the science agent's S3 ruling on #660, 17 Nov 2026. The policy was left to be fixed by the measurement of the log's size (Audit, Size), and S3's measurement decided it: in the combined run (`internal/audit/e2e`), the controllers' lists of this HBEP's kinds, logged with their whole answers, were about half of an idle controller's log. So this HBEP's kinds are logged at `RequestResponse` for their writes (create, update, patch, delete and deletecollection) and at `Metadata` for their reads, and no logged body carries `managedFields`. The policy's "writes" to Allocations are update, patch, delete and deletecollection, so a create of an Allocation stays at `Metadata`. The controllers' Lease renewals and reads are at `None` in `hpcburst-system` alone, where their locks live, since a level is chosen from the request before the API server answers: a controller's Lease request in another namespace is logged at `Metadata`, refused or not. The size of a live week stays to be measured.
- 2026-12-26: amendment (#834): `hpcburst check`, the model checks as an operator command, read-only (Operator checks).
- 2026-12-26: amendment (#834): `hpcburst check` with no `ready` Instance names why: the deployment's `Degraded` reason and each of its Instances' blocking conditions (Operator checks).

## Amendments

- **2026-11-15: the durable log is HBEP-8's** (Notes, S8; Open questions 13; Design details; Graduation criteria). An amendment by the science agent's decision of open question 13, in PR #588 beside the amendments this HBEP lists for other HBEPs. The durable log for events and usage is HBEP-8's and comes with HBEP-8's beta, since HBEP-5's beta needs it for usage records. This HBEP's subscriptions over it, with cursors and gap markers, come at stable. Before, this HBEP built the durable log itself, with its subscriptions, at stable.
- **2026-11-15: no confirm at create** (Operations, Confirm). An amendment by the science agent's ruling on #593's review (#589): the CRD and the owner pin refuse `confirm` at create, the pin requires a written plan on update, and the controller refuses an Operation confirmed without a plan it wrote. Before, the set-once rule, which reads `oldSelf`, ran only on update, so an Operation could be created already confirmed with a precomputed plan ID, and a plan needing no approval would run with no one having seen it.
- **2026-11-15: agents may set `hedgeWidth`** (The capacity guard). An amendment by the science agent's ruling on #606 (#604, #589). An agent's change of `spec.hedgeWidth`, either way, is on the allowlist: lowering it cancels nothing, and raising it reserves capacity, at a grant-hour cost the owner has accepted. Before, the field didn't exist, and the fail-closed allowlist would have refused it.
- **2026-11-16: erratum** (Risks, Subscriptions nobody reads; Operational readiness 5). HBEP-8's beta design keeps the events stream for the grant, never evicting, by the owner's retention rule (owner, 14 Nov 2026; HBEP-8, Retention, In the durable log); a full stream refuses new events. A subscriber's gap marker therefore marks a reader that fell behind the stream's first sequence, which only a person's confirmed prune moves, and retention per event class (open question 8) is decided at stable within that rule. Found by the Fable review of PR #615. Before, the text said retention evicts by age or size, and a full log evicts its oldest events.
- **2026-11-16: final failures** (Operations, The report). An amendment by the science agent's ruling on #664 (#589's PR 5). A failure no retry can fix, such as a pending target whose job started after the commit, is final: it isn't retried, its Allocation follows retention, and the Operation finishes `PartlyFailed` once every target is done or finally failed. Before, every failed target was retried until it succeeded, so an Operation with such a target would stay `PartlyFailed` and unfinished forever, blocking later Operations on its deployment.
- **2026-11-16: the committed effect, checked by value** (Operations, The report). An amendment by the science agent's ruling on #664's delta review. On every pass of an `Executing` Operation, before it acts, the controller checks by value that the Operation's effect holds in the spec. If a person's edit undid it, nothing more is released, and the remaining targets fail finally with `SpecChangedSinceCommit`, so the Operation finishes. An Allocation target that a finally failed Instance target would have emptied fails finally too, and a committed Instance that has become the last ready one isn't drained (`LastReadySinceCommit`). Before, a spec write that conflicted with a person's edit was treated as written, so an `End` could release its targets while the deployment never ended, and step 7 provisioned the capacity back; and an `End` with `delete` could stay `Executing` forever.
- **2026-11-17: a `Scale` to zero, and final outcomes** (Operations, The report). An amendment by the science agent's ruling on #664's last review round. `LastReadySinceCommit` applies only to a `Scale` to a count above zero; a `Scale` to zero is the shutdown, so its drains are approved, while a pending target whose job started still follows `JobStartedSinceCommit`. A target with a recorded final outcome is never acted on again, and a final outcome is recorded only by a pass that acts. Before, a `Scale` to zero could fail its target as `LastReadySinceCommit` while the written `spec.instances` of zero drained it anyway, and a recorded final failure could be acted on by a later pass.
- **2026-11-17: untaken units and kept-warm Allocations** (Operations, The report). An amendment by the science agent's rulings on #664's Gemini Carbon review, revised by #698's Fable and Gemini Carbon reviews. A `Scale` above zero gives back its untaken units, writing `spec.instances` to the plan's count plus them, absolute, recorded and idempotent, before it finishes, and the value check accepts that count. A target whose job started since the commit is kept warm by a durable mark on its Allocation, which retention, the shutdown and the deletion rule skip, and an `End` with `delete` holds a finalizer until no Allocation carries the mark. `LastReadySinceCommit` covers `DrainInstance` too. Before, the lowered count stayed and the controller later met it with an unnamed victim, and a started-since-commit Allocation followed retention, so an `End` could release a started job it had approved only as a queued cancel.
- **2026-11-17: kept warm, protect first** (Operations, The report, Kept warm). An amendment by the owner's choice of 17 Nov 2026 and the science agent's rulings on #664's fix-round reviews (Codex Astra, Opus, Fable) and #707's two rounds (Fable, Codex Astra, Gemini Carbon), where failing rows confirmed each release case. Before acting, the controller marks every committed `CancelPending` Allocation target. Retention, the shutdown and, while the finalizer holds, the deletion rule skip a marked Allocation whose job started. The mark clears on placement, or for a pair that serves on. The finalizer is a level rule that reads no Operation that's gone. Its last review round added: no creation for the deployment between the commit and the spec write; a mark cleared by a later approved release; a committed Operation kept until it finishes; and the guards naming every committed, unfinished Operation. Before, the protection was inferred after the commit, from events or later state, with rules ending at different moments, so a failed or interrupted write, a restart, a `SpecChangedSinceCommit` finish or an early return left a window in which retention or the deletion rule released a started job no plan approved, and a transient hold could stall an approved `End`.
- **2026-12-26: operator checks** (Operator checks, new). An amendment for #834, by the science agent's rulings of 26 Dec 2026 on its six questions, revised by its Gemini Carbon review (PR #840). `hpcburst check` runs the eight model checks of the live model rows against a served deployment as a read-only agent command: the caller's kubeconfig, a front client key, no write. It needs exactly one `ready` Instance that the pinned name reaches, since no request can name one Instance (so the ruling's `--instance` is left out); it recomputes the deployment ID from the current spec, reading the checkpoint's template from the Hub when the spec has none; a check is judged only on a real reply, a failure so judged makes the run FAIL, and exit 3 is UNKNOWN, never a pass; the tool check only where auto tool choice is on; images only with `--images`; the checks are one shipped package that the live rows also call. Before, the checks ran only in the test harness, and no HBEP defined them.
- **2026-12-26: `check` names why no Instance is ready** (Operator checks). An amendment for #834, by the science agent's ruling of 26 Dec 2026 on #834's live run, where a deployment sat `Degraded=True PartitionTooShort` and later an Instance stayed `verifying` on `TunnelConnected=Unknown ProxyListUnreadable` while `check` said only that no Instance was ready. With no `ready` Instance, the UNKNOWN reason now names the deployment's `Degraded` reason and message and each of its own Instances' phase and blocking conditions, judged by each condition's polarity, from the objects it already reads; no request is sent and the exit stays 3. Before, it gave only the count of its Instances.
- **2026-12-27: `hpcburst end --now`** (The first commands). An amendment with HBEP-7's of the same day, by the science agent's ruling (#834, comment 8123522446): an approval-free spec write that moves a deployment's end only earlier and does nothing when it has ended. `hpcburst end`, the Operation, is unchanged. Before, an operator who ended a deployment by editing `spec.endTime` could move it later by mistake.
- **2026-12-29: client keys and the front's restart** (The CLI; Client keys and the front's restart). An amendment for #834, by the science agent's rulings of 29 Dec 2026 (#834, comments 8170730852 and 8170753546): `hpcburst keys issue|revoke|list|reload`, which edit the front's keys file under a lock held through the reload and reload it by SIGHUP through a checked pidfd, waiting for `/healthz`'s reload attempts (exit 0 loaded, 1 refused, 3 unknown), and `hpcburst restart front`, which runs the front's start-time checks first, kills a front that outlives its stop grace, and states that it drops every frpc tunnel.
- **2026-12-29: `inventory` shows routability; `check` across a handover** (Identities and roles; Inventory; Operator checks). An amendment for #834, by the science agent's ruling of 29 Dec 2026 (#834, comment 8171719843): `inventory` reads the front's routing record through the agents' Role `hpcburst-front-routing-read`, saying "not known" when it is absent, old, another front's run, unreadable, or its heartbeat `Lease` is stale; `check` checks every `ready` Instance of the deployment's own, spreading its attempts by fresh `x-session-id`s and judging each reply against the Instance it names, up to 6 attempts per check, an Instance never reached `unknown` for that check, the verdict the worst; another deployment on the same pinned name stays UNKNOWN.
- **2026-12-29: `hpcburst staging`** (The first commands). With HBEP-11's command (the science agent's shape ruling on #834, comment 8170941699): an agent operator takes its human's go before `prune --confirm`.
- **2026-12-29: an imported key has at least 32 characters** (Client keys and the front's restart). A rider of #834's client-keys code, by the science agent's ruling of 29 Dec 2026: `hpcburst keys issue --key-file` refuses a key shorter than 32 characters, naming why, since `/healthz`'s sha256 of the keys file is served on loopback, which every local user can reach.
- **2026-12-29: `check` hears a later Instance with one judged** (Operator checks). A rider of #834's check-across-a-handover code, by the science agent's ruling of 29 Dec 2026: with one judged Instance, a reply naming an Instance of the deployment's own that was not `ready` at the start is a later Instance's (listed in `laterInstances`, counted toward the check's 6 attempts, not judged, no attribution failure), and the attempts after it carry fresh `x-session-id`s, since failing it would make `check` cry wolf at every handover; a run that hears from no later Instance sends the requests it always did.
- **2026-12-29: a `check` attempt that the front refuses ends its check** (Operator checks). A rider of #834's check-across-a-handover code, by the science agent's ruling of 29 Dec 2026, made precise by #898's delta review the same day: a check stops after an attempt, both requests of the image pair sent, that the front refused, a request with no HTTP response or a 401 or 403 the front emitted (the client key refused), `unknown` for the run; an Instance's own 401 or 403 is `unknown` for that Instance and the attempts go on. A reply just inside the 8-minute cap still lets a check go on, so the bound with no deadline stays 30 requests at their cap, with the Hub's template files read once per run.
- **2026-12-29: `check --timeout`** (Operator checks). A rider of #834's check-across-a-handover code, by the science agent's ruling of 29 Dec 2026 ("an operator running check wants an answer in minutes, and eight models' worth of checks on a healthy front finish well inside that"): the run has a deadline, `--timeout`, 15 minutes by default, the bound an operator meets; past it the checks not yet made are `unknown` (exit 3) and the output names the deadline, in the text and in JSON, and a request in flight at it is cut. The bound with no deadline is still stated (`CheckWorstCase`).
- **2026-12-29: the front's clock ahead of the command's** (Inventory). A rider of #899's review (Gemini Carbon's major 4), by the science agent's ruling of 29 Dec 2026: a `renewTime` or a record's write time more than 30 s ahead of the command's clock reads "not known: the front's clock is ahead of this one"; within 30 s ahead, a record written after the command's clock stays current, its age not known. Before, any write time after the command's clock left the record current.
- **2026-12-29: agents read no Lease** (Identities and roles). `hpcburst-agent` granted get, list and watch on every Lease, and nothing an agent runs read one; the one Lease an agent reads, the front's, `hpcburst inventory` reads by name through `hpcburst-front-routing-read`. The rule is dropped from both forms of the role. An access change. The science agent's ruling, 29 Dec 2026 (#834).
- **2026-12-29: the audit log's prune is `hpcburst logs prune --audit`** (Audit; Open questions, 12; Test plan; Graduation criteria; Stable). A rider of HBEP-11's log retention, by the science agent's shape ruling (#834, comment 8192042368): one command for rotated process logs and, with `--audit`, rotated audit files, in beta; the person's confirmation is a typed count asked at a terminal, procedural as before; the grant-end rule is kept, the latest grant end of the stack's Providers applying, none offered while any Provider records none (open question 12). `hpcburst audit prune` leaves the stable list and its graduation line.
- **2026-12-29: `hpcburst reopen`** (The first commands). By the science agent's rulings on #834's re-serving of an ended model: a command that names a recorded end in the reopen annotation (HBEP-7, The named reopen), refusing a window's end and a past end time, for a caller who may edit the ModelDeployment, as `end --now` is. A rider of its code PR.
