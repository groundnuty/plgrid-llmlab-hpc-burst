# HBEP-259: Several Instances per Allocation

## Summary

This HBEP tells the story of several models sharing one Allocation, the Slurm job that holds GPUs. Each model declares how much of a GPU its Instance needs. The framework puts an Instance into an Allocation that has room before it submits a new job, caps each engine at its declared share, and lets another model claim the room a smaller one leaves free. The HBEP names what a deployment declares, what the framework derives, the requirements, and which HBEP will own each. The mechanism comes in amendments after it.

**Phase 1, fixed sharing, is implementable** (amended 2026-12-29): deployments that declare shares and name each other share one Allocation, each engine capped at its share. Claiming free room and repurposing (phases 2 and 3) stay design, not built until a later amendment.

## Motivation

HBEP-3 decided the cardinality long ago: "One Allocation may host several Instances at once when its resources allow. Alpha places one Instance per Allocation" (HBEP-3, open question 8). HBEP-7 still builds only the alpha case: "one Instance per Allocation" (HBEP-7, Summary). This issue, #259, opened at the owner's request on 6 Nov 2026, holds the larger "pilot job" idea, which includes repurposing across models.

Three facts make it pressing:
- **Whole GPUs are the unit.** On Sano, Slurm's GRES types are `gpu` and `scratch`, with no `shard` and no MPS, so a GPU goes to one job whole (#735, 16 Dec 2026). Without this HBEP, a 3B model takes a whole 80 GB A100.
- **The owner's case, 16 Dec 2026.** `Nanbeige/Nanbeige4.3-3B` (8.3 GB of weights) and `thinkingmachines/Inkling-2-Mini` (about 20 GB) each took their own A100 on a saturated Sano, where a new GPU job waited hours. Together they need about 28 GB, which leaves about 45 GB of one A100 for their caches.
- **A field lesson.** In www-2027 a heavy model finished well before its job's end while the queue was long, so three other models were deployed into that job by hand (L-3.9).

The owner, 16 Dec 2026: "what would be important for us maybe to have abstraction that allows for two models to share a job. To declare how much resources from the GPU that they need. And then if some is free, some other resource can claim what they failed to claim because they declared less"; and, on learning that the framework places one Instance per Allocation, "maybe we need to change the design to allow for multiple instances per allocation".

### Goals

- One story, in steps, of models sharing Allocations, for the mechanism amendments to cite.
- What a deployment declares about its share of a GPU, and what the framework derives from it.
- The requirements, each mapped to the HBEP that will own it.
- The open questions, written down before the amendments start.
- A live test on Sano that checks the result.

### Non-goals

- **Hardware isolation between models.** MIG and MPS need an administrator to configure the GPUs, and Sano has neither. The engines share a GPU by keeping to their declared caps.
- **An Instance across several nodes.** An Instance stays on one node, as today.
- **Several studies' fairness on shared jobs.** One operator's deployments share; policy between studies comes later.
- **Changing what a one-Instance Allocation does.** A deployment that declares no share runs exactly as today.

## Proposal

### User stories

These are steps S0 to S5.

- **S0, declare.** A deployment declares, per GPU of its Instance, the GPU memory it needs: its weights, plus the smallest cache it accepts. For example, Nanbeige4.3-3B declares 24 GiB per GPU and Inkling-2-Mini 48 GiB, both on one GPU. A deployment that declares nothing asks for whole GPUs, as today.
- **S1, pack** (phase 1 packs only a group's own members; packing any deployment into any running Allocation is phase 2, proposed). When such a deployment needs an Instance, the framework first looks for a running Allocation of the same Provider and accelerator class with enough free GPU memory on as many GPUs as the Instance needs, and enough lease left to serve before its drain starts (HBEP-7). The agent stages the checkpoint and image after placement; with several Instances in one job, staging is per Instance, which the agent doesn't do today (Phase 1, The agent). Only when no Allocation has room does it submit a new one, sized by the Provider's profile as today (whole GPUs), and the room left over stays claimable.
- **S2, serve.** Each Instance runs its own engine, capped at its declared share, on the GPUs it was given. Each is verified, warmed, checked for health and restarted on its own, which needs the agent to run several Instances (today it runs one; Phase 1, The agent). A restart of one doesn't stop the others.
- **S3, claim** (phase 2, proposed). A deployment that opts in may claim the free room of a running Allocation, instead of waiting in the queue for a new job. That's the owner's "some other resource can claim what they failed to claim".
- **S4, free.** When an Instance ends (its deployment's end time, a scale-down, or a failure that isn't retried), its share is freed (in phase 1, for its group's own members only; claimable by any opted-in deployment in phase 2, proposed). An Allocation with no Instance left follows the retention policy, as today (HBEP-7).
- **S5, lease end.** When a shared Allocation's lease nears its end, its Instances' replacements are planned together, packed into one replacement Allocation where they fit, so co-tenants share one replacement slot rather than one each. HBEP-7's handover rules otherwise apply per Instance.

### Notes, constraints and caveats

- **No hard walls.** Without MIG or MPS, engines on one GPU are kept apart only by their caps. A spike in one, such as a large image request, can exhaust the GPU for the other. The caps leave headroom, and a failed engine is restarted on its own.
- **Shared compute.** Engines on one GPU share its streaming multiprocessors, so each one's speed depends on its neighbours. A speed reference (`expectedPerformance`) is valid only for the sharing it was measured with.
- **Shared fate.** If the job ends or fails, every Instance in it goes down at once. One Instance's host memory can push the whole job over its limit (`OUT_OF_MEMORY`), which ends every co-tenant, so declared host memory matters as much as GPU memory.
- **The engine's memory profiling.** vLLM sizes its cache from what it sees free on the GPU. With another engine already there, the cap has to be explicit, and engines may need to start one at a time. From vLLM v0.35.0 an unset cap means the whole GPU (#735, 16 Dec 2026), so every shared engine must set one.

### Requirements

| # | Requirement | Owner |
|---|---|---|
| R1 | **A declared share:** GPU memory per GPU of the Instance, plus the host memory and CPUs it needs inside the job. No declaration means whole GPUs, as today. The job is still submitted with whole GPUs and its profile's CPUs and memory, so the shares are checked against what the job holds; nothing is resized after submission. | HBEP-3, HBEP-7 |
| R2 | **The Allocation as a pool:** its GPUs, their free memory and its free host memory and CPUs, tracked by the controller and never oversubscribed, with decisions on one Allocation serialized across every deployment that shares it. Each Instance gets named GPUs. **GPU memory must be known before placement:** the PlatformProfile records each accelerator class's GPU memory (an A100 is 40 GB on Athena and 80 GB on Sano), so an oversized share is refused before submission. | HBEP-7, HBEP-4 |
| R2a | **Ownership:** an Allocation is no longer one ModelDeployment's. Its Instances each belong to their deployment, and the Allocation is released only when it holds none, under its retention policy, so deleting one deployment never releases its co-tenants. | HBEP-3, HBEP-7, HBEP-11 |
| R3 | **Packing** (phase 1: a group's own members; any deployment, phase 2, proposed): an Instance goes into a running Allocation with room (the same Provider and accelerator class, and enough lease left before its drain) before a new one is submitted. | HBEP-7, HBEP-4 |
| R4 | **The engine's cap:** each engine is started capped at its share, explicitly, whatever its engine version's default. The cap isn't a deployment-ID input. | HBEP-7, HBEP-3 |
| R5 | **Lifecycle per Instance:** verification, warm-up, health, restart rungs and handover per Instance in a shared Allocation, and the Allocation released only when it's empty. | HBEP-7 |
| R6 | **Claiming free room** (phase 2, proposed), for deployments that opt in. A claim only adds capacity and never evicts a co-tenant, so it needs no approval (HBEP-10 approves only what lowers capacity). It amends HBEP-7's repurposing rules (open questions 7 and 14), which today allow a model change only under their cost rule and approval. | HBEP-7 |
| R7 | **Reaching each Instance:** each Instance keeps its own tunnel processes (its `frpc`, and its bulk path's), as HBEP-6 counts them (the agent today runs one tunnel and one forwarder per job: phase 1 adds one per Instance), so one model's stream never waits behind another's and adding or removing an Instance cuts no sibling's stream. In host-dialed mode they share the Allocation's one pair of relays, so a shared Allocation adds no relays. | HBEP-6 |
| R8 | **Signals and accounting:** per-Instance signals as today, and the share record (phase 1); each Allocation's free room as a signal, and GPU-hours split by share (proposed, a later amendment). | HBEP-8, HBEP-9 |

### Risks and mitigations

- **One engine starves another.** Mitigation: explicit caps with headroom (R4), restarts per Instance (R5), and a per-Provider option to leave sharing off (proposed, a later amendment; in phase 1 only deployments that name each other share).
- **Packing grows the planner.** Mitigation: phases. First a fixed set declared together, then claiming, then repurposing (Design details).
- **Speed references mislead.** Mitigation: a reference is keyed by its sharing, and a shared Instance with no matching reference only records (HBEP-7's gate, as with an unreferenced deployment).

### Open questions

Decided by the science agent's rulings on the review round (#259, comment 8182252240), unless marked open:
1. **The unit of a share:** GPU memory per GPU. **Decided.** Memory survives a change of GPU model; a fraction doesn't.
2. **Who packs:** the lifecycle controller, which already plans Allocations. **Decided.**
3. **The agent:** one allocation agent per Allocation, running several Instances' engines and tunnel processes. **Decided.** One agent per Instance is ruled out: it would break the Allocation's single relay socket and the agent's identity for requeue detection (HBEP-6, HBEP-7).
4. **Claiming:** automatic for deployments that opt in, without approval (proposed, phase 2; not built until its amendment).
5. **Engine start order:** one at a time on a shared device, each after the previous is ready. **Decided:** concurrent starts corrupt the engine's memory profiling.
6. **Contended room:** the oldest waiting request first (proposed, phase 2).
7. **Mixed accelerators:** phase 1 shares only Instances of one GPU; an Instance across GPUs of different free memory is open, for a later phase.

## Design details

### Steps and owning HBEPs

| Step | Owner | Amendment |
|---|---|---|
| S0 | HBEP-3, HBEP-7 | the share field, and its validation |
| S1 | HBEP-7, HBEP-4 | packing before submission; the submission sized as today |
| S2 | HBEP-7, HBEP-6 | engines per Instance, capped; serving paths per Instance |
| S3 | HBEP-7, HBEP-10 | claiming free room |
| S4, S5 | HBEP-7 | freeing a share; handover per Instance |

**Phases:**
1. **Fixed sharing (implementable, amended 2026-12-29):** deployments that declare shares and name each other share one Allocation. That covers the owner's Nanbeige-plus-Inkling case, and the operator's two small models on one A100 (comment 8178158373), with the smallest change. Its design is the next section.
2. **Claiming (proposed; not built until a later amendment):** any opted-in deployment may claim free room in a running Allocation.
3. **Repurposing (proposed; not built until a later amendment):** HBEP-7's repurposing, already decided, generalised to shares.

Only phase 1 is implementable. Phases 2 and 3, S3 and R6 stay design: no code may be built from them until an amendment makes them implementable.

### Phase 1: fixed sharing (implementable)

Amended 2026-12-29, by the science agent's rulings on the review round (#259, comment 8182252240). Each rule below reduces to today's behaviour for a deployment that declares no share.

**The declaration** (HBEP-3, HBEP-11; proposed names):
- **The GPU share,** `spec.share` on a ModelDeployment (proposed name): `gpuMemory`, a quantity per GPU of its Instance, and `with`, the names of the ModelDeployments in its namespace it shares with. With no `spec.share`, a deployment runs exactly as today.
- **The host share,** `spec.resources` (proposed name): `cpusPerGpu` and `memPerGpu`, named as the profile's partition fields, and **never above the profile's** (checked by the controller against the profile). It is the one field family for a deployment's host needs. In phase 1 a deployment with a share sets it, and it is what that Instance needs inside the job. Without a share it lowers what the deployment's jobs ask for (#834's per-deployment host share, lower only; HBEP-4, open question 11; amended 2026-12-29).
- **Validation at admission** (CEL, each rule with its `hack/mutate-cel.sh` row). A deployment with a share sets `spec.resources` with both `cpusPerGpu` and `memPerGpu`; sets neither `gpu-memory-utilization` nor `kv-cache-memory-bytes` in its flags (the framework sets the cap); has one GPU per Instance (`tensor-parallel-size` and `pipeline-parallel-size` absent or 1); has `workersPerInstance` 1 and `instances` at most 1; and writes `overAllocation: 0` and `hedgeWidth: 1` explicitly (their schema defaults, 1 and the hedge width's, are applied before CEL, so a spec that omits them is refused, never silently hedged); sets no `servingWindow` and no `releaseWhenUnusable`. A share is for a served source only: a managed catalog entry runs no engine of ours to cap. A share's presence is fixed at creation: an update that adds a share to a deployment without one, or removes it from one that has it, is refused ("create a new ModelDeployment"), as `servingWindow`'s presence is, since an edit must not be able to cause an outage at the next drain; changing a share's values (`gpuMemory`, `with`) is allowed, under the other rules (amended 2026-12-29, a rider of PR A). A deployment without a share may set `spec.resources` too, lower only (HBEP-4, open question 11; amended 2026-12-29).
- **Validation by the controller, against the profile** (CEL can't see it; a refusal is `SpecUnsupported`): sharing needs the partition's `gpuMemory` (HBEP-4), and a share on a partition without it is refused; the shares placed on one device sum to at most that `gpuMemory` minus a headroom of 5% of it; each deployment's `spec.resources` is never above the profile's `cpusPerGpu` and `memPerGpu` (refused, not clamped, so an Instance is never given less than it declared; HBEP-4, open question 11, as amended); and the members' `spec.resources` sum to at most what the job requests, the profile's values capped by the QOS as today (HBEP-4, Submission). The job is still submitted with whole GPUs and that request; nothing is resized after submission.

**Placement** (HBEP-7):
- **The group.** Deployments that name each other in `share.with` form a group, within one namespace. A name not returned (a deployment that doesn't name this one back), or one in another namespace, forms no group: the deployment runs alone, capped at its share.
- **Joining only before a job starts.** In phase 1 a member joins a group's Allocation only while that Allocation's job hasn't started (it is submitting, held or pending). Each placement of a member (its first, a replacement, a move after a failure) first claims room on such an Allocation of its group: on a Provider it allows, of its class, marked shareable (below), with room for its share. Only when none has room does it create one, which later members may join until its job starts. So the order members are applied in doesn't matter, every image build happens before any engine of the job loads, and no lease test is needed (the job's lease hasn't begun). A member that finds its group's job already running runs alone, capped, and joins its group again at its next placement.
- **The share record.** An Allocation's claimed room is the annotation `hpcburst.groundnuty.github.io/shares`, a JSON list of {deployment, Instance name, GPU index, `gpuMemory`, `cpusPerGpu`, `memPerGpu`}, the lifecycle controller's own mark, as its idle-since anchor is: no new permission, and no second writer of the Allocation's status. It is written only by compare-and-swap on the Allocation (an update that fails when the object changed, retried after a read), so decisions on one Allocation are serialised across every deployment that shares it, whatever the lifecycle controller's work queue runs at once.
  - **A claim** names the Instance it is for, by the name the claimant chooses, and is written before that Instance is created. A pass that finds its deployment's own entry with no Instance of that name creates the Instance under it, so a retry after a failed create, or a controller restart between the two, reuses the claim and never places twice.
  - **An entry goes** when its Instance ends, and any pass removes an entry whose deployment is gone or being deleted, or no longer wants that Instance. But while a failed Instance exists, its entry is removed only by its own deployment's pass, once that pass has decided the release the failure owes (Failures and release: Ending alone; amended 2026-12-30).
  - **The release gate** is today's release-cause annotation (HBEP-7, Release): a claim is refused on an Allocation that carries one, and the release writes it, by compare-and-swap, only when no Instance on the Allocation lives, of any of its deployments, other than the one whose end asks for the release (Failures and release: what lives). A release that lands first refuses the claim; a claim that lands first fails the release's compare-and-swap, and the release is decided again on a fresh read. A claim whose Instance isn't created yet is no live Instance and holds no release, so that fresh read releases the Allocation unless an Instance on it lives by then, and a claim that is never used can't pin an Allocation. Creating an Instance under a claim doesn't change the Allocation, so the release's compare-and-swap can't see it: a release decided before the claim's Instance existed can land before or after that Instance is created. What placement does about such a release, for the claim and its Instance, is its own rule, stated with the code that writes claims, before sharing is enabled (amended 2026-12-30).
- **Who sees whom.** An Allocation's deployments are the deployments with an Instance on it (live, or an ended Instance it still keeps; HBEP-7, Release: the tombstone), or an entry in its share record. Every decision about the Allocation (release, warm placement, keeping, the idle anchor) counts the live Instances of all of them, and its events map to all of them. `modelDeploymentRef` and the model-deployment label keep naming the deployment that created it, and decide nothing alone.
- **Retention** (R2a): each of its deployments that still exists gives a release time by its own policy (`Keep`: its date, or the job's hard end when it has none; `ReleaseWhenIdle`: the idle anchor plus its `idleLimit`; no mode set: as `Keep`, as HBEP-7 reads, amended 2026-12-30), and the Allocation is released at the latest of them (keeping is the cautious direction). A deployment being deleted releases the Allocation (HBEP-7, Release) only when every one of its deployments is being deleted or gone. A deployment that can never place on the Allocation again (its Instance ended alone there; Failures and release) still counts: its ended Instance stays on the Allocation, so it is still one of the Allocation's deployments (Who sees whom), and its release time counts toward the latest, as this rule reads (amended 2026-12-30).

**The cap** (HBEP-7, The allocation agent):
- The Instance's `launch` carries the share in bytes; the agent computes `gpu-memory-utilization` = share ÷ the device's total memory, as the agent registered it (`agentapi.GPU.MemoryMiB`), rounded down to four decimals. The flag isn't a deployment-ID input (HBEP-3), so a share never changes an ID.
- vLLM documents `gpu-memory-utilization` as a per-process budget of the device's total memory, covering the weights, activations and the cache. It is a budget the engine keeps to, not a wall: the test plan checks that it holds.
- **Verification** compares the engine's reported `gpu_memory_utilization` with the injected cap, as numbers. A mismatch fails that Instance's verification and restarts it on its own ladder; it is never the class-wide settings-contradiction stop (HBEP-7, Instance start), since the cap is no deployment-ID input and a stop keyed on the ID would hold every Instance of the class.

**Start order and builds:** in a shared job the agent stages and builds every Instance's image first, one build at a time, then starts the engines one at a time on each device, each only after the previous one's engine answers its own health check (the agent's start of the worker, not the Instance's phase). Concurrent starts corrupt vLLM's memory profiling, which reads the device's free memory, and a build's peak in the RAM-disk `TMPDIR` (HBEP-7, The allocation agent: staging) never meets a loaded engine, since joining happens only before the job starts.

**The agent** (HBEP-7, HBEP-6):
- **Several Instances.** The desired state lists the Instances an Allocation hosts, each with its `launch`, its share and its device index, and the agent's report lists each one's state. The warm-up budget of a report is divided among its Instances, so a report stays within its 4 MiB bound.
- **Its own namespace.** Each Instance's run directory, sockets, chat template, router and home are under `<runDir>/<instance UID>/`, and its engine logs under `<logDir>/<instance UID>/` (the Allocation directory, which outlives the run directory and is removed whole with the Allocation; amended 2026-12-30), so two Instances' `worker-0` never meet.
- **Devices.** An Instance's device is named in its desired state; two Instances of a shared Allocation may name the same one.
- **Tunnels.** Each Instance gets its own frpc (and its bulk path's) and forwarder, as HBEP-6 counts them; the Allocation's relays in host-dialed mode stay shared.
- **Shareable, and mixed versions.** Only an Allocation created for a deployment with a share is marked `hpcburst.groundnuty.github.io/shareable`, at creation; an unshared deployment's Allocations are unchanged, metadata and wire format alike. An agent says when it registers whether it runs several Instances (a capability, proposed name `instances`), and its desired state lists several only then; otherwise it keeps today's single Instance.
- **When the job doesn't fit what was claimed.** When the agent registers, the controller checks the claims against what it reports: each device's memory, and the capability. If the shares on a device exceed its registered memory, or the agent lacks the capability, every claim but the first ends its Instance (reason `ShareDoesNotFit`, proposed), the deployment places again on another Allocation, and further sharing on that partition (memory) or Provider (agent build) is refused with `SpecUnsupported`, naming what was found, until the profile or the agent builds change. So a wrong profile figure costs one placement, never a loop.

**Failures and release** (HBEP-7, Health and restarts; Keep on failure):
- **One rule for every release, for a shared Allocation only.** An Allocation is shared, for this rule, while it carries a share record and more than one Instance on it lives, of any of its deployments; an Allocation with no share record, or with one live Instance on it, is released, kept and cancelled exactly as today, byte for byte. Every rule of HBEP-7 that releases, keeps or cancels an Allocation because one of its Instances failed (a failed check, verification or qualification, the throughput gate, rung 3, keep on failure) or ended, or because its ModelDeployment is being deleted, applies to a shared Allocation only when no other Instance on it lives (starting, verifying and ready all count). Otherwise it ends that Instance alone (Ending alone, below), and the Instance's next placement goes to another Allocation: a deployment never places on an Allocation where its ended Instance failed (the tombstone's `ended-alone` mark says so).
- **What lives** (amended 2026-12-30). For this rule and the release gate, an Instance lives when it exists on the Allocation and hasn't ended, whichever deployment it belongs to, whether or not the share record lists it. A claim in the record whose Instance isn't created yet doesn't live, and holds no release.
- **Ending alone** (amended 2026-12-30). When a live co-tenant holds back the release a failed Instance would make, and the failed Instance has a claim in the share record, the controller writes two things, in this order: the annotation `hpcburst.groundnuty.github.io/ended-alone` on the failed Instance, naming the Allocation; then the record without that Instance's claim, by compare-and-swap. The mark goes first so that a pass cut short between the two resumes: a marked Instance whose claim is still in the record still owes its release, and the next pass's tombstone removes the claim while a co-tenant lives, or makes the release once none does. A failure owes no release only when both writes have landed. So when two co-tenants fail at once, in passes that each see the other live, the second removal fails its compare-and-swap, and that Instance's next pass, reading again, finds nothing live and releases the Allocation. A failed Instance with no claim in the record is never marked: it owes its release, made once nothing on the Allocation lives. An Instance that ends cleanly loses its claim with no mark (An entry goes, above). The mark is written once, never removed, and only on an Instance of an Allocation with a share record; it is what keeps the deployment off that Allocation (never back).
- **The held finalizer** (amended 2026-12-30). On an Allocation with a share record, a failed Instance keeps its drain finalizer (HBEP-11, Draining before deletion) while it still owes a release that a co-tenant holds back. The hold ends when the release is made, or when the Instance has ended alone (both writes landed). Once its finalizer goes the Instance may be deleted, and with it the only record that the release is owed, so the failure can't vanish while it still owes the release.
- **A failure of the Allocation itself** (its job failed, was lost or ended) ends every Instance on it at once (shared fate), and each deployment provisions again by its own rules.
- **The top rung's move** needs a slot like any new primary and waits for one as today (`SubmitLimitReached`, or no-overlap mode's own rule); its next placement joins a group Allocation whose job hasn't started, such as the joint replacement, when there is one.
- **A shared Allocation is never kept after a failure;** once only one Instance on it lives, it is kept or released as today.
- **Crashes are correlated across the Instances of one device:** an unrequested exit within `crashWindow` (HBEP-7, Crash correlation) of a co-tenant's on the same device still restarts its Instance by its own ladder, but doesn't count toward the crash-loop hold.

**Handover** (HBEP-7, Handover; Per-user limits):
- **One slot.** A shared Allocation reserves one replacement slot while at least one of its members would reserve one by HBEP-7's rule for a serving primary (with every exception that rule has), never more.
- **One time, every member at once.** The joint replacement is due at the earliest of the members' planned times (each member's own drain start, start-to-ready and margin). The first member to reach that time creates it, taking the slot, and in the same compare-and-swap claims room on it for every member that will need a replacement (a deployment with a live Instance on the shared Allocation, not held, not ended, whose replacement HBEP-7 would plan). Each of them then creates its replacement Instance under its claim, before the job starts, as any claim is used. Each Instance otherwise hands over by HBEP-7's rules.

**The throughput gate** (HBEP-4, HBEP-7): a shared Instance records only, until an expected-performance entry keyed by its share and its device's co-tenancy exists. `ReferenceKey` and `stallMeasuredWith` gain both; the co-tenancy is the number of entries on the Instance's device in the share record when its warm-up ran, itself included.

**Signals and accounting** (HBEP-8, HBEP-9): verification records carry the share and the injected cap. The Allocation's accounting record is as today, under the deployment that created it. Splitting its GPU-hours among its Instances by share is proposed, for a later amendment, since nothing records each share's time today.

**Phase 1 excludes,** each refused at admission (above): hedging, over-allocation extras, the one-off serving window, `releaseWhenUnusable`, more than one Instance, and multi-GPU or multi-worker Instances, for a deployment with a share. A shared Allocation is never a fair-share step's target (HBEP-7, Fair yielding), though its GPUs count toward the Provider's total once.

**Cases:**
- **A member never appears:** the others run in the group's Allocation; its room stays free.
- **A member is applied after the group's job started:** it runs alone, capped, and joins its group at its next placement (its handover into the joint replacement, if the times meet).
- **A member ends** (its end time, a scale-down, or a failure that isn't retried): its entry goes and its room is free; in phase 1 nobody joins a running job, so the room stays unused until the job ends.
- **A member's Instance fails its top rung:** it ends alone and places again elsewhere, never back; the others serve on.
- **A member is held** (the crash-loop hold): it places nothing; the others serve on, and the joint replacement claims no room for it.
- **The job ends or fails:** every Instance in it goes down at once (shared fate), and each deployment provisions again by its own rules.

**A stated limit, the front's cap:** a shared Instance's front cap is unchanged (`routing.instanceCap`, else `maxNumSeqs` × workers; HBEP-5). Each engine's own KV report already bounds its token budget, and qualification refuses an Instance whose cache can't hold `targetSessions` × `contextTokens.typical` (HBEP-7). So a share too small for its declared shape fails at start, and an operator who wants a tighter count sets `routing.instanceCap`.

### Test plan

- **CI:** with the engine double, two Instances in one Allocation, each verified and serving; one killed and restarted while the other serves on. A third deployment claiming the room the first leaves is phase 2's (proposed).
- **Live, Sano:** Nanbeige4.3-3B and Inkling-2-Mini in one 1-GPU Allocation. Each passes its modelserve checks (#822) through the front, and killing one engine leaves the other serving.
- **Phase 1, CI** (the engine double, amended 2026-12-29):
  - a group of two placed on one Allocation before its job starts, in either order of application, the second by a claim; a concurrent claim by another pass losing its compare-and-swap and retrying on a fresh read;
  - a failed Instance create retried under its own claim, and a controller restart between a claim and its Instance, each placing once;
  - a member applied after the job started running alone, and joining the joint replacement;
  - a claim refused once the release-cause annotation is written, and a release refused while another Instance of any deployment lives on the Allocation, listed in the share record or not;
  - each Instance's engine started with its cap, after every build, the second engine only after the first answers its health check; verification failing an engine that reports another cap, at that Instance's ladder only;
  - two Instances' sockets, logs and templates apart under their UIDs, on one device;
  - one Instance's top rung ending it alone, its next placement elsewhere and never back; the shared Allocation released only when no Instance on it lives;
  - a drain or deletion of one member leaving the Allocation in place for the other;
  - a failure ending alone: its `ended-alone` mark written before its claim's removal, an end cut short between the two resumed by the next pass, two co-tenants failing at once releasing the Allocation on the second's next pass, and a failed Instance with no claim owing its release until nothing on the Allocation lives;
  - a failed Instance whose release a co-tenant holds back keeping its drain finalizer while it owes the release, and losing it once the release is made or it has ended alone;
  - a claim whose Instance isn't created yet holding no release, and a claim and its Instance written after the release read the Allocation failing the release's compare-and-swap, the fresh read keeping the Allocation for the new Instance;
  - an empty shared Allocation released at the latest of its deployments' release times, a never-back deployment's included;
  - one replacement slot; the joint replacement created at the earliest member's time with room claimed for every member at once;
  - a shared Instance's gate recording only, and an unshared Instance never matching an entry with a share;
  - an agent without the capability, or a device with less memory than the shares, ending every claim but the first (`ShareDoesNotFit`) and refusing further sharing there;
  - an unshared deployment's Allocation unmarked, its desired state single, and its release, keep and cancel exactly as today (a failed check releasing it at once; keep on failure keeping it);
  - each admission refusal (a cap in the flags, more than one GPU, workers above 1, `instances` above 1, `overAllocation` or `hedgeWidth` not written as 0 and 1, a serving window, `releaseWhenUnusable`) and the controller's refusal of an oversized share, of `spec.resources` above the profile, and of sharing on a partition without `gpuMemory`.
- **Phase 1, the engine's own checks** (a test item, not an assumption): vLLM v0.35.0's behaviour when a second engine starts beside a running one: its start-time check of free memory against its budget, if it has one, and that each engine stays within its `gpu-memory-utilization` under load.

### Graduation criteria

- **Phase 1, beta:** the live Sano row above passes, with the two engines on one A100, each verified, serving its modelserve checks through the front, and one engine killed while the other serves on.
- **Phase 1, stable:** a week of an operator's study with a group sharing, with no developer action (#834's criterion), and no co-tenant ended by another's failure except a job's own end.
- Phases 2 and 3 carry their own criteria in their amendments.

### Compatibility and upgrades

- **API:** `spec.share` and `spec.resources` are new optional fields; a deployment without them is unchanged. The share record is a new annotation on an Allocation, absent on every Allocation from before, and the `ended-alone` mark a new annotation on an Instance, written only on an Instance of an Allocation with a share record; no RBAC changes.
- **Mixed versions:** a running Allocation keeps its own agent build across an upgrade (HBEP-6). Only an Allocation created for a deployment with a share is marked shareable, and an agent that doesn't declare at registration that it runs several Instances keeps the single Instance: its extra claims end (`ShareDoesNotFit`) and sharing on that Provider is refused until its agent builds change. An unshared deployment's Allocations, and their wire format, are unchanged.
- **Downgrade:** a controller without phase 1 ignores the share record, reads a shared Allocation's first Instance only, and would release it under the others. So a downgrade first ends the deployments that share (or scales them to 0), and only then rolls back.

### Security

- **No new credential.** Each Instance keeps its own key and its own tunnel; an Instance's key and Hub token reach only its own engine's environment, never a co-tenant's.
- **No isolation between co-tenants beyond their caps:** they run as one user in one job, so they can read each other's files in the job's directories. Only deployments of one namespace, which name each other, share.

## Operational readiness

1. **Working:** each shared Instance reports ready and serves its modelserve checks through the front; `hpcburst inventory` shows both on one Allocation. Not working: an Instance not ready, or a verification failed on its cap.
2. **A restart mid-operation:** the share record is level state on the Allocation; a claim whose Instance was never created is used by the next pass, which creates the Instance under it. An Instance marked `ended-alone` whose claim is still in the record has the claim removed, or its release made, by the next pass. An agent's restart re-registers as today, and its desired state lists every Instance again.
3. **Success while failing:** an engine that ignores its cap still serves until its co-tenant is starved; verification compares the reported cap with the injected one, and the test plan checks the cap holds under load.
4. **Provider limits:** whole GPUs per job (no GRES sharding or MPS), and the per-user GPU and job limits, which a shared Allocation counts once.
5. **At capacity:** a share that doesn't fit is refused before placement; an engine's cache fills as today, within its own cap. A spike past one engine's cap can still exhaust the device for its co-tenant (no hard walls), and a host-memory spike can end the whole job (`OUT_OF_MEMORY`); each Instance then restarts or is placed again by its own rules. With no slot free, a top-rung move waits (`SubmitLimitReached`).
6. **Idle cost:** none beyond today's; a group's Allocation holds one GPU for all its members.
7. **Switching it off:** an operator (with an operator identity; HBEP-10's capacity guard limits what an agent identity may change) removes `spec.share` and `spec.resources`, and each deployment runs alone from its next placement. Instances already in a shared job keep serving, their requests uncut, until they hand over or end; the share record goes with the Allocation.

## Drawbacks

- The planner and the agent grow, and a failure in a shared job costs more Instances at once.
- Speed per Instance becomes harder to promise.

## Alternatives

- **GPU sharing in Slurm** (GRES `shard` or MPS): no framework change, but it needs the site's administrators, and Sano has neither.
- **MIG partitions** on A100s: hardware isolation, but administrators set them, and their sizes are fixed.
- **One engine serving several models:** vLLM serves one model per process.
- **Keep one Instance per Allocation:** simplest, but it spends a whole GPU on a small model while the queue is long.

## Prior art and reuse

### Community software reused

None new. The engine's own memory cap (vLLM's `--gpu-memory-utilization`, or an explicit cache size) does the capping.

### Designs and published work borrowed

- **Kubernetes:** requests and limits, and bin-packing scheduling, which HBEP-3 already follows by treating an Allocation like a node.
- **Pilot-job systems** in grid computing (HTCondor's glide-ins, PanDA's and DIRAC's pilots): a held job that runs work as it arrives.
- **Slurm's GRES sharding and NVIDIA's MIG and MPS**, as the alternatives the design doesn't depend on.

### Field lessons answered

- **L-3.9:** "Converting idle capacity between models was done by hand" (www-2027; HBEP-2, HBEP-3).

## Implementation history

- 2026-12-29: phase 1 implementable, by the science agent's rulings on the review round (comment 8182252240); the amendment below.
- 2026-12-16: provisional, from the owner's direction of the same day. Revised by its Gemini Carbon round (PR #825): staging after placement; GPU memory in the profile; whole-GPU submission with checked host shares; per-Instance tunnels; Allocation ownership by its Instances; claiming without approval as an amendment of repurposing; the remaining-lease gate; and shared replacement Allocations.

## Amendments

- **2026-12-29: phase 1, fixed sharing, implementable** (Summary; Open questions; Design details, Phases, Phase 1, Test plan, Graduation criteria; Compatibility and upgrades; Security; Operational readiness). By the science agent's rulings on the review round of 29 Dec 2026 (comment 8182252240), which found the one-Instance-per-Allocation invariant in the agent's protocol and supervision, the controller's ownership, release and failure paths, slot accounting and the throughput gate. The declaration (`spec.share`, and `spec.resources`, the host share designed once for #834's lower-only item to reuse, with their admission rules); placement as a group in any order, joining only before a job starts, by compare-and-swap on the Allocation's share record (an annotation; a claim reused by its retry; the release-cause annotation as the release gate), with every decision counting every deployment on it and every event mapped to them; ownership and retention at the latest of its deployments' release times; one rule for every release, for a shared Allocation only (an unshared one exactly as today), with the failed Instance placed elsewhere; the cap computed by the agent from the registered device memory, verified as a number; one engine at a time on a device and serialised builds; several Instances per agent, each in its own namespace, device and tunnel, on an Allocation marked shareable only for a deployment with a share and an agent that declares it at registration; a registered device or agent that doesn't fit what was claimed ending the extra claims once and refusing further sharing there; every build before any engine loads; the top rung moving an Instance away and the release gate; one replacement slot and one joint replacement time; a shared Instance's gate recording only, with the co-tenancy defined; GPU-hours by share left proposed; phase 1's exclusions refused at admission (an explicit `overAllocation: 0` and `hedgeWidth: 1`); a stable criterion; the front's cap as a stated limit; vLLM's own start-time memory check as a test item. Phases 2 and 3 stay design. Its riders: HBEP-3, HBEP-4, HBEP-6, HBEP-7, HBEP-8, HBEP-9 and HBEP-11, each dated the same day.
- **2026-12-29: the host share without a share** (Phase 1, the declaration; Test plan). By the science agent's shape ruling on #834's per-deployment host share (#834, comment 8183953478): `spec.resources` is no longer refused without a GPU share; it lowers an unshared deployment's job request, lower only (HBEP-4, open question 11; HBEP-7, Provisioning).
- **2026-12-29: a share's presence fixed at creation; a share for a served source only** (Phase 1, The declaration, Validation at admission). By the science agent's ruling of 29 Dec 2026, a rider of PR A. An update that adds a share to a deployment without one, or removes the share from one that has it, is refused at admission ("create a new ModelDeployment"), as `servingWindow`'s presence is: an edit must not be able to cause an outage at the next drain. Changing a share's values (`gpuMemory`, `with`) stays allowed, under the other rules. A share is for a served source only: a managed catalog entry runs no engine of ours to cap, so without the rule its declared share would be served unshared.
- **2026-12-30: an Instance's logs under the log directory** (Phase 1, The agent, Its own namespace). By the science agent's ruling on B1 (#927, comment 8215667768): each Instance's engine logs go under `<logDir>/<instance UID>/`, not `<runDir>/<instance UID>/`, because in production the log directory is the Allocation directory, which outlives the run directory, and `RemoveAllocationFiles` removes `alloc/<tag>/` whole; nothing outside the agent reads them.
- **2026-12-30: phase 1's release mechanisms, a rider of PR C** (Phase 1, Placement, The share record: An entry goes and the release gate, and Retention; Failures and release; Test plan; Compatibility and upgrades; Operational readiness). By the science agent's rulings on PR C (#929; #259, comment 8219585947), each adding a mechanism or settling a reading of the merged text. A failed Instance ends alone in two writes: the `hpcburst.groundnuty.github.io/ended-alone` mark on the Instance first, then its claim's removal from the share record by compare-and-swap, so a pass cut short between them resumes; a failure owes no release only when both have landed, never back reads the mark, and while a failed Instance exists only its own deployment's pass removes its entry. A failed Instance whose release a co-tenant holds back keeps its drain finalizer while it owes that release, so it can't vanish before the release is made. "Lives", in the release rules and the gate, means an Instance on the Allocation that hasn't ended, of any deployment: a claim whose Instance isn't created yet holds no release, a racing claim still fails the release's compare-and-swap; and since creating an Instance doesn't change the Allocation, a release decided before a claim's Instance existed can land after it, which placement's own rule handles, stated with claims. A deployment that can never place on the Allocation again still counts toward the latest release time, as the retention rule reads. Revised by its Gemini Carbon round. Its rider: HBEP-7 (Keep on failure; Retention), dated the same day.
- **2026-12-30: a deployment with no retention mode, under Retention** (Phase 1, Placement, Retention). A rider of PR C (#929), by the science agent's ruling on it: a deployment that sets no retention mode gives its release time as `Keep` does, as HBEP-7 reads (an unset mode means `Keep`), not "at once" as this rule said; the two texts disagreed, and the controller follows HBEP-7.
