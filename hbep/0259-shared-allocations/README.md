# HBEP-259: Several Instances per Allocation

## Summary

This HBEP tells the story of several models sharing one Allocation, the Slurm job that holds GPUs. Each model declares how much of a GPU its Instance needs. The framework puts an Instance into an Allocation that has room before it submits a new job, caps each engine at its declared share, and lets another model claim the room a smaller one leaves free. The HBEP names what a deployment declares, what the framework derives, the requirements, and which HBEP will own each. The mechanism comes in amendments after it.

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
- **S1, pack.** When such a deployment needs an Instance, the framework first looks for a running Allocation of the same Provider and accelerator class with enough free GPU memory on as many GPUs as the Instance needs, and enough lease left to serve before its drain starts (HBEP-7). The agent stages the checkpoint and image after placement, as today. Only when no Allocation has room does it submit a new one, sized by the Provider's profile as today (whole GPUs), and the room left over stays claimable.
- **S2, serve.** Each Instance runs its own engine, capped at its declared share, on the GPUs it was given. Each is verified, warmed, checked for health and restarted on its own, as today. A restart of one doesn't stop the others.
- **S3, claim.** A deployment that opts in may claim the free room of a running Allocation, instead of waiting in the queue for a new job. That's the owner's "some other resource can claim what they failed to claim".
- **S4, free.** When an Instance ends (its deployment's end time, a scale-down, or a failure that isn't retried), its share is freed and is claimable at once. An Allocation with no Instance left follows the retention policy, as today (HBEP-7).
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
| R3 | **Packing:** an Instance goes into a running Allocation with room (the same Provider and accelerator class, and enough lease left before its drain) before a new one is submitted. | HBEP-7, HBEP-4 |
| R4 | **The engine's cap:** each engine is started capped at its share, explicitly, whatever its engine version's default. The cap isn't a deployment-ID input. | HBEP-7, HBEP-3 |
| R5 | **Lifecycle per Instance:** verification, warm-up, health, restart rungs and handover per Instance in a shared Allocation, and the Allocation released only when it's empty. | HBEP-7 |
| R6 | **Claiming free room,** for deployments that opt in. A claim only adds capacity and never evicts a co-tenant, so it needs no approval (HBEP-10 approves only what lowers capacity). It amends HBEP-7's repurposing rules (open questions 7 and 14), which today allow a model change only under their cost rule and approval. | HBEP-7 |
| R7 | **Reaching each Instance:** each Instance keeps its own tunnel processes (its `frpc`, and its bulk path's), as today, so one model's stream never waits behind another's and adding or removing an Instance cuts no sibling's stream. In host-dialed mode they share the Allocation's one pair of relays, so a shared Allocation adds no relays. | HBEP-6 |
| R8 | **Signals and accounting:** each Allocation's free room, per-Instance signals as today, and GPU-hours split by share. | HBEP-8, HBEP-9 |

### Risks and mitigations

- **One engine starves another.** Mitigation: explicit caps with headroom (R4), restarts per Instance (R5), and a per-Provider option to leave sharing off.
- **Packing grows the planner.** Mitigation: phases. First a fixed set declared together, then claiming, then repurposing (Design details).
- **Speed references mislead.** Mitigation: a reference is keyed by its sharing, and a shared Instance with no matching reference only records (HBEP-7's gate, as with an unreferenced deployment).

### Open questions

1. **The unit of a share:** GPU memory per GPU (proposed), or a fraction of a GPU. Memory survives a change of GPU model; a fraction doesn't.
2. **Who packs:** the lifecycle controller (proposed), which already plans Allocations, or the Provider's controller.
3. **The agent:** one allocation agent per Allocation, running several engines and their tunnel processes. One agent per Instance is ruled out: it would break the Allocation's single relay socket and the agent's identity for requeue detection (HBEP-6, HBEP-7).
4. **Claiming:** automatic for deployments that opt in (proposed), or each claim approved (HBEP-10).
5. **Engine start order:** one at a time, each with an explicit cache size, or in parallel with explicit caps.
6. **Contended room:** who gets free room when several deployments want it. The oldest waiting request first (proposed).
7. **Mixed accelerators:** whether an Instance may span GPUs of one Allocation with different free memory.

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
1. **Fixed sharing:** deployments that declare shares and name each other share one Allocation. That covers the owner's Nanbeige-plus-Inkling case with the smallest change.
2. **Claiming:** any opted-in deployment may claim free room in a running Allocation.
3. **Repurposing:** HBEP-7's repurposing, already decided, generalised to shares.

### Test plan

- **CI:** with the engine double, two Instances in one Allocation, each verified and serving; one killed and restarted while the other serves on; a third deployment claiming the room the first leaves.
- **Live, Sano:** Nanbeige4.3-3B and Inkling-2-Mini in one 1-GPU Allocation. Each passes its modelserve checks (#822) through the front, and killing one engine leaves the other serving.

### Graduation criteria

None while provisional. The amendments carry their own criteria.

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

- 2026-12-16: provisional, from the owner's direction of the same day. Revised by its Gemini Carbon round (PR #825): staging after placement; GPU memory in the profile; whole-GPU submission with checked host shares; per-Instance tunnels; Allocation ownership by its Instances; claiming without approval as an amendment of repurposing; the remaining-lease gate; and shared replacement Allocations.

## Amendments

None.
