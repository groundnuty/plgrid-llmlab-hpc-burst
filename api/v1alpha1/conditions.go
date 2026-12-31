package v1alpha1

import (
	xpv2 "github.com/crossplane/crossplane/apis/v2/core/v2"
)

// The condition vocabulary of every kind, in one place. Conditions are the
// level truth; Events are a best-effort mirror (HBEP-7, Events and conditions;
// HBEP-11). Types and reasons are CamelCase. A builder who needs a type or a
// reason that is not here asks the contracts owner to add it
// (docs/development.md, Writers); the reason strings below are the ones the
// HBEPs name, plus the few marked as a contracts decision.

// ModelDeployment condition types (metav1.Condition), written by the
// lifecycle controller (HBEP-7, Events and conditions).
const (
	// ConditionReady: at least as many ready Instances as desired. For a
	// managed source: the catalog entry is listed and its Provider's key is
	// not rejected; false with ReasonCatalogEntryUnlisted,
	// ReasonCredentialsRejected or ReasonProviderNotOnPlatform (HBEP-7,
	// Reconcile loop, step 1).
	ConditionReady = "Ready"
	// ConditionDegraded, with one of the Reason* values below.
	ConditionDegraded = "Degraded"
	// ConditionProgressing: the controller is acting towards the spec. False
	// with ReasonManagedSource for a managed source, which has no Instances
	// by design.
	ConditionProgressing = "Progressing"
)

// Reasons of a managed-source ModelDeployment's conditions (HBEP-7, Reconcile
// loop, step 1). The lifecycle controller provisions nothing for one: no
// Allocation and no Instance, whatever spec.instances says; desiredInstances
// and readyInstances are 0. The front routes to the catalog entry (HBEP-5).
const (
	// ReasonManagedSource: Progressing is false, because a managed source has
	// no Instances by design.
	ReasonManagedSource = "ManagedSource"
	// ReasonCatalogEntryUnlisted: Ready is false, because no allowed managed
	// Provider's status lists the entry's catalog name now.
	ReasonCatalogEntryUnlisted = "CatalogEntryUnlisted"
	// ReasonCatalogEntryListed: Ready is true for a managed source, because
	// an allowed managed Provider on the entry's platform lists it now
	// (HBEP-7, Reconcile loop, step 1).
	ReasonCatalogEntryListed = "CatalogEntryListed"
	// ReasonCredentialsRejected: Ready is false, because the Provider that
	// lists the entry has CredentialsRejected true.
	ReasonCredentialsRejected = "CredentialsRejected"
	// ReasonProviderNotOnPlatform: Ready is false, because no allowed managed
	// Provider carries spec.source.managed.platform as its platform label
	// (LabelPlatform), and the front routes the entry to no Provider off that
	// platform (issue #64, left over from the review of PR #63). HBEP-5 names
	// no reason; this name is a contracts decision.
	ReasonProviderNotOnPlatform = "ProviderNotOnPlatform"
)

// Reasons of a ModelDeployment's Degraded condition (HBEP-7, Events and
// conditions).
const (
	// ReasonReplacementLate: a replacement's Allocation has not started by its
	// predecessor's drain start minus the class's start-to-ready time.
	ReasonReplacementLate = "ReplacementLate"
	// ReasonCapacityDropped: fewer ready Instances than desired.
	ReasonCapacityDropped = "CapacityDropped"
	// ReasonRestartLoop: three Allocations in a row in one class failed
	// within restart.window; provisioning in that class pauses.
	ReasonRestartLoop = "RestartLoop"
	// ReasonCrashCorrelated: a serving worker (its Instance ready or draining, the
	// worker verified and warmed up since its last start) exited without being told to
	// within 30 s after a serving worker of another Instance of the same
	// ModelDeployment did: a request may be crashing every engine it reaches. A
	// failed start never counts. An event only (HBEP-7, Health and restarts:
	// Crash correlation; #539, #550).
	ReasonCrashCorrelated = "CrashCorrelated"
	// ReasonVerificationFailed: verification stopped provisioning in a class.
	// The lifecycle controller (#61) sets it; this states its contract.
	// A settings contradiction stops it until the serving spec changes; a
	// shape misfit stops it until the spec or the workload's resolved shapes
	// change (science-agent ruling, 31 Oct 2026).
	ReasonVerificationFailed = "VerificationFailed"
	// ReasonCrashLoopHeld: a class's current deployment ID is held after a failed first start or a RestartLoop while no
	// Instance of it was ready: no Allocation and no Instance is created on it until an Instance of it becomes
	// ready, the serving spec or the workload changes, or the operator lifts it (HBEP-7, Health and restarts, The
	// crash-loop hold). The message names the trigger, the failed Instance, the held ID and what lifts the hold.
	ReasonCrashLoopHeld = "CrashLoopHeld"
	// ReasonSubmissionRejected: the provider's last attempt was Rejected; the
	// message carries the scheduler's reason. A refusal for a full submit
	// limit shows as ReasonSubmitLimitReached instead (HBEP-7, Provisioning).
	ReasonSubmissionRejected = "SubmissionRejected"
	// ReasonProviderUnavailable: an allowed batch Provider is missing or not
	// Ready, and was skipped. A served ModelDeployment ignores managed
	// Providers in its selection, even when their labels match, and sets no
	// condition for them (HBEP-7, Reconcile loop, step 1; HBEP-5).
	ReasonProviderUnavailable = "ProviderUnavailable"
	// ReasonSpecUnsupported: a data-parallel-size above 1, a workload shape
	// that does not fit the declared context limit, a generation-config other
	// than auto, an override-generation-config or an hf-config-path (each
	// changes which generation config vLLM applies, in a way the checks do not
	// model). No Allocation is created. A reason on Degraded
	// (`@hpc-burst-science-agent`, 31 Oct 2026; the generation-config flags,
	// 1 Nov 2026).
	ReasonSpecUnsupported = "SpecUnsupported"
	// ReasonFrontNotConfigured: no front address and dial-home mode are
	// configured, so no Allocation is submitted (HBEP-11, Single-user host:
	// "each ModelDeployment carries a condition saying why"). The name began
	// as a contracts decision, which `@hpc-burst-science-agent` confirmed on
	// 31 Oct 2026 as a reason on Degraded; HBEP-11 now names it (Test plan).
	ReasonFrontNotConfigured = "FrontNotConfigured"
	// ReasonIdentityUnresolved: the deployment ID of a class cannot be
	// computed, so no Allocation is created in it. It is its own reason,
	// separate from ReasonSpecUnsupported, because it asks the operator for
	// something else: SpecUnsupported means "edit the spec"; IdentityUnresolved
	// means "fix the Hub token or the revision, or investigate the colliding
	// identity record" (`@hpc-burst-science-agent`, 31 Oct 2026).
	//
	//   - It is set for a permanent Hub failure (one that hubfiles.Retryable
	//     reports as not retryable: 401, 403, 404, a blob or size mismatch, a
	//     refused listing, a cross-host Link, too many pages, a file too large,
	//     a bad token file) or for a collision with the record id-<12 hex> (an
	//     existing identity record of that name holds another full ID). The
	//     message names the cause.
	//   - Transient Hub failures (transport errors, 429, 5xx) are not this
	//     reason: the controller backs off and retries them, with no reason set.
	//   - A permanent Hub failure is not retried with backoff: the controller
	//     sets the reason and evaluates the class again when the
	//     ModelDeployment's spec or the Hub token changes, and at the periodic
	//     resync (HBEP-3, Current IDs, the file list and rollout).
	//   - A collision never loops: the controller sets the reason, raises the
	//     event, and evaluates the class again only when the ModelDeployment's
	//     spec or the identity records change; neither a token change nor the
	//     periodic resync re-evaluates it (HBEP-3, Display form).
	ReasonIdentityUnresolved = "IdentityUnresolved"
	// ReasonSubmitLimitReached: a submission was refused for a full submit
	// limit, told by Slurm's reason name (QOSMaxSubmitJobPerUserLimit,
	// AssocMaxSubmitJobLimit, MaxSubmitJobsPerAccount, or the group limits
	// QOSGrpSubmitJobsLimit and AssocGrpSubmitJobsLimit), or no allowed
	// Provider has a free slot for a missing primary. It names the Provider,
	// the limit and Slurm's reason line. It is no failure: the attempt is
	// retried with the Rejected backoff, and it counts toward neither
	// RestartLoop nor a class pause. It takes the place of
	// ReasonSubmissionRejected for such a refusal (HBEP-7, Provisioning and
	// Events and conditions; HBEP-4, QOS limits; `@hpc-burst-science-agent`,
	// 1 Nov 2026).
	ReasonSubmitLimitReached = "SubmitLimitReached"
	// ReasonNoOverlapSlot: in no-overlap mode, from the primary's drain start
	// until its successor is ready, because no allowed Provider can take the
	// replacement beside its predecessor. It names the Provider and the limit.
	// ReasonReplacementLate is not set in this mode (HBEP-7, Handover,
	// No-overlap mode; `@hpc-burst-science-agent`, 1 Nov 2026).
	ReasonNoOverlapSlot = "NoOverlapSlot"
	// ReasonPartitionTooShort: an allowed Provider's time limit is not longer
	// than the lead an Instance needs (its drain window plus handoverMargin
	// plus health.startTimeout), so no Allocation is created there. It names
	// the partition, the time limit, the bound that set it (maxTime, the QOS's
	// maxWall or leaseLimit) and the lead (HBEP-7, Provisioning, A partition
	// too short; `@hpc-burst-science-agent`, 1 Nov 2026).
	ReasonPartitionTooShort = "PartitionTooShort"
)

// Reasons of a ModelDeployment's Ready, Progressing and Degraded conditions in
// the ordinary case, a contracts decision (HBEP-7, Events and conditions,
// names the conditions but not these reasons).
const (
	// ReasonEnoughReady: Ready is true, with at least as many ready Instances
	// as desired.
	ReasonEnoughReady = "EnoughReady"
	// ReasonNotEnoughReady: Ready is false, with fewer ready Instances than
	// desired and no more specific reason.
	ReasonNotEnoughReady = "NotEnoughReady"
	// ReasonProvisioning: Progressing is true while the controller creates,
	// starts or replaces Allocations and Instances.
	ReasonProvisioning = "Provisioning"
	// ReasonStable: Progressing is false, with nothing to do.
	ReasonStable = "Stable"
	// ReasonAsDesired: Degraded is false.
	ReasonAsDesired = "AsDesired"
	// ReasonHeldByKeptWarm: Progressing is false while the deployment's delete waits on the held-by-kept-warm finalizer for marked,
	// started Allocations; the controller is waiting on a release, which an approved Release can make (HBEP-10, The report, Kept warm).
	ReasonHeldByKeptWarm = "HeldByKeptWarm"
	// ReasonEnded: Progressing is false once the deployment's end is recorded with reason EndTime (beta; HBEP-7, The
	// recorded end): it stays shut down whatever spec.endTime says, until a named reopen.
	ReasonEnded = "Ended"
	// ReasonWindowEnded: Progressing is false once the deployment's end is recorded with reason ServingWindow, which
	// is final (HBEP-7, The one-off serving window; The recorded end).
	ReasonWindowEnded = "WindowEnded"
	// ReasonRetryPending: Progressing is false while a failed first start of a proven deployment ID waits for the end of
	// the Instance that holds that ID's one retry; nothing is placed on the ID meanwhile. Its message names that
	// Instance (beta; HBEP-7, Health and restarts, The crash-loop hold, Triggers).
	ReasonRetryPending = "RetryPending"
	// ReasonEndTimeIgnored: the reason of the degraded event raised on a ModelDeployment whose end is recorded, once for
	// each later spec.endTime that would have reopened it, naming the recorded end and the reopen (HBEP-7, The recorded
	// end).
	ReasonEndTimeIgnored = "EndTimeIgnored"
	// ReasonReopenRefused: the reason of the degraded event raised when a reopen names a recorded end with reason
	// ServingWindow, which is final (HBEP-7, The recorded end).
	ReasonReopenRefused = "ReopenRefused"
)

// Instance condition types (metav1.Condition), written by the lifecycle
// controller (HBEP-7, Events and conditions).
const (
	ConditionVerified         = "Verified"
	ConditionQualified        = "Qualified"
	ConditionWarmedUp         = "WarmedUp"
	ConditionHealthy          = "Healthy"
	ConditionAgentUnreachable = "AgentUnreachable"
	// ConditionTunnelConnected: whether frps lists the Instance's proxy as
	// online (HBEP-6, Path state and the inventory). The lifecycle controller
	// writes it, only from frps's proxy list; the plugin's calls and the
	// front's probe never set it. An Instance becomes ready only with it True
	// (HBEP-7, Instance start). HBEP-6 proposed the name for the contracts, and
	// issue #90 lists it there.
	ConditionTunnelConnected = "TunnelConnected"
)

// Reasons of an Instance's Verified, Qualified and WarmedUp conditions, a
// contracts decision (HBEP-7, Instance start and Health and restarts).
const (
	// ReasonPending: the check has not run yet for the current verification
	// generation (status Unknown).
	ReasonPending = "Pending"
	// ReasonPassed: the check passed (status True).
	ReasonPassed = "Passed"
	// ReasonFailed: the check failed (status False); the Instance ends with
	// ReasonVerificationFailed or ReasonQualificationFailed.
	ReasonFailed = "Failed"
	// ReasonWorkerRestart and ReasonInstanceRestart: the check runs again
	// after a restart of a worker or of the whole Instance (status Unknown);
	// the restart raised the verification generation.
	ReasonWorkerRestart   = "WorkerRestart"
	ReasonInstanceRestart = "InstanceRestart"
)

// Reasons of an Instance's Healthy condition. The malfunction signals are
// also InstanceRestart.Signal (HBEP-7, Health and restarts).
const (
	// ReasonHealthy: no malfunction signal (status True).
	ReasonHealthy = "Healthy"
	// ReasonProbeFailing: health.failureThreshold failed probes in a row.
	ReasonProbeFailing = "ProbeFailing"
	// ReasonErrorsOnly: every answer a server error for health.errorOnlyWindow.
	ReasonErrorsOnly = "ErrorsOnly"
	// ReasonNoProgress: requests running and the generated-token counter
	// unchanged for health.noProgressTimeout.
	ReasonNoProgress = "NoProgress"
	// ReasonPartExited: a part exited without being told to, whatever its
	// exit code.
	ReasonPartExited = "PartExited"
	// ReasonRouterCheckFailing: behind a router, the router's active check
	// of the worker failed for health.failureThreshold reports in a row, while
	// the worker's current generation is verified (HBEP-7, Several workers;
	// `@hpc-burst-science-agent`, 12 Nov 2026, #429, Q5).
	ReasonRouterCheckFailing = "RouterCheckFailing"
	// ReasonKVSkew: with several workers, one worker at a full KV cache with
	// requests waiting while a sibling the router routes to idles, for
	// health.kvSkewTimeout (HBEP-7, Health and restarts; #518).
	ReasonKVSkew = "KVSkew"
)

// ReasonRouterRestart is the reason of the router rung's failing event: the
// controller restarts an Instance's router, which leaves the workers running
// (HBEP-7, Several workers and Health and restarts; HBEP-8, Reasons).
const ReasonRouterRestart = "RouterRestart"

// Reasons of an Instance's AgentUnreachable condition.
const (
	// ReasonReportsMissing: status True, no report for health.agentTimeout.
	ReasonReportsMissing = "ReportsMissing"
	// ReasonReporting: status False, the agent reports.
	ReasonReporting = "Reporting"
)

// Reasons of an Instance's TunnelConnected condition (HBEP-6, Path state and
// the inventory). The condition is never left True on a list that could not be
// read.
const (
	// ReasonProxyOnline: status True, frps lists the Instance's proxy as
	// online.
	ReasonProxyOnline = "ProxyOnline"
	// ReasonProxyOffline: status False, frps lists the proxy as offline, or
	// does not list it at all.
	ReasonProxyOffline = "ProxyOffline"
	// ReasonProxyListUnreadable: status Unknown, frps's list could not be
	// read, for example with its web server stopped.
	ReasonProxyListUnreadable = "ProxyListUnreadable"
)

// Reasons an Instance ends or fails, for InstanceStatus.EndReason and the
// failing event (HBEP-7).
const (
	// ReasonRegistrationTimeout: the agent did not register within
	// health.registrationTimeout of the job's start.
	ReasonRegistrationTimeout = "RegistrationTimeout"
	// ReasonStartTimeout: the Instance did not reach ready within
	// health.startTimeout of its start instruction.
	ReasonStartTimeout = "StartTimeout"
	// ReasonTunnelNotConnected: the Instance did not reach ready within
	// health.startTimeout and, at that moment, its TunnelConnected condition
	// was not True, whether False (ReasonProxyOffline) or Unknown
	// (ReasonProxyListUnreadable). It replaces ReasonStartTimeout then; the
	// release, the replacement and the RestartLoop counting are the same
	// (HBEP-7, Instance start; HBEP-6, Test plan, Key restriction). It does not
	// replace ReasonRegistrationTimeout or DialHomeUnreachable, which are about
	// an agent that never registered.
	ReasonTunnelNotConnected = "TunnelNotConnected"
	// ReasonAllocationEndedEarly: the Allocation ended while its Instance was
	// not ended, before the Instance's hard end.
	ReasonAllocationEndedEarly = "AllocationEndedEarly"
	// ReasonAllocationFailed, ReasonAllocationLost and ReasonAllocationRefused:
	// the Allocation's provider phase was Failed, Lost or Refused.
	ReasonAllocationFailed  = "AllocationFailed"
	ReasonAllocationLost    = "AllocationLost"
	ReasonAllocationRefused = "AllocationRefused"
	// ReasonQualificationFailed: a qualification or warm-up check failed.
	ReasonQualificationFailed = "QualificationFailed"
	// ReasonShareDoesNotFit: the job's agent registered devices, or an agent
	// build, that can't hold the Instance's claim in its Allocation's share
	// record: the shares on its device exceed the device's registered memory
	// (every claim but the first there ends), or the agent lacks the instances
	// capability (every claim ends). A failed end that counts toward the loop
	// pause and triggers no crash-loop hold (HBEP-259, phase 1, The agent: When
	// the job doesn't fit what was claimed; HBEP-8).
	ReasonShareDoesNotFit = "ShareDoesNotFit"
	// ReasonBuildBesideLoadedCoTenant: the agent refused the image build of the
	// Instance's whole-Instance restart (rung 2) on a shared device beside a
	// loaded co-tenant, so the Instance moved to rung 3: it ends alone and places
	// again on another Allocation. A failed end that counts toward the loop pause
	// and triggers no crash-loop hold (HBEP-259, phase 1, Failures and release: A
	// restage that needs a build; HBEP-8).
	ReasonBuildBesideLoadedCoTenant = "BuildBesideLoadedCoTenant"
	// ReasonDrained: the Instance drained and ended normally.
	ReasonDrained = "Drained"
	// ReasonHedgeLost: the Instance was a hedge's member and another member
	// served first (beta; HBEP-7, Hedging (beta)). It is no failure: like
	// Drained it releases nothing by itself and counts towards no failure
	// streak. It is also the reason of the replaced event raised for each
	// hedge loser (HBEP-8, Reasons).
	ReasonHedgeLost = "HedgeLost"
	// ReasonRankedOut: the Instance was ranked below a peer, or had no peer to
	// outrank, at its ranking point, or a candidate outranked it and it
	// drained (beta; HBEP-7, Over-allocation and qualification (beta), The
	// ranking point). It is no failure: like Drained and HedgeLost it releases
	// nothing by itself and counts towards no failure streak, and its
	// Allocation follows its retention policy as warm capacity. It is also the
	// reason of the replaced event raised for it (HBEP-8, Reasons).
	ReasonRankedOut = "RankedOut"
	// ReasonReferenceSuspect: the reason of the degraded event raised when an
	// expected-performance entry is suspended for a ModelDeployment, two
	// Allocations in a row having missed it (beta; HBEP-7, The throughput
	// gate, A suspect reference; HBEP-8, Reasons). It is an event reason only:
	// no Degraded condition carries it.
	ReasonReferenceSuspect = "ReferenceSuspect"
	// ReasonVerificationFailed and ReasonRestartLoop, the Degraded reasons
	// above, are end reasons too: an Instance whose verification failed, or
	// whose restarts formed a loop, ends with that reason (HBEP-7, Instance
	// start; Health and restarts).
)

// ReasonRequeued is the reason of an Allocation's Failed phase when the
// scheduler requeued its job, and of the Instance that ends with it (HBEP-4,
// Phases; HBEP-3, open question 13).
const ReasonRequeued = "Requeued"

// Provider condition types (metav1.Condition). The Provider's controller
// writes them, except ConditionDialHomeUnreachable (docs/development.md,
// Writers).
const (
	// ConditionProviderReady: the age of the last successful queue read is
	// within ProviderReadyStaleness (HBEP-4, Operational readiness 1). Its
	// type string is ConditionReady's. True with ReasonPolled, False with
	// ReasonReadsFailing. A reader judges it with ProviderReady, which also
	// checks the age, so a Provider whose controller stopped stops counting.
	ConditionProviderReady = ConditionReady
	// ConditionDialectMismatch: a reply's data_parser differs from the
	// profile's jsonDataParser (HBEP-4, The Slurm dialect).
	ConditionDialectMismatch = "DialectMismatch"
	// ConditionDialHomeKeyMissing: in ssh dial-home mode, a dial-home key file
	// is missing on the platform (HBEP-4, Submission).
	ConditionDialHomeKeyMissing = "DialHomeKeyMissing"
	// ConditionCredentialsExpiring and ConditionCredentialsRejected: a managed
	// provider's key expires within a day, or was refused (HBEP-4, Managed
	// provider in alpha).
	ConditionCredentialsExpiring = "CredentialsExpiring"
	ConditionCredentialsRejected = "CredentialsRejected"
	// ConditionCredentialsInvalid: the credentials file, or the key file it
	// names, is readable by others or not owned by the controller's user, so
	// no provider call is made (HBEP-11, Credentials). The name began as a
	// contracts decision, which `@hpc-burst-science-agent` confirmed on 31
	// Oct 2026; HBEP-11 now names it.
	ConditionCredentialsInvalid = "CredentialsInvalid"
	// ConditionPathUnresolved: HOME, or the variable that stagingDir starts
	// with, is unset, empty or unsafe on the login node, so no call that needs
	// the path is made (HBEP-4, Transport). A contracts decision for the name,
	// which `@hpc-burst-science-agent` confirmed (31 Oct 2026).
	ConditionPathUnresolved = "PathUnresolved"
	// ConditionDialHomeUnreachable: an Instance on this Provider could not
	// register through its dial-home path (HBEP-11, Single-user host). The
	// lifecycle controller, which sees registrations, sets it by server-side
	// apply under FieldManagerLifecycle and owns only this condition type
	// (DialHomeUnreachableApply); the Provider's controller keeps it when it
	// writes the rest of the status. The name is a contracts decision, which
	// `@hpc-burst-science-agent` confirmed (31 Oct 2026).
	ConditionDialHomeUnreachable = "DialHomeUnreachable"

	// ConditionContentionUnknown: the Provider has fairShare, and its controller can't tell whether another user waits
	// (HBEP-4, Provider status; HBEP-7, Fair yielding, Unknown): the platform's privateData is absent (not measured) or
	// lists jobs (other users' jobs are hidden, and a hidden queue reads like an empty one), or the last pending-queue
	// read failed. True names the cause. Unknown contention never applies the cap.
	ConditionContentionUnknown = "ContentionUnknown"
)

// ReasonAgentRegistered: ConditionDialHomeUnreachable is False, because an
// agent on the Provider registered through the dial-home path. The True
// reason is ReasonRegistrationTimeout.
const ReasonAgentRegistered = "AgentRegistered"

// EventReasonShapesFit is the ready event the lifecycle controller raises on
// a ModelDeployment when a shape-misfit stop lifts, because the workload's
// resolved shapes now fit (HBEP-7, Verification).
const EventReasonShapesFit = "ShapesFit"

// EventReasonCrashLoopHoldLifted is the ready event the lifecycle controller raises on a ModelDeployment when a crash-loop
// hold lifts, saying what lifted it (HBEP-7, Health and restarts, The crash-loop hold).
const EventReasonCrashLoopHoldLifted = "CrashLoopHoldLifted"

// EventReasonEarlyHandover is the replaced event the lifecycle controller raises on a ModelDeployment when a Provider's
// fair-share cap drains a primary early, its replacement ready: it names the Provider, our running GPUs there, the cap
// and the oldest wait (beta; HBEP-7, Fair yielding, The surface).
const EventReasonEarlyHandover = "EarlyHandover"

// ReasonFairShareStale is the degraded event raised on a ModelDeployment with an Allocation on a Provider whose
// fair-share cap stands aside because the last good pending-queue read, which shows another user waiting long enough,
// is older than three poll intervals: contention is unknown, which never applies the cap (HBEP-7, Fair yielding,
// Unknown).
const ReasonFairShareStale = "FairShareStale"

// ReasonFairShareUnfreeable is the degraded event raised on a ModelDeployment that holds running GPUs on a Provider
// whose fair-share cap is in force and over, but which the cap may not free: its retention sets neither
// releaseForFairShare nor ReleaseWhenIdle (HBEP-7, Fair yielding, The cap's release). It names the GPUs it holds and how
// many the cap is over by; an approved Release Operation may still release them.
const ReasonFairShareUnfreeable = "FairShareUnfreeable"

// EventReasonReopened is the ready event the lifecycle controller raises on a ModelDeployment when a named reopen clears
// its recorded end (beta; HBEP-7, The recorded end).
const EventReasonReopened = "Reopened"

// EventReasonWindowStarted is the ready event the lifecycle controller raises on a ModelDeployment when its one-off
// serving window starts, at the first ready Instance, naming the effective end (beta; HBEP-7, The one-off serving
// window). The window's end raises an event of reason ReasonWindowEnded, and an hour before it ReasonWindowEnding.
const EventReasonWindowStarted = "WindowStarted"

// ReasonWindowEnding is the ending-soon event raised on a ModelDeployment an hour before its serving window's effective
// end, in place of the lease-keyed NoReplacementReady (beta; HBEP-7, The one-off serving window).
const ReasonWindowEnding = "WindowEnding"

// EventReasonKeptAfterFailure is the event the lifecycle controller raises on a ModelDeployment when it keeps a failed
// Instance's Allocation for a retry (beta; HBEP-7, Keep on failure, The surface): it names the Allocation, the
// failure's reason and the bounds.
const EventReasonKeptAfterFailure = "KeptAfterFailure"

// EventReasonHostShareNarrowed is the degraded event the lifecycle controller raises on a ModelDeployment with
// spec.resources when the partition of a Provider hosting one of its live Instances stops fitting that host share
// while another allowed Provider's still fits (beta; HBEP-7, Provisioning; #834): it names the Provider and both
// values, once per Provider each time it stops fitting.
const EventReasonHostShareNarrowed = "HostShareNarrowed"

// EventReasonTunnelOrphaned is the degraded event the lifecycle controller
// raises when frps lists an online proxy whose name is no current Instance's
// UID: an orphan (HBEP-6, The inventory; HBEP-8, Reasons in alpha). It regards
// the Allocation whose credential admitted the tunnel, else the lifecycle
// Lease, and repeats at most once an hour while the orphan lasts (HBEP-8,
// Repeating conditions). It is a Go constant only: no condition or CRD field
// carries it (`@hpc-burst-science-agent`, 1 Nov 2026, for #167).
const EventReasonTunnelOrphaned = "TunnelOrphaned"

// EventReasonHandedOver is the replaced event the lifecycle controller raises
// on an Instance whose drain start has been reached, when another Instance
// serves in its place (HBEP-7, Handover; HBEP-8, Reasons in alpha). It was a
// string literal at its call site; it is a constant by `@hpc-burst-science-agent`'s
// ruling of 2 Nov 2026, for #239.
const EventReasonHandedOver = "HandedOver"

// EventReasonRelayFailed is the untyped Warning event the batch Provider's
// controller raises, regarding the Allocation, when a host-dialed relay ends
// for good for a reason other than being superseded or its job ending: a
// step-limit refusal, more than 120 restarts in an hour of sessions that came
// up and then dropped, or another final end. It names the channel and the cause
// (HBEP-6, Dial-home modes, host-dialed, as amended by PRs #298 and #301;
// HBEP-8, open question 14). No CRD field carries it. The Allocation condition
// ConditionRelayEndedForGood follows it, with reason ReasonRelayFailed, the same
// word.
const EventReasonRelayFailed = "RelayFailed"

// EventReasonNoReplacementReady is the ending-soon event the lifecycle
// controller raises on a ready Instance whose drain start is less than an hour
// away while no replacement is ready (HBEP-7, Events and conditions; HBEP-8,
// Reasons in alpha). A constant by the same ruling as EventReasonHandedOver.
const EventReasonNoReplacementReady = "NoReplacementReady"

// EventReasonReady is the ready event the lifecycle controller raises on an
// Instance once it is verified, qualified and warmed up, and the front routes
// to it (HBEP-7, Instance start; HBEP-8, Reasons in alpha). It was a string
// literal at its call site like the two above, and is a constant for the same
// reason, added with them for #239.
const EventReasonReady = "Ready"

// Reasons of a managed Provider's conditions (HBEP-4, Managed provider in
// alpha; HBEP-11, Credentials), so the lifecycle controller and the front can
// match them exactly. The managed Provider's controller (#69) writes all nine.
// Its stand-in, pkg/provider/fake.ManagedController, writes the six of
// ConditionProviderReady, ConditionCredentialsRejected and
// ConditionCredentialsExpiring; it does not model ConditionCredentialsInvalid.
const (
	// ReasonCatalogRead: ConditionProviderReady is True for a managed
	// Provider, because its catalog listing succeeded within the staleness
	// bound.
	ReasonCatalogRead = "CatalogRead"
	// ReasonKeyAccepted and ReasonKeyRejected: ConditionCredentialsRejected is
	// False because the gateway accepted the key, or True because it answered
	// 401 or 403.
	ReasonKeyAccepted = "KeyAccepted"
	ReasonKeyRejected = "KeyRejected"
	// ReasonNotExpiring, ReasonExpiresWithinADay and ReasonExpired: the
	// reasons of ConditionCredentialsExpiring, from the credentials file's
	// expiry. It is True within a day of the expiry and after it.
	ReasonNotExpiring       = "NotExpiring"
	ReasonExpiresWithinADay = "ExpiresWithinADay"
	ReasonExpired           = "Expired"
	// ReasonFileRead, ReasonFileRefused and ReasonNoCredentialsFile: the
	// reasons of ConditionCredentialsInvalid for a managed Provider. It is
	// False when the file was read, True when provider.ReadManagedCredentials
	// refused the file, and True when spec.credentialsRef names no file (alpha
	// reads no secretRef).
	ReasonFileRead          = "FileRead"
	ReasonFileRefused       = "FileRefused"
	ReasonNoCredentialsFile = "NoCredentialsFile"
)

// Event reasons that are not condition reasons (HBEP-8 keeps the event
// vocabulary; these are the ones the implementable HBEPs name).
const (
	// ReasonDrainWindowShort is the reason of the front's degraded event for a
	// PlatformProfile with a batch Provider whose drainWindow is below the
	// front's maxRequestDuration plus the profile's drainMargin (HBEP-5,
	// Draining, the check).
	ReasonDrainWindowShort = "DrainWindowShort"
)

// Allocation condition types (crossplane's condition type, since Allocation
// status is crossplane-runtime's managed-resource status). The Provider's
// controller writes them.
const (
	// ConditionSubmittedAsOther: the job was established with another
	// partition, time limit or GPU count than requested; the lifecycle
	// controller replaces the Allocation (HBEP-4, The Slurm dialect, Read-back).
	ConditionSubmittedAsOther xpv2.ConditionType = "SubmittedAsOther"
	// ConditionAdminHold: the recorded job carries an admin hold, which the
	// provider never lifts (HBEP-4, Phases).
	ConditionAdminHold xpv2.ConditionType = "AdminHold"
	// ConditionJobCompleting is True while the recorded job's state carries
	// the COMPLETING flag (status.atProvider.jobCompleting is true): its
	// message names the job, its state and since when, taken from the queue
	// listing's end_time, so a job stuck in COMPLETING on a bad node is
	// visible. It is set False, with ReasonJobNotCompleting, when the flag
	// clears, and never written for a job that was not seen completing
	// (HBEP-4, Phases, A completing job; `@hpc-burst-science-agent`, 1 Nov
	// 2026, for #198; proposed).
	ConditionJobCompleting xpv2.ConditionType = "JobCompleting"
	// ConditionSubmissionResolved is False with reason ReasonNeedsOperator
	// when, in fallback mode, an attempt is still Unknown after the profile's
	// unknownBound (HBEP-7, open question 11; spike S4's names).
	ConditionSubmissionResolved xpv2.ConditionType = "SubmissionResolved"
	// ConditionRelayEndedForGood is True once a host-dialed relay of the
	// Allocation ended for good for a reason other than being superseded or
	// its job ending: a step-limit refusal, more than 120 restarts in an hour
	// of sessions that came up and then dropped, or another final end. The
	// Provider's controller sets it on the Observe after the end, with reason
	// ReasonRelayFailed and the RelayFailed event's message, "the <channel>
	// relay ended for good: <cause>", and never clears it. The lifecycle
	// controller then ends the Allocation's Instances and releases it (HBEP-6,
	// What ends a relay; HBEP-7, Reconcile loop, step 5; issue #304; proposed).
	// Its name differs from the event's reason on purpose: the event stays an
	// untyped Warning, and this condition is what the lifecycle acts on.
	ConditionRelayEndedForGood xpv2.ConditionType = "RelayEndedForGood"
)

// Reasons of an Allocation's RelayEndedForGood condition.
const (
	// ReasonRelayFailed: the condition is True; a relay ended for good. It is
	// the same word as the Provider controller's RelayFailed event, which it
	// follows (EventReasonRelayFailed).
	ReasonRelayFailed xpv2.ConditionReason = "RelayFailed"
)

// Reasons of an Allocation's JobCompleting condition.
const (
	// ReasonJobCompleting: the condition is True; the job's state carries
	// COMPLETING.
	ReasonJobCompleting xpv2.ConditionReason = "Completing"
	// ReasonJobNotCompleting: the condition is False; the flag has cleared,
	// or no read lists the job any more.
	ReasonJobNotCompleting xpv2.ConditionReason = "NotCompleting"
)

// Reasons of an Allocation's SubmissionResolved condition (spike S4).
const (
	ReasonNeedsOperator xpv2.ConditionReason = "NeedsOperator"
	ReasonResolved      xpv2.ConditionReason = "Resolved"
)

// Reasons of a Provider's ContentionUnknown condition (ConditionContentionUnknown; HBEP-4, Provider status; HBEP-7, Fair
// yielding, Unknown). True names why the Provider's controller can't tell whether another user waits. The condition is
// present only while that is so: a good read, or a Provider without fairShare, removes it.
const (
	// ReasonPrivateDataUnknown: the platform's privateData is absent, so not measured: other users' jobs may be hidden,
	// and no read is made.
	ReasonPrivateDataUnknown = "PrivateDataUnknown"
	// ReasonJobsHidden: the platform's privateData lists jobs, so other users' jobs are hidden from us and a read would
	// see an empty queue: no read is made.
	ReasonJobsHidden = "JobsHidden"
	// ReasonReadFailed: the last pending-queue read failed. The status's contention stays as last read, and the next
	// read is tried at the next poll.
	ReasonReadFailed = "ReadFailed"
)

// Reasons of a Provider's Ready condition (ConditionProviderReady).
const (
	// ReasonPolled: Ready is True; the Provider's controller read the
	// platform successfully within ProviderReadyStaleness.
	ReasonPolled = "Polled"
	// ReasonReadsFailing: Ready is False; no read has succeeded for longer
	// than ProviderReadyStaleness, or none ever has. The message names the
	// time of the last success, not its age, so it does not change from one
	// pass to the next.
	ReasonReadsFailing = "ReadsFailing"
	// ReasonLoginHostInUse: Ready is False; the Provider is in host-dialed
	// mode, and another host-dialed Provider already holds its login host, as
	// `ssh -G` resolves HostName through each Provider's own ssh config. The
	// message names the login host and the Provider holding it. The planner
	// treats the Provider as unusable (ReasonProviderUnavailable), so no
	// Allocation is created to wait on it (HBEP-6, Dial-home modes,
	// host-dialed, as PR #298 amends it).
	ReasonLoginHostInUse = "LoginHostInUse"
	// ReasonRelayKeeperUnavailable: Ready is False; the Provider is in
	// host-dialed mode with the relay keeper (beta), and no exchange with the
	// keeper has succeeded under the controller's current lead, or none has
	// succeeded for longer than a desired set's validity. The controller
	// admits no new Allocation meanwhile and leaves running ones as they are,
	// since the keeper holds their relays, and sets Ready True again at the
	// next successful exchange (HBEP-6, Dial-home modes, The relay keeper, as
	// PR #360 amends it).
	ReasonRelayKeeperUnavailable = "RelayKeeperUnavailable"
)

// Reasons of the read-back (HBEP-4, The Slurm dialect, Read-back). The
// Provider's controller compares the job the scheduler established with the
// request on the first observe after the job is established: a later change,
// such as an administrator's extension of the time limit, is a later hard end
// (status.atProvider.hardEnd), never a mismatch. The name is checked on every
// observe, so a failed cancel of a renamed job is retried.
const (
	// ReasonReadBackMismatch is the reason of ConditionSubmittedAsOther, set
	// True when the job's partition, time limit or GPU count differs from the
	// request. The message names each field with both values. Once set it is
	// never cleared: the lifecycle controller replaces the Allocation.
	ReasonReadBackMismatch xpv2.ConditionReason = "ReadBackMismatch"
	// ReasonJobRenamed is the reason (status.atProvider.reason, exactly this
	// string) of the phase Refused when the scheduler stored the job under a
	// name other than the tag, as a platform that shortens job names does. The
	// provider cancels the job, and the phase stays Refused. No condition
	// carries it: the managed reconciler owns Synced.
	ReasonJobRenamed = "JobRenamed"
)
