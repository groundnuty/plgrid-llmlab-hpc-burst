package v1alpha1

import "strconv"

// The API group and version (HBEP-11, open question 1).
const (
	Group   = "hpcburst.groundnuty.github.io"
	Version = "v1alpha1"
)

// Finalizers (HBEP-11, Ownership, records and deletion). A CRD cannot impose a
// finalizer, so the controllers add these and the tests exercise them.
const (
	// FinalizerDrain is on every Instance. The lifecycle controller removes it
	// only once the Instance is ended, so deleting a ModelDeployment drains its
	// Instances before they go.
	FinalizerDrain = Group + "/drain"

	// FinalizerCancelAll is on every Allocation. It cancels, through the
	// provider plugin, every live job that carries the Allocation's tag, and
	// stays while an attempt is unresolved.
	FinalizerCancelAll = Group + "/cancel-all"

	// FinalizerKeptWarm is on a ModelDeployment that an End with delete is
	// deleting while one of its Allocations is kept warm (AnnotationKeptWarm).
	// The lifecycle controller adds it at the End's commit, before its delete,
	// since a finalizer cannot be added once deletion has begun, and removes it
	// once the deployment is being deleted and none of its Allocations carries
	// the mark. While it holds, a marked Allocation skips retention's deletion
	// rule, so a person's later direct delete, which has no finalizer of this
	// kind, still releases it (HBEP-10, The report, as amended by #698).
	FinalizerKeptWarm = Group + "/held-by-kept-warm"

	// FinalizerOperationUnfinished is on an Operation that is committed and not
	// finished. The lifecycle controller adds it at the Operation's commit and
	// removes it once the Operation is finished, so a person's delete of an
	// unfinished Operation waits, and its committed targets and the count it has
	// to give back are not lost (HBEP-10, The report, Kept warm). It is a
	// metadata update of the Operation object (the update verb on operations,
	// not operations/status).
	FinalizerOperationUnfinished = Group + "/operation-unfinished"
)

// Label keys under the group's prefix (HBEP-11, API, Labels).
const (
	// On Providers (HBEP-3).
	LabelOrganization = Group + "/organization"
	LabelPlatform     = Group + "/platform"
	LabelPartition    = Group + "/partition"
	LabelAccount      = Group + "/account"

	// On Allocations and Instances.
	LabelProvider        = Group + "/provider"
	LabelModelDeployment = Group + "/model-deployment"

	// On Instances, identity records and verification records. The value is the
	// deployment ID's display form: a label value holds at most 63 characters.
	LabelDeploymentID = Group + "/deployment-id"

	// On identity, verification and accounting records: RecordIdentity,
	// RecordVerification or RecordAccounting.
	LabelRecord = Group + "/record"

	// On verification records: the UID of the Instance they belong to.
	LabelInstanceUID = Group + "/instance-uid"
)

// Values of LabelRecord.
const (
	RecordIdentity     = "identity"
	RecordVerification = "verification"
	RecordAccounting   = "accounting"
	// RecordCrashLoopHold: a crash-loop hold on one deployment ID (HBEP-7, Health and restarts, The crash-loop hold).
	RecordCrashLoopHold = "crash-loop-hold"
)

// Annotation keys on an Allocation (HBEP-11, The Allocation's record). The
// provider writes each with a resourceVersion precondition, except those that the
// lifecycle controller writes: AnnotationIdleSince and AnnotationShares, with the
// same precondition, and AnnotationQueuedSuccessor and AnnotationShareable, once,
// in the Allocation's create request, so no precondition applies. CRD validation
// cannot guard them: it reaches no metadata beyond the name.
const (
	// AnnotationExternalName is crossplane-runtime's external-name key. Its
	// value is the job tag (HBEP-3).
	AnnotationExternalName = "crossplane.io/external-name"

	// AnnotationSubmission holds the latest submission attempt: number, token,
	// state, writer, time and reason.
	AnnotationSubmission = Group + "/submission"

	// AnnotationJobID is the established job ID, written once, never changed or
	// removed.
	AnnotationJobID = Group + "/job-id"

	// AnnotationHoldLifted is the job ID whose hold was lifted. A hold is
	// never lifted again.
	AnnotationHoldLifted = Group + "/hold-lifted"

	// AnnotationReadBack is the job ID whose settings matched the request in
	// the read-back: the provider compares the job's partition, time limit and
	// GPU count with the request on the first observe after the job is
	// established, and only then (HBEP-4, Read-back). Its value is that job ID
	// as a string. Only the provider writes it, and it has no default: an
	// Allocation whose job has not been read back has none.
	AnnotationReadBack = Group + "/read-back"

	// AnnotationAbandonAttempt is an operator's decision on an unresolved
	// attempt, in fallback mode.
	AnnotationAbandonAttempt = Group + "/abandon-attempt"

	// AnnotationIdleSince is when the Allocation became idle: it hosts no
	// Instance. It is the anchor of retention's idleLimit and the profile's
	// maxIdle (HBEP-7, Retention). Its one writer is the lifecycle
	// controller, unlike the annotations above (IdleSince, SetIdleSince).
	AnnotationIdleSince = Group + "/idle-since"

	// AnnotationQueuedSuccessor is the queued-successor mark, on an
	// Allocation created for a no-overlap successor of a primary, or for a
	// retry of one, whose own Allocation on the same Provider still holds its
	// slot (HBEP-7, Handover, No-overlap mode; HBEP-11, Ownership). The
	// successor pends behind the per-user cap that primary holds, not in the
	// scheduler's queue. Its one writer is the lifecycle controller, which
	// writes it once, in the Allocation's create request (value: the Provider
	// and the limit), and never changes or removes it: it is fixed at
	// creation, and no recorder sees the Allocation unmarked. The Provider's
	// controller only reads it: a marked Allocation adds no queue wait, and
	// its queueWaitRecorded is set all the same (HBEP-4, Provider status).
	AnnotationQueuedSuccessor = Group + "/queued-successor"

	// AnnotationShares is an Allocation's share record (HBEP-259, phase 1, The
	// share record): the room claimed on it, a JSON list of claims, one per
	// Instance (ShareEntry; EncodeShares, DecodeShares). Its one writer is the
	// lifecycle controller, by compare-and-swap on the Allocation, so decisions
	// on one Allocation are serialised across every deployment that shares it.
	// It is absent on every Allocation from before phase 1 and on every
	// unshared deployment's. In this build only placement behind the lifecycle
	// controller's test-only switch writes it: sharing is not enabled.
	AnnotationShares = Group + "/shares"

	// AnnotationShareable marks an Allocation created for a deployment with a
	// share (HBEP-259, phase 1, The agent: Shareable, and mixed versions). The
	// lifecycle controller writes it once, in the create request, and only
	// then; an unshared deployment's Allocations never carry it. In this build
	// only placement behind the lifecycle controller's test-only switch writes
	// it: sharing is not enabled.
	AnnotationShareable = Group + "/shareable"
)

// Annotation keys on an Instance, written by the lifecycle controller with a
// resourceVersion precondition (HBEP-7, Controllers).
const (
	// AnnotationPredecessor is on a replacement Instance: the name of the
	// Instance it replaces. Each primary has at most one live replacement
	// (HBEP-7, Handover).
	AnnotationPredecessor = Group + "/predecessor"

	// AnnotationHedgeGroup is on every member of a hedge but its first (beta;
	// HBEP-7, Hedging (beta)): the name of the hedge's first member. It is set
	// in the member's create request and never changed, and the hedge is the
	// first member and the live Instances that name it.
	AnnotationHedgeGroup = Group + "/hedge-group"

	// AnnotationReleaseCause is on an Allocation the lifecycle controller
	// deletes, written before the delete: the rule followed and its subject,
	// one line of at most 256 bytes (HBEP-7, Release, The release cause;
	// HBEP-10, Audit).
	AnnotationReleaseCause = Group + "/release-cause"

	// AnnotationKeptWarm is on an Allocation whose job started after an
	// Operation committed to cancel it as queued: the Allocation is kept warm,
	// and no step of an executing Operation's passes releases it. Its value is
	// the Operation, in the release cause's form, "operation <namespace>/<name>
	// <uid>" (ReleaseCauseOperation, ParseReleaseCauseOperation). The lifecycle
	// controller writes it, before it records the target's final failure
	// JobStartedSinceCommit, and it outlives the Operation. Retention, the
	// shutdown and the deployment-deletion rule skip a marked Allocation; the
	// profile's maxIdle, its hard end, HBEP-7's unconditional releases and a
	// new Operation's approved Release release it (HBEP-10, The report, as
	// amended by #698).
	AnnotationKeptWarm = Group + "/kept-warm"

	// AnnotationRestartPrefix starts the key of a restart generation
	// (RestartGenerationAnnotation).
	AnnotationRestartPrefix = Group + "/restart-"
)

// Parts of an Instance whose restart generations the lifecycle controller
// raises (HBEP-7, Health and restarts). PartInstance is the whole Instance (the
// rung that stops, rehashes, starts, verifies, qualifies and warms up); a
// worker is one engine server process, named WorkerName(i). Alpha runs one
// worker, worker-0, and no router (HBEP-7, Summary and open question 6). A
// router, once Instances have one, is the part "router".
const PartInstance = "instance"

// PartRouter is the part name of an Instance's router, whose restart
// generation the router rung raises (HBEP-7, Health and restarts;
// `@hpc-burst-science-agent`, 12 Nov 2026, #429, Q6).
const PartRouter = "router"

// WorkerName returns the name of the i-th worker of an Instance: worker-<i>.
func WorkerName(i int) string { return "worker-" + strconv.Itoa(i) }

// RestartGenerationAnnotation returns the annotation key that holds a part's
// restart generation on an Instance, for example
// hpcburst.groundnuty.github.io/restart-worker-0. The value is a decimal
// integer, absent meaning 0. Before each restart the controller emits the
// restart's event, then raises the generation by compare-and-swap; the agent
// restarts the part when the generation it is sent rises (HBEP-7, Health and
// restarts: recorded first).
func RestartGenerationAnnotation(part string) string { return AnnotationRestartPrefix + part }

// ControllerNamespace holds the controllers' leader Leases (HBEP-11,
// Controllers), and the identity records of managed catalog entries' IDs,
// which belong to no namespace and no Provider (HBEP-9, the managed entry's
// identity record). The launcher creates it.
const ControllerNamespace = "hpcburst-system"

// LeaseLifecycle is the name of the lifecycle controller's leader Lease
// (HBEP-7, Controllers).
const LeaseLifecycle = "lifecycle"

// LeaseFront is the name of the heartbeat Lease the front renews in
// ControllerNamespace (HBEP-8, Events: Observers; HBEP-11).
const LeaseFront = "front"

// AnnotationFrontRun is the annotation on the front's heartbeat Lease that holds
// the front's run ID: 128 random bits the front draws at each start, written in
// the same write that takes the Lease and in each renewal. The front's routing
// record holds the same ID, so a record of another run is told apart from the
// current one (HBEP-5, Request path, The routing record; beta, #834).
const AnnotationFrontRun = Group + "/front-run"

// FrontRoutingConfigMap is the name of the front's routing record, a ConfigMap in
// ControllerNamespace that the launcher creates empty and the front alone writes
// (HBEP-5, Request path, The routing record; HBEP-11, Controllers; beta, #834).
const FrontRoutingConfigMap = "hpcburst-front-routing"

// FrontRoutingReadRole is the name of the agents' Role in ControllerNamespace,
// and of its RoleBinding to the agents' group, that lets an agent get the
// routing record and the front's Lease by name (HBEP-10, Identities and roles;
// beta, #834).
const FrontRoutingReadRole = "hpcburst-front-routing-read"

// ProviderLeaseName returns the name of a Provider's leader Lease: one per
// Provider, named after it (HBEP-11, Controllers). The "provider-" prefix
// keeps a Provider named "lifecycle" from sharing the lifecycle controller's
// Lease.
func ProviderLeaseName(provider string) string { return "provider-" + provider }

// AnnotationModelDeployment is on identity and verification records. Its value
// is the full name of the ModelDeployment the record belongs to. The record's
// label carries the same name shortened to fit 63 characters (LabelValue), and
// a record has no owner reference, so once the ModelDeployment is deleted this
// annotation is the only place the full name survives (HBEP-11, API, Labels).
const AnnotationModelDeployment = Group + "/model-deployment"

// AnnotationCatalogName is on a managed catalog entry's identity record: the entry's catalog name, in full
// (HBEP-9, the identity record of a managed catalog entry). It is no label: a catalog name may hold
// characters a label value refuses, as golden vector 03's "example-ü-😀-27b" does.
const AnnotationCatalogName = Group + "/catalog-name"

// IdentityRecordPrefix starts the name of an identity record, a ControllerRevision
// named id-<first 12 hex of the deployment ID> (HBEP-11).
const IdentityRecordPrefix = "id-"

// VerificationRecordPrefix starts the name of a verification record,
// ver-<instance UID>-<generation> (HBEP-7, Instance start).
const VerificationRecordPrefix = "ver-"

// CrashLoopHoldRecordPrefix begins a crash-loop hold record's name: crash-loop-hold-<failed Instance UID> (HBEP-7,
// The crash-loop hold).
const CrashLoopHoldRecordPrefix = "crash-loop-hold-"

// AnnotationLiftCrashLoopHold, on a ModelDeployment, is the operator's lift of a crash-loop hold: its value names a hold record
// of the held deployment ID. A value naming no unlifted record lifts nothing (HBEP-7, The crash-loop hold).
const AnnotationLiftCrashLoopHold = Group + "/lift-crash-loop-hold"

// AnnotationFairShareStep marks the Allocation of a fair-share cap's step, and the Instance of an early handover, with
// the Provider and the time (beta; HBEP-7, Fair yielding, The step mark). A step is in progress while a marked
// Allocation's job is still Running, deleted or not, and no other step is taken on that Provider meanwhile. A marked
// Allocation is never warm capacity. The lifecycle controller writes it before it drains or releases anything.
const AnnotationFairShareStep = Group + "/fair-share-step"

// AnnotationReopen, on a ModelDeployment, is the operator's named reopen of a recorded end: its value is the record's
// time exactly (status.ended.time, RFC 3339). A value naming no recorded end, or the end the last reopen cleared, does
// nothing; a recorded end with reason ServingWindow is final (beta; HBEP-7, The recorded end).
const AnnotationReopen = Group + "/reopen"

// AnnotationKeptAfterFailure marks an Allocation kept after a failure on a Provider with keepOnFailure: the failure's
// reason, the time of its first kept failure, and the UID of each failed Instance on it, the failed retries being the
// UIDs after the first. It is written before the failed Instance's end, and cleared when a retry becomes ready. The
// failed Instance carries it too, naming the Allocation, so it has no release requirement after the mark is cleared
// (beta; HBEP-7, Keep on failure, The mark).
const AnnotationKeptAfterFailure = Group + "/kept-after-failure"

// AnnotationCrashLoopHoldLifted, on a crash-loop hold record, marks it lifted, with the cause and the time: a ControllerRevision's data
// never changes (HBEP-11), so the lift is metadata. The lifecycle controller writes it (HBEP-7, The crash-loop hold).
const AnnotationCrashLoopHoldLifted = Group + "/crash-loop-hold-lifted"

// AccountingRecordPrefix starts the name of an accounting record,
// acct-<Allocation UID> (HBEP-8, Provider accounting).
const AccountingRecordPrefix = "acct-"
