package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/deploymentspec"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// Config is what the controller binary tells the lifecycle controller.
type Config struct {
	// CredentialsDir is the controller's credentials directory, mode 700
	// (docs/development.md, Runtime conventions).
	CredentialsDir string
	// FrontConfigured says whether a front address and dial-home mode are
	// configured. While it is false no Allocation is created, and every served
	// ModelDeployment is Degraded with reason FrontNotConfigured (HBEP-11,
	// Single-user host).
	FrontConfigured bool
	// HostDialed says the host-wide dial-home mode is host-dialed. Each batch
	// Provider's submit limit is then at most its host-dialed cap
	// (hostdialed.go, hostDialedCapOf; HBEP-6, Host-dialed mode, Capacity).
	HostDialed bool
	// RelayKeeper says the relay keeper holds the relays (beta): the cap is
	// then 2 whatever a profile's transport.loginHostBudget, since the keeper's
	// wire carries no budget (HBEP-4, open question 17, K2).
	RelayKeeper bool
	// LoginHostProviders returns M for a Provider, how many of the stack's
	// Providers use its login host, itself included, and false while its
	// controller has not said which host that is (hostdial.Hosts.OnHostOf). It
	// is read only when the Provider's profile sets transport.loginHostBudget;
	// while it is not known (and for nil) the Provider is planned with M = 1
	// (hostDialedCapOf).
	LoginHostProviders func(provider string) (m int, known bool)
	// AgentDigest returns the SHA-256, 64 lowercase hex, of the allocation
	// agent's build for a CPU architecture (HBEP-7, Provisioning).
	AgentDigest func(cpuArch string) (string, error)
	// InstanceRouter is the router every new Instance runs in front of its
	// worker, recorded in its launch.router at creation (beta, opt-in; #429):
	// "" is alpha, no router. A running Instance keeps what it was created
	// with.
	InstanceRouter v1alpha1.InstanceRouter

	// sharing is the test-only switch of HBEP-259's phase 1 placement (claims, the confirm, the joined mark, groups and
	// their sizing; placeshare.go). Unexported, so only this package's tests set it: production keeps PR A's
	// fail-closed refusal of every share (checkServed), and with the switch unset nothing of that placement runs. The
	// PR that turns sharing on removes the refusal and the switch together.
	sharing bool
}

// Reconciler is the lifecycle controller's reconcile loop, keyed per
// ModelDeployment (HBEP-7, Reconcile loop).
type Reconciler struct {
	// Client writes, and reads Providers and PlatformProfiles.
	Client client.Client
	// Reader reads the ModelDeployment, its Instances and Allocations and the
	// records: an uncached reader in production (doc.go).
	Reader      client.Reader
	Clock       Clock
	Backend     *Backend
	Checkpoints CheckpointSource
	Recorder    Recorder
	Config      Config

	memOnce sync.Once
	mem     *memory

	// narrowed remembers, per ModelDeployment, the hosting Providers whose partitions stopped fitting its host
	// share, so HostShareNarrowed is raised once each time one stops fitting (hostshare.go). It lives in memory: a
	// restarted controller raises it at most once more.
	narrowed narrowedSet

	// slotsOnce and slotTab: the per-Provider submit-slot locks and
	// expectations every worker shares (slots.go).
	slotsOnce sync.Once
	slotTab   *slotTable
	// hedgeFrozen, when set, says whether an executing Operation holds a hedge, so growHedges adds no member to it
	// (HBEP-7, Hedging (beta), Operations). Nil reads the pass's own Operations (frozenByOperation, ophedge.go): this field
	// is the seam tests set to pin growth on or off.
	hedgeFrozen func(hedgeGroup) bool
	// waitsBeforeOwnSubmit, when set, answers placement's open question instead of the default (false): see
	// pass.waitsBeforeOwnSubmit. Tests set it; the ruling that fixes the default sets it in the method instead.
	waitsBeforeOwnSubmit func() bool

	// groupLocks serialises a share group's placements across workers (placeshare.go, groupLock): one mutex per
	// group key, never removed.
	groupLocks groupLocks
}

func (r *Reconciler) memory() *memory {
	r.memOnce.Do(func() { r.mem = newMemory(r.Clock.Now().UTC().Truncate(time.Second)) })
	return r.mem
}

// degradedReason is one reason the ModelDeployment is degraded now.
type degradedReason struct{ reason, message string }

// pass is one reconcile of one ModelDeployment.
type pass struct {
	r   *Reconciler
	ctx context.Context
	// now is the pass's clock, read once, after observe has read the API and
	// before anything uses it (Reconcile). Every time the pass stamps is
	// p.now, so each is no earlier than any transition the pass saw.
	now time.Time
	key types.NamespacedName
	mem *memory

	// md is nil when the ModelDeployment is gone: its Instances and
	// Allocations are then shut down (HBEP-7, Release: deletion).
	md       *v1alpha1.ModelDeployment
	shutdown bool

	providers []*providerView
	pvByName  map[string]*providerView
	plan      servedPlan
	specErr   string
	ids       map[v1alpha1.AcceleratorClass]*classID
	// holds are the crash-loop holds that stand in this pass, each ID and class, the current IDs' and the others'
	// (hold.go): a second record on a held ID raises no second event.
	holds map[holdKey]bool
	// heldGroups keeps the unlifted holds the pass knows, by ID and class, for liftOnReady; liftErr is a lift at becoming
	// ready whose write failed, which fails the pass after step 6 (hold.go).
	heldGroups map[holdKey][]heldRecord
	liftErr    error
	// holdEnds are the failed Instances of the unlifted crash-loop hold records, each with its trigger: one not ended
	// yet had its end cut short, which resumeHoldEnd carries out.
	holdEnds map[types.UID]string
	// holdExempt are the Instances whose RestartLoop end this pass makes would not be one without the restarts their
	// co-tenants' crashes caused (signalCoTenantCrash): that end holds no deployment ID (HBEP-259, phase 1, Crashes are
	// correlated; cotenancy.go).
	holdExempt map[types.UID]bool
	// windowEndedNow: this pass recorded a serving window's end (recordEnd), so step 10 writes the window's block
	// from this pass's values once more before it freezes it (servingwindow.go, windowStatus).
	windowEndedNow bool
	// provenUnsaved says the pass's view of status.provenIDs holds a step-6 observation no status write has persisted
	// yet (noteReady; updateMDStatus clears it).
	provenUnsaved bool
	classList     []v1alpha1.AcceleratorClass

	allocs map[string]*v1alpha1.Allocation
	insts  []*v1alpha1.Instance
	// shares are the pass's Allocations that carry a share record (HBEP-259, phase 1), by name, each with the Instances
	// of every other deployment on it and those deployments; foreign are the shared Allocations another deployment
	// created that an Instance of this deployment is on (shares.go, loadShares). Both stay empty while no Allocation
	// carries a record, and every decision is then as before.
	shares  map[string]*shareView
	foreign map[string]*v1alpha1.Allocation
	// ops are the Operations that name this ModelDeployment, in the order they were created (operations.go). They are
	// read at the start of run, before step 6, so every Allocation delete of the pass sees which one an Executing
	// Operation committed (deleteAllocation, operationCause); opsLoaded says they were.
	ops       []*v1alpha1.Operation
	opsLoaded bool
	// opsHold: an Executing Operation's spec write failed this pass, so nothing is created or replaced until it lands
	// (opexec.go, applySpec).
	opsHold bool
	// commitUnknown: an Operation's commit write returned an error and the Operation could not be read again, so whether it
	// landed is not known: no other Operation commits in this pass (afterCommitError).
	commitUnknown bool
	// opAllocs caches the Allocations an Operation's committed targets name, by UID, nil for one that is gone
	// (opexec.go, committedAllocation).
	opAllocs map[types.UID]*v1alpha1.Allocation
	// stale marks Instances an earlier ModelDeployment of this name owned.
	stale map[types.UID]bool
	// deferred: a placement waits for a warm Allocation's agent to register
	// again after the controller's restart; it is not a missing Provider.
	deferred bool

	degraded []degradedReason
	// sizingRefused collects the Providers that refused the spec's size, by
	// name, with the refusal.
	sizingRefused map[string]string
	// shareRefusals are the namespace's share refusal records, read for a deployment that places as a share group's
	// member (loadShareRefusals; sharefit.go), and by any pass where it finds a device that overflowed (recordOverflow):
	// shareRefusalsRead says they were read. Records the pass writes are added to them.
	shareRefusals     []shareRefusal
	shareRefusalsRead bool
	// placingGroup is the share group whose lock this pass's placement holds (provisionWith), nil outside it: a joint
	// replacement's create request claims room for its members only within it (jointClaims).
	placingGroup *shareGroup
	// hostShareRefused names the Providers of sizingRefused that refused only the deployment's host share
	// (hostshare.go): an unsupported spec only when no allowed Provider's partition fits it (noProvider).
	hostShareRefused map[string]bool
	// noSlot collects the Providers that had no free submit slot, by name,
	// naming each one's count and limit (SubmitLimitReached).
	noSlot map[string]string
	// submitted lists, in order, the Providers on which provisionWith made a NEW Allocation this pass (a submission,
	// never a placement on a warm Allocation). capacity() reads what its missing-primary loop appended, to give each
	// such Provider its extra (extra.go).
	submitted []string
	// overlaps memoizes the no-overlap decision per primary (nooverlap.go).
	overlaps map[types.UID]overlapCheck
	// overlapErrs collects the failed no-overlap checks of the replacement
	// rules (overlapOrDefer); run returns them at the end of the pass.
	overlapErrs []error
	next        time.Time
}

// at asks for the next pass no later than t.
func (p *pass) at(t time.Time) {
	if t.After(p.now) && (p.next.IsZero() || t.Before(p.next)) {
		p.next = t
	}
}

func (p *pass) degrade(reason, format string, a ...any) {
	p.degraded = append(p.degraded, degradedReason{reason: reason, message: fmt.Sprintf(format, a...)})
}

// Reconcile runs one pass (HBEP-7, Reconcile loop). Every step re-reads what it
// acts on and is idempotent.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	p := &pass{r: r, ctx: ctx, key: req.NamespacedName, mem: r.memory()}
	var md v1alpha1.ModelDeployment
	err := r.Reader.Get(ctx, req.NamespacedName, &md)
	switch {
	case apierrors.IsNotFound(err):
	case err != nil:
		return ctrl.Result{}, fmt.Errorf("get ModelDeployment %s: %w", req.NamespacedName, err)
	default:
		p.md = &md
	}
	// The ModelDeployment's owner-hash label (owner.go). Its failure does not hold back the pass, which would stop
	// provisioning for a label; it joins the pass's error below, so the key is retried with backoff.
	labelErr := p.syncOwnerLabel()
	if err := p.observe(); err != nil {
		return ctrl.Result{}, err
	}
	// The pass's clock is read here, after the reads, never before them. A
	// writer of another component (the path-state writer's TunnelConnected, in
	// this process and on this clock) can land between a clock read at the
	// pass's start and the list that sees it, and a time stamped from the early
	// read is then earlier than a transition it depends on: an Instance ready
	// before its tunnel connected, which HBEP-7 rules out (Instance start and
	// ready; issue #263). A read after observe is no earlier than any
	// transition observe returned, so every stamp of the pass, the ready time,
	// Healthy's transition, the class's start-to-ready time and the status
	// times, follows what the pass saw. Nothing before this line reads p.now.
	p.now = r.Clock.Now().UTC().Truncate(time.Second)
	if err := errors.Join(p.run(), labelErr); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.sweepSecrets(ctx); err != nil {
		return ctrl.Result{}, err
	}
	if p.md == nil && len(p.insts) == 0 && len(p.allocs) == 0 && !p.opsNamingKey() {
		return ctrl.Result{}, nil // a deleted deployment with nothing left, and no unfinished Operation that names it: no more passes
	}
	wait := maxRequeue
	if !p.next.IsZero() {
		wait = min(maxRequeue, max(time.Second, p.next.Sub(p.now)))
	}
	return ctrl.Result{RequeueAfter: wait}, nil
}

// shutsDown reports whether the pass shuts the deployment down: it is gone, has a managed source, is being deleted, asks
// for no Instance, or has reached its end time (HBEP-7, Release). The Operations step asks it again after it writes the
// spec (applySpec), so a Scale to zero and an End take effect in the pass that commits them.
func (p *pass) shutsDown() bool {
	down, _ := deploymentspec.ShutsDown(p.md, p.now)
	return down
}

func (p *pass) run() error {
	// The recorded end first, before anything acts (HBEP-7, The recorded end): a pending named reopen, then the end
	// itself once spec.endTime has passed, in a status write of its own. A write that fails acts on nothing.
	if err := p.recordEnd(); err != nil {
		return err
	}
	md := p.md
	p.forgetNarrowedIfUnjudged()
	p.shutdown = p.shutsDown()
	if md != nil && md.Spec.EndTime != nil {
		p.at(md.Spec.EndTime.Time)
	}
	// The Operations are read before step 6: its deletes of an Allocation, and the shutdown's, must know which
	// Allocations an Executing Operation committed to release. A failed read fails the pass, as a failed read of the
	// Allocations does (observe): a pass that went on with no Operations would let step 7 make its own selection
	// beside an Executing Scale, and release a committed Allocation with another cause.
	if err := p.loadOperations(); err != nil {
		return err
	}
	if md != nil && md.Spec.Source.Served != nil {
		if err := p.prepareServed(); err != nil {
			return err
		}
		// A windowed deployment's end is asked again once the Providers are read: its latest reachable end is the
		// serving Instance's drain start, read live here, so a lease drain that ends the window records the end before
		// the drain and before step 7 (HBEP-7, The one-off serving window).
		if windowed(p.md) && p.md.Status.Ended == nil {
			if err := p.recordEnd(); err != nil {
				return err
			}
			p.shutdown = p.shutsDown()
		}
		// The proven IDs, from what the pass observed, before any Instance is acted on (HBEP-7, The crash-loop hold,
		// Triggers; proven.go). A failed write fails the pass.
		if err := p.reconcileProofs(); err != nil {
			return err
		}
	} else if err := p.loadReferencedProviders(); err != nil {
		return err
	}
	// An Instance's failure does not hold back the rest of the pass; it is
	// returned at the end, so the key is retried with backoff.
	instErr := p.instances()
	// A hold that an Instance becoming ready in step 6 lifted, but whose lift write failed, fails the pass here, before
	// anything may drain that Instance (hold.go, liftOnReady).
	if p.liftErr != nil {
		return errors.Join(instErr, p.liftErr)
	}
	// In beta, keep on failure's mark is cleared once an Instance on the kept Allocation is ready, whether or not
	// becomeReady's own clear landed, and once its Provider no longer sets keepOnFailure (keep.go).
	instErr = errors.Join(instErr, p.clearKeptMarks())
	// A peer whose candidate will no longer be ready is not outranked after all (step 6; rank.go).
	instErr = errors.Join(instErr, p.clearStaleMarks())
	// In beta, a hedge whose member became ready is resolved in the same pass (HBEP-7, Reconcile loop, step 6):
	// before step 7 counts it, so its losers are out before anything is planned.
	instErr = errors.Join(instErr, p.resolveHedges())
	// Behind the test-only switch, the claims no longer usable go from the share records the pass read (HBEP-259, phase
	// 1, The share record: An entry goes; placeshare.go). Nothing without the switch.
	instErr = errors.Join(instErr, p.cleanRecords())
	if err := p.clearDialHome(); err != nil {
		return errors.Join(instErr, err)
	}
	// The Operations step (HBEP-7, Reconcile loop; HBEP-10): Operations that name this ModelDeployment are planned,
	// a confirmed one's approvals counted, and an approved one checked for staleness, committed and executed. It runs
	// before step 7, and whether or not the deployment exists. Its failure does not hold back the rest of the pass.
	instErr = errors.Join(instErr, p.operations())
	// An Operation may have written the spec and set p.md: a Scale to zero, an End, a delete (opexec.go, applySpec).
	// The rest of the pass works from what it wrote, never from the object read at the start, and a spec that could
	// not be written holds back every creation of this pass. An End's write records the end before it acts (writeSpec).
	md = p.md
	if md != nil && md.Spec.Source.Served != nil && !p.shutdown && !p.opsHold && !p.creationHeld() {
		if err := p.capacity(); err != nil {
			return errors.Join(instErr, err)
		}
		if err := p.replacements(); err != nil {
			return errors.Join(instErr, err, errors.Join(p.overlapErrs...))
		}
		// A hedge with no winner gets its next member when the hedge rule says (step 8, in beta; hedge_grow.go).
		// Its failure joins the pass's error, so retention and the status write still run.
		instErr = errors.Join(instErr, p.growHedges())
		// A failed no-overlap check waits for the next pass without holding
		// back retention and the status write.
		instErr = errors.Join(instErr, errors.Join(p.overlapErrs...))
	}
	// In beta, a Provider's fair-share cap (HBEP-7, Fair yielding): after placement, a shutdown or held pass included, and
	// before retention, which releases the Allocation it marks. Its failure does not hold back retention or the status.
	instErr = errors.Join(instErr, p.fairShare())
	if err := p.retention(); err != nil {
		return errors.Join(instErr, err)
	}
	if md == nil {
		return instErr
	}
	var statusErr error
	if md.Spec.Source.Managed != nil {
		statusErr = p.writeManagedStatus()
	} else {
		statusErr = p.writeStatus()
	}
	// The kept-warm finalizer last: the deployment may be gone after it (HBEP-10, The report, as amended by #698).
	return errors.Join(instErr, statusErr, p.releaseKeptWarmFinalizer())
}

// observe lists the ModelDeployment's Allocations (by its model-deployment
// label, then spec.modelDeploymentRef) and Instances (by owner, or by label
// once the ModelDeployment is gone) (HBEP-7, Reconcile loop, step 3).
func (p *pass) observe() error {
	sel := client.MatchingLabels{v1alpha1.LabelModelDeployment: v1alpha1.LabelValue(p.key.Name)}
	var al v1alpha1.AllocationList
	if err := p.r.Reader.List(p.ctx, &al, client.InNamespace(p.key.Namespace), sel); err != nil {
		return fmt.Errorf("list Allocations: %w", err)
	}
	p.allocs = map[string]*v1alpha1.Allocation{}
	for i := range al.Items {
		a := &al.Items[i]
		if a.Spec.ModelDeploymentRef != nil && a.Spec.ModelDeploymentRef.Name == p.key.Name {
			p.allocs[a.Name] = a
		}
	}
	var il v1alpha1.InstanceList
	if err := p.r.Reader.List(p.ctx, &il, client.InNamespace(p.key.Namespace), sel); err != nil {
		return fmt.Errorf("list Instances: %w", err)
	}
	p.stale = map[types.UID]bool{}
	for i := range il.Items {
		in := &il.Items[i]
		owned, stale := ownedBy(in, p.key.Name, p.md)
		if owned {
			p.insts = append(p.insts, in)
		}
		if stale {
			// An earlier ModelDeployment of the same name owned it: it is
			// drained and ended for clean-up only, and never counts for this
			// one (capacity, status, start-to-ready, failure streak).
			p.insts = append(p.insts, in)
			p.stale[in.UID] = true
		}
	}
	sort.Slice(p.insts, func(i, j int) bool {
		a, b := p.insts[i], p.insts[j]
		if !a.CreationTimestamp.Equal(&b.CreationTimestamp) {
			return a.CreationTimestamp.Before(&b.CreationTimestamp)
		}
		return a.Name < b.Name
	})
	// What the share records need, read only for a record (shares.go).
	if err := p.loadShares(); err != nil {
		return err
	}
	// The share refusals, read only for a member of a share group behind the switch (sharefit.go).
	return p.loadShareRefusals()
}

// ownedBy reports whether the Instance belongs to the ModelDeployment: its
// controller owner reference names it, and its UID while it exists. stale is
// true for one a deleted ModelDeployment of the same name owned, which a
// recreated one must still drain and end (review of PR 88).
func ownedBy(in *v1alpha1.Instance, name string, md *v1alpha1.ModelDeployment) (owned, stale bool) {
	for _, o := range in.OwnerReferences {
		if o.Controller != nil && *o.Controller && o.Kind == "ModelDeployment" && o.Name == name {
			if md == nil || o.UID == md.UID {
				return true, false
			}
			return false, true
		}
	}
	return false, false
}

// referencedProviders returns the Providers the deployment's Instances and
// Allocations name.
func (p *pass) referencedProviders() []string {
	var out []string
	for _, in := range p.insts {
		out = append(out, in.Labels[v1alpha1.LabelProvider])
	}
	for _, a := range p.allocs {
		out = append(out, a.Labels[v1alpha1.LabelProvider])
		if ref := a.Spec.ProviderConfigReference; ref != nil && ref.Name != "" {
			out = append(out, ref.Name) // the fair-share cap matches Allocations by it (fairshare.go)
		}
	}
	return out
}

// loadReferencedProviders reads, for a deleted or managed-source deployment,
// the Providers and profiles its remaining objects name: their drain windows
// and maxIdle still apply (review of PR 88). None of them takes anything new.
func (p *pass) loadReferencedProviders() error {
	extra := p.referencedProviders()
	p.pvByName = map[string]*providerView{}
	if len(extra) == 0 {
		return nil
	}
	pvs, err := p.r.loadProviders(p.ctx, &v1alpha1.ModelDeployment{}, extra)
	if err != nil {
		return err
	}
	for _, pv := range pvs {
		p.pvByName[pv.name] = pv
	}
	return nil
}

// prepareServed reads the Providers, checks the spec and computes the current
// IDs (HBEP-7, Reconcile loop, steps 1 and 2).
func (p *pass) prepareServed() error {
	pvs, err := p.r.loadProviders(p.ctx, p.md, p.referencedProviders())
	if err != nil {
		return err
	}
	p.pvByName = map[string]*providerView{}
	for _, pv := range pvs {
		p.pvByName[pv.name] = pv
		if pv.managed || pv.extra {
			continue // a served deployment ignores managed Providers (HBEP-7, step 1)
		}
		p.providers = append(p.providers, pv)
		if pv.problem != "" {
			p.degrade(v1alpha1.ReasonProviderUnavailable, "%s", pv.problem)
		}
	}
	plan, err := checkServedFor(p.md, p.r.Config.sharing)
	// Several workers always run behind a router, which the controller stages and starts only under
	// --instance-router envoy: without it they are refused, not started without one (HBEP-7, Several
	// workers; the science agent's ruling on #439, Q7). With the flag every new Instance gets the router.
	if err == nil && plan.workers > 1 && p.r.Config.InstanceRouter != v1alpha1.InstanceRouterEnvoy {
		err = refuse("workersPerInstance %d needs the lifecycle controller's --instance-router envoy: several workers run behind a router, and this controller runs without one (HBEP-7, Several workers)", plan.workers)
	}
	var u *unsupported
	switch {
	case errors.As(err, &u):
		p.specErr = u.msg
		p.degrade(v1alpha1.ReasonSpecUnsupported, "%s", u.msg)
	case err != nil:
		return err
	default:
		p.plan = plan
	}
	if !p.shutdown {
		p.checkTimeLimits()
	}
	p.judgeHostShare()
	if !p.r.Config.FrontConfigured {
		p.degrade(v1alpha1.ReasonFrontNotConfigured, "no front address and dial-home mode are configured, so no Allocation is submitted (HBEP-11, Single-user host); record one with hpcburst up --front-mode and --front-addr")
	}
	p.classList = classes(p.providers)
	p.ids = map[v1alpha1.AcceleratorClass]*classID{}
	if p.specErr != "" || len(p.classList) == 0 {
		// The crash-loop holds are read even so: a hold that stands is known to a later failure, and the lifts that
		// need no current ID (an Instance of the ID ready, the operator's annotation) still run (hold.go).
		return p.applyHolds()
	}
	ids, err := p.r.currentIDs(p.ctx, p.md, p.classList)
	if err != nil {
		return err
	}
	for _, cid := range ids {
		c := cid
		p.ids[c.class] = &c
		if c.problem != "" {
			if !c.retryAt.IsZero() {
				p.at(c.retryAt)
			}
			if c.transient {
				continue // a transient Hub failure sets no reason; it is retried (HBEP-3)
			}
			p.degrade(v1alpha1.ReasonIdentityUnresolved, "class %s/%s has no current deployment ID: %s", c.class.GPUModel, c.class.CPUArch, c.problem)
			continue
		}
		blocked, lifts, err := p.r.classBlocked(p.ctx, p.md, c.id, resolveShapes(p.md))
		if err != nil {
			return err
		}
		if blocked != "" {
			p.ids[c.class].blocked = blocked
			p.degrade(v1alpha1.ReasonVerificationFailed, "provisioning in class %s/%s is stopped until %s: %s", c.class.GPUModel, c.class.CPUArch, lifts, blocked)
		}
	}
	// The crash-loop holds are read once the classes' current IDs are known (hold.go).
	return p.applyHolds()
}

// pvOf returns the view of an object's Provider, by its provider label; nil
// when the Provider is not (or no longer) allowed.
func (p *pass) pvOf(labels map[string]string) *providerView {
	if p.pvByName == nil {
		return nil
	}
	return p.pvByName[labels[v1alpha1.LabelProvider]]
}

// liveOn returns the Instances that are not ended on an Allocation: on it as onNamed binds them, so a joined Instance
// of an earlier Allocation of the same name isn't one of them (HBEP-259, phase 1, The joined mark).
func (p *pass) liveOn(alloc string) []*v1alpha1.Instance {
	var out []*v1alpha1.Instance
	for _, in := range p.insts {
		if p.onNamed(in, alloc) && !ended(in) {
			out = append(out, in)
		}
	}
	return out
}

func ended(in *v1alpha1.Instance) bool { return in.Status.Phase == v1alpha1.InstanceEnded }

// agentGrace is how long after its own start the controller waits before it
// judges a registration missing: every agent registers again within one poll
// and one report interval (agentapi's doc, registration is soft state).
const agentGrace = agentapi.LongPollTimeout + agentapi.ReportInterval
