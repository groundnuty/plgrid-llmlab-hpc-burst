package lifecycle

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// Per-user submit limits, with slots reserved atomically (HBEP-7, Provisioning,
// Per-user limits; science-agent decision, 1 Nov 2026, from PR #151's review).
//
// The controller plans per Provider within the submit limit of the QOS its
// Allocations run under (maxSubmitPerUser of the QOS limits that apply,
// v1alpha1.EffectiveQOSLimits). It counts every Allocation of that Provider, of
// every ModelDeployment in every namespace: from its creation until its phase
// is Ended with its job no longer completing, or its deletion completes, so
// Submitting, SubmissionUnknown, held, pending, running, Failed, Lost, Refused,
// completing and deleting ones all count.
//
// Before it creates an Allocation, a worker reserves a slot under the
// Provider's lock, which every worker takes. The count it checks is the listed
// Allocations of the Provider that have not ended, or whose job is still
// completing, plus this controller's
// creations that the list does not show yet: Kubernetes' expectations pattern
// (ExpectCreations raises, CreationObserved lowers, ExpectationsTimeout of
// 5 min expires; pkg/controller/controller_utils.go at v1.35.0, lines 72,
// 127-169 and 236-266), keyed by the Allocation's namespace and name as
// UIDTrackingControllerExpectations keys deletions, since the name is chosen
// before the create. A creation that fails gives its slot back; one that the
// list shows is counted once, as listed. An Allocation deleted before any list
// showed it keeps its expectation until the expiry, which over-counts for at
// most 5 min and never under-counts.
//
// The Instance is the durable intent and is created before its Allocation
// (provision.go), so the slot is reserved before the Instance, under the name
// the Instance will hold. A pass cut short between the two is finished by
// ensureAllocation, which reserves under the same name: a name already
// reserved or listed counts once, so the second reservation is free.
//
// With one active replica no two workers create past the limit. Across a
// leader hand-over each replica has its own expectations, and a Lease does not
// fence (HBEP-11), so one extra creation can race: Slurm's own limit then
// refuses it (SubmitLimitReached) or the GPU cap makes it pend.
//
// The count also holds the slots reserved for handovers (slots_reserved.go;
// HBEP-7, A serving primary's replacement slot is reserved; issue #598), worked
// out under the same lock from the same moment's reads.

// expectationsTimeout is ExpectationsTimeout of Kubernetes' controller_utils.go
// (v1.35.0, line 72): an expectation not observed within it lapses.
const expectationsTimeout = 5 * time.Minute

// listTimeout is how long the reads under a Provider's lock may take, all of
// them together: the Allocations' List and the reserved slots' reads.
const listTimeout = 30 * time.Second

// slotTable holds the per-Provider locks and the expectations.
//
// Lock order (internal/lifecycle): a Provider's lock (slotLock) is taken with
// no other lock of this package held, and only one Provider's lock at a time.
// While it is held, slotTable.mu may be taken, as a leaf, to read or change the
// expectations and the lock map; nothing else of this package (memory.mu,
// Backend.mu, the identity cache, the Hub cache, the metrics views, the
// secrets sweep) is taken while either is held, and neither is taken while one
// of those is held. The Provider's lock is held across the count's reads from
// the API and no other call, in THIS order (#751's delta review): ONE snapshot
// (slot_snapshot.go), the Allocations of every namespace FIRST and, for a
// Provider with a submit limit, the Instances of every namespace SECOND, each
// listed once; then one Get of the ModelDeployment of each deployment with an
// Instance on the Provider (reservedOn); then, for an extra, the Provider and its
// PlatformProfile (its sizing) and the headroom's Providers and
// ModelDeployments. EVERY view is derived from the snapshot and none has a list
// of its own: the Provider's Allocations and Instances (by label), the
// deployments' views the selection reads (deploymentViews, #616 PR 4), the
// headroom's per-deployment Instances and Allocations, and the extra's unit set.
// An Allocation the snapshot shows has its Instance in it, and an Instance it
// shows without an Allocation is in flight. All reads share one context bounded by
// listTimeout. An extra's reservation (slotAsk.deployment) makes the same reads on a
// Provider with no submit limit too, since its caps check counts every handing-over primary's future replacement
// (#725). slotTable.mu is never held across any of them. The handovers an extra must leave room for, of every
// deployment, its own included (its slot check and its caps check), are one unit set read under the lock from those
// same reads, with no read of its own (extra_units.go, extraUnits; reservedAndReadsFrom).
//
// In beta, a Provider's fair-share cap (fairshare.go; HBEP-7, Fair yielding) takes the same lock, with no other lock of
// this package held, only for a Provider whose cap is in force by its status, and reads in this order, under one context
// bounded by listTimeout: ONE snapshot (readSlotSnapshot: the Allocations of every namespace FIRST, the Instances SECOND),
// then one Get of each ModelDeployment an Allocation on the Provider names, then one List of the Operations of every
// namespace. Its decision is a pure function of those reads, so every pass that takes the lock picks the same step. The
// step's owner then writes the step mark under the lock (an Update of the step's Allocation and, for an early handover,
// of its Instance), so the next pass to take the lock reads it in its snapshot; the drain or the release itself is made
// after the lock is let go.
//
// The extra's admission headroom (extra.go, headroomOf; #616 PR 4) adds reads under the same lock, by slotAsk.headroom,
// for an extra's reservation alone, made after the snapshot: one List of the Providers and one of the ModelDeployments of
// every namespace, through the uncached Reader, and, for each other deployment that allows the Provider, its Instances and
// Allocations from the snapshot (no list), none under
// slotTable.mu. The count's reads and the headroom's share ONE deadline, listTimeout from the lock's acquisition. They take
// no lock of this package and write nothing, so the order above holds.
//
// A primary placed on a warm Allocation creates no Allocation to reserve, yet the Instance it makes reserves a handover
// slot and ends its deployment's missing primary: so placeOnWarm (provision.go) creates it under this same lock, with one
// API write and no other lock of this package, and a count and a headroom read in one reservation never straddle it. The
// Allocation's idle anchor is cleared after the lock is released: it changes neither.
type slotTable struct {
	// listTimeout bounds the List call made under a Provider's lock, so one
	// hung API call cannot hold every worker that reserves on that Provider.
	listTimeout time.Duration
	mu          sync.Mutex
	// locks holds one lock per Provider name, created on first use.
	locks map[string]*sync.Mutex
	// expect holds, per Provider, the Allocations (namespace/name) this
	// controller reserved a slot for and its list has not shown yet, with
	// when each was raised.
	expect map[string]map[string]time.Time
	// params holds, beside expect, the size of each expected Allocation whose
	// reservation checked the Provider's per-user caps (slotAsk.params), so a
	// later check counts it before the list shows it. It is cleared wherever
	// expect is (observe, release).
	params map[string]map[string]v1alpha1.BatchParameters
	// gpus holds, beside expect, the GPU count of each expected Allocation whose reservation counted per QOS
	// (slotAsk.gpus), so a later per-QOS count knows which QOS it runs under before the list shows it
	// (qosscope.go). It is cleared wherever expect is. A Provider with no qosByGpus never writes it.
	gpus map[string]map[string]int32
}

func newSlotTable() *slotTable {
	return &slotTable{listTimeout: listTimeout, locks: map[string]*sync.Mutex{}, expect: map[string]map[string]time.Time{},
		params: map[string]map[string]v1alpha1.BatchParameters{}, gpus: map[string]map[string]int32{}}
}

func (t *slotTable) slotLock(provider string) *sync.Mutex {
	t.mu.Lock()
	defer t.mu.Unlock()
	l, ok := t.locks[provider]
	if !ok {
		l = &sync.Mutex{}
		t.locks[provider] = l
	}
	return l
}

// slotCount is a Provider's count against its submit limit at one moment.
type slotCount struct {
	// listed are the Allocations of the Provider the list shows that have not
	// ended, by namespace/name.
	listed map[string]bool
	// expected are the reserved creations the list does not show yet.
	expected int
}

func (c slotCount) total() int { return len(c.listed) + c.expected }

// holds reports whether the Allocation already holds a slot: listed, or
// reserved and not yet listed.
func (t *slotTable) holds(provider, key string, c slotCount) bool {
	_, ok := t.expect[provider][key]
	return c.listed[key] || ok
}

// observe lowers the expectations the list shows (CreationObserved), whatever
// their phase, and those older than expectationsTimeout, and returns the
// count. seen holds every listed Allocation of the Provider, ended or not.
// The caller holds t.mu.
func (t *slotTable) observe(provider string, seen, listed map[string]bool, now time.Time) slotCount {
	exp := t.expect[provider]
	for k, raised := range exp {
		if seen[k] || now.Sub(raised) >= expectationsTimeout {
			delete(exp, k)
			delete(t.params[provider], k)
			delete(t.gpus[provider], k)
		}
	}
	return slotCount{listed: listed, expected: len(exp)}
}

// reserve reserves a slot on the Provider for the Allocation key
// (namespace/name) under the limit: it returns true when the Allocation
// already holds one or a slot is free, and then counts it until the list shows
// it or the reservation is released. With no limit it reserves nothing and
// returns true. count is the Provider's count before this reservation. It
// reserves with no profile and no takers, so only no-overlap successors'
// reserved slots are counted (slotAsk).
//
// now is read once the lock is held and the list is back, and that one time
// both expires the old expectations and stamps the new one. A time taken when
// the pass began could be more than expectationsTimeout old by then (a slow
// identity resolution or Hub call before the reservation), and a reservation
// stamped with it would lapse at once: another worker could then take the same
// slot before this one's Allocation is created (review of PR 171, Astra B1).
func (t *slotTable) reserve(ctx context.Context, r client.Reader, provider, key string, limit *int32, now func() time.Time) (ok bool, count int, err error) {
	a, err := t.reserveAsk(ctx, r, slotAsk{provider: provider, key: key, limit: limit}, now)
	return a.ok, a.count, err
}

// slotAsk is a reservation's question about one Provider.
type slotAsk struct {
	provider string
	// key is the Allocation (namespace/name) to reserve a slot for.
	key string
	// holder, when set, is an Allocation (namespace/name) the answer reports on:
	// whether it still holds its slot on the Provider, from the very list the
	// count is made from (slotAnswer.holds).
	holder string
	// takers are the Allocations (namespace/name) whose reserved slots the new
	// one takes: its predecessor's, and those of the predecessors before it. A
	// replacement takes its predecessor's reserved slot (HBEP-7).
	takers []string
	limit  *int32
	// profile is the Provider's, for the drain starts of the reserved slots'
	// primaries (reservedOn); with none, no primary's slot is reserved.
	profile *v1alpha1.PlatformProfileSpec
	// params, when set, is the new Allocation's size: the reservation then also
	// checks the Provider's per-user caps (caps) for it beside our Allocations
	// there (capsFit), and refuses it when they would be exceeded. A hedge's
	// member asks it (HBEP-7, Hedging (beta), Which Provider is next).
	params *v1alpha1.BatchParameters
	caps   v1alpha1.QOSLimits
	// alsoLeave is how many slots the reservation leaves free beside the new Allocation: the extra's admission headroom
	// (headroom below) and, for an extra, one for each unit of its unit set whose slot is not reserved yet (extraUnits). The
	// reservation then succeeds only when listed + expected + reserved + alsoLeave + 1 is within the limit. Zero for every
	// other ask.
	alsoLeave int
	// deployment, when set, marks an extra's reservation and names the asking deployment (namespace/name): the reservation
	// reads, beside the reserved slots, the unit set of the handovers it must leave room for (extraUnits), for its slot check
	// (alsoLeave) and its per-user caps check (the units' sizes). unitExclude is the asking Instance, left out of the set, and
	// unitSizing reads the Provider under the lock and returns how the unit set sizes an Allocation on it (extraAsk.sizing).
	deployment  string
	unitExclude types.UID
	unitSizing  func(context.Context) (unitSizing, error)
	// headroom, when set (an extra's reservation), is called under the Provider's lock, before the count is decided,
	// and returns how many more slots the reservation leaves free: the admission headroom H of the extra's checks
	// (HBEP-7, Over-allocation and qualification (beta), Its checks), one for each missing primary of the other
	// deployments that the Provider allows, and 0 when there are none. It reads the other deployments' Instances and
	// Allocations from the reservation's snapshot, which the context carries (withSlotSnapshot), its Providers and
	// ModelDeployments through the uncached Reader, and adds to alsoLeave.
	headroom func(ctx context.Context) (int, error)
	// scope, when set (a Provider whose partition sets qosByGpus; qosscope.go), counts the per-user limits that
	// belong to the QOS the new Allocation runs under over that QOS's Allocations only: limit and caps stay the
	// Provider-wide ones, the partition QOS's and the host-dialed ceiling. gpus is the new Allocation's GPU count.
	// qosAlsoLeave and qosHeadroom are alsoLeave and headroom counted over that QOS alone. All are zero for a
	// Provider without qosByGpus, whose limits are counted as they always were.
	// size, when set, is the new Allocation's size, recorded with its expectation whether or not params asks for the caps
	// check: a primary's reservation carries it too, so a hedge member or an extra that asks before the primary's
	// Allocation is listed counts it against the caps (review of #756, Astra 3; the race was in alpha too).
	size         *v1alpha1.BatchParameters
	scope        *qosScope
	gpus         int32
	qosAlsoLeave int
	qosHeadroom  func(ctx context.Context) (int, error)
}

// slotAnswer is a reservation's answer.
type slotAnswer struct {
	ok bool
	// count is the Provider's count before this reservation: the Allocations
	// that hold a slot, the expectations and the reserved slots counted.
	count int
	// reserved is how many of count are reserved slots, and reservedBy the
	// deployments (namespace/name) whose handovers hold them.
	reserved   int
	reservedBy []string
	// holds is whether slotAsk.holder still holds its slot: its phase is not
	// Ended, its deletion has not completed, and its spec.providerConfigRef
	// names the Provider, as listProviderAllocations reads every Allocation. The
	// queued-successor mark is judged from this answer, so the mark and the
	// reservation agree about the primary even if its Allocation ends between
	// the pass's first observation and the reservation (PR 214 review, Astra
	// B1), and about which Provider it is on (B2).
	holds bool
	// capsWhy, when the reservation was refused for the per-user caps
	// (slotAsk.params), says which and by how much.
	capsWhy string
	// scoped, when the reservation was refused for the submit limit of the asking Allocation's own QOS
	// (slotAsk.scope), says so: count and reserved are then those of that QOS alone.
	scoped bool
}

// reserveAsk reserves a slot as reserve does, counting the reserved slots the
// question's profile and takers leave (counted), and reports on its holder.
// With no limit and no holder nothing is read.
func (t *slotTable) reserveAsk(ctx context.Context, r client.Reader, q slotAsk, now func() time.Time) (slotAnswer, error) {
	qLimit := q.scope.submitLimit()
	if q.limit == nil && qLimit == nil && q.holder == "" && q.params == nil {
		if q.size != nil {
			// Nothing is counted here, but the size is still recorded, so a hedge member or an extra that asks before this
			// Allocation is listed counts it against the caps (capsFit).
			l := t.slotLock(q.provider)
			l.Lock()
			defer l.Unlock()
			t.noteSize(q, now())
		}
		return slotAnswer{ok: true}, nil
	}
	l := t.slotLock(q.provider)
	l.Lock()
	defer l.Unlock()
	// ONE deadline for every read made under the lock, the count's and the headroom's: a long count leaves the headroom
	// what remains of listTimeout, so no primary of this Provider waits for two timeouts.
	sctx, cancel := context.WithTimeout(ctx, t.listTimeout)
	defer cancel()
	rd, err := t.readBounded(sctx, r, q.provider, q.limit != nil || qLimit != nil || q.deployment != "", q.profile)
	if err != nil {
		return slotAnswer{}, err
	}
	holds := q.holder != "" && rd.listed[q.holder]
	if q.limit == nil && qLimit == nil && q.params == nil {
		if q.size != nil {
			t.noteSize(q, now())
		}
		return slotAnswer{ok: true, holds: holds}, nil
	}
	// Read once the lock is held and the count's reads are back, as the reservation always did, and BEFORE the headroom's:
	// the expectations expire against the moment the Allocations were listed, so an Allocation created during a long
	// headroom scan is still counted by its expectation, which the scan's own time cannot lapse.
	at := now()
	// The Provider's sizing, read here under the lock, after the snapshot and before the table's own mutex is taken (nothing is
	// read under slotTable.mu): the unit set is sized from it, never from the pass's earlier read of the Provider.
	var us unitSizing
	if q.deployment != "" && q.unitSizing != nil {
		if us, err = q.unitSizing(sctx); err != nil {
			return slotAnswer{}, err
		}
	}
	hctx := withSlotSnapshot(sctx, rd.snap) // the headroom's reads of the deployments come from the snapshot
	if q.headroom != nil && q.limit != nil {
		h, err := q.headroom(hctx)
		if err != nil {
			return slotAnswer{}, err
		}
		q.alsoLeave += h
	}
	if q.qosHeadroom != nil && qLimit != nil {
		h, err := q.qosHeadroom(hctx)
		if err != nil {
			return slotAnswer{}, err
		}
		q.qosAlsoLeave += h
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	c := t.observe(q.provider, rd.seen, rd.listed, at)
	if t.holds(q.provider, q.key, c) {
		return slotAnswer{ok: true, count: c.total(), holds: holds}, nil
	}
	// An extra's unit set (extraUnits): the slot of each unit not reserved yet is left free, and each unit's size is counted
	// by the caps check as if already expected, but for a replacement's own Allocation that an expectation already sizes.
	var future, futureQ []v1alpha1.BatchParameters
	if q.deployment != "" {
		units := extraUnits(rd.handovers, unitAsk{deployment: q.deployment, exclude: q.unitExclude, unitSizing: us})
		sized := func(key string) bool { _, ok := t.params[q.provider][key]; return ok }
		var leave int
		leave, future = unitTerms(units, sized, nil)
		q.alsoLeave += leave
		if q.scope != nil {
			// Where the partition sets qosByGpus each unit is charged to the QOS its GPU count submits under: the extra's own
			// QOS counts the SAME units, filtered (qosScope.under counts an unknown count, never missing it). Without a
			// scope there are no per-QOS terms.
			var leaveQ int
			leaveQ, futureQ = unitTerms(units, sized, func(u extraUnit) bool { return q.scope.under(u.gpus) })
			q.qosAlsoLeave += leaveQ
		}
	}
	if q.params != nil {
		if ok, why := capsFit(q.provider, q.caps, rd, t.params[q.provider], future, *q.params, nil); !ok {
			return slotAnswer{count: c.total(), holds: holds, capsWhy: why}, nil
		}
		// The per-user caps of the asking Allocation's own QOS count that QOS's Allocations alone.
		if q.scope != nil && q.scope.hasLimits() {
			if ok, why := capsFit(q.provider, q.scope.limits, rd, t.params[q.provider], futureQ, *q.params, q.scope); !ok {
				return slotAnswer{count: c.total(), holds: holds, capsWhy: why}, nil
			}
		}
	}
	var n int
	var by []string
	total := c.total()
	if q.limit != nil {
		n, by = counted(rd.reserved, q.key, q.takers, t.expect[q.provider])
		total += n
		if total+q.alsoLeave >= int(*q.limit) {
			return slotAnswer{count: total, reserved: n, reservedBy: by, holds: holds}, nil
		}
	}
	if qLimit != nil {
		// The submit limit of the asking Allocation's own QOS counts the Allocations, the expectations and the
		// reserved slots under that QOS alone (HBEP-7, Per-user limits).
		nq, byq := counted(q.scope.reservedUnder(rd.reserved), q.key, q.takers, t.expect[q.provider])
		totalQ := t.countUnder(q.provider, rd, q.scope) + nq
		if totalQ+q.qosAlsoLeave >= int(*qLimit) {
			return slotAnswer{count: totalQ, reserved: nq, reservedBy: byq, holds: holds, scoped: true}, nil
		}
	}
	if t.expect[q.provider] == nil {
		t.expect[q.provider] = map[string]time.Time{}
	}
	t.expect[q.provider][q.key] = at
	// The size is recorded for every reservation, a primary's too, until its Allocation is listed: a hedge member or an
	// extra that asks before then counts it against the caps (capsFit).
	t.recordSize(q)
	return slotAnswer{ok: true, count: total, reserved: n, reservedBy: by, holds: holds}, nil
}

// capsFit reports whether a new Allocation of size add fits the Provider's
// per-user caps on GPUs, CPUs and memory beside our Allocations there that
// hold a slot (rd.listed), those reserved and not listed yet (expected,
// with their sizes) and, for an extra, the sizes of the handovers it leaves room for
// (future: extraUnits), and if not, why (HBEP-7, Hedging (beta), Which Provider is
// next: "the member and our Allocations on that Provider that have not ended
// must fit its QOS's per-user caps"; the extra's check is the same, #616). "Ours"
// is every Allocation the controller lists on the Provider, of every
// deployment, the stricter reading (#616, Q9), so no new Allocation pends
// behind a cap our own jobs hold. An Allocation with no batch parameters adds
// nothing.
func capsFit(provider string, caps v1alpha1.QOSLimits, rd slotReads, expected map[string]v1alpha1.BatchParameters, future []v1alpha1.BatchParameters, add v1alpha1.BatchParameters, scope *qosScope) (bool, string) {
	gpus, cpus, memMiB := add.GPUs, add.CPUsPerTask, memMiBUp(add.Memory)
	// With a scope, the caps are those of its QOS, and the sums run over the Allocations under it alone.
	counts := func(b *v1alpha1.BatchParameters) bool { return scope == nil || scope.under(b.GPUs) }
	sum := func(b *v1alpha1.BatchParameters) {
		if !counts(b) {
			return
		}
		gpus += b.GPUs
		cpus += b.CPUsPerTask
		memMiB += memMiBUp(b.Memory)
	}
	for k, a := range rd.allocs {
		if rd.listed[k] && a.Spec.ForProvider.Batch != nil {
			sum(a.Spec.ForProvider.Batch)
		}
	}
	for k, b := range expected {
		if !rd.listed[k] {
			sum(&b)
		}
	}
	for i := range future {
		sum(&future[i])
	}
	var over []string
	if q := caps.MaxGPUsPerUser; q != nil && gpus > *q {
		over = append(over, fmt.Sprintf("%d GPUs, above the %s %d of QOS %s", gpus, v1alpha1.LimitMaxGPUsPerUser, *q, caps.From[v1alpha1.LimitMaxGPUsPerUser]))
	}
	if q := caps.MaxCPUsPerUser; q != nil && cpus > *q {
		over = append(over, fmt.Sprintf("%d CPUs, above the %s %d of QOS %s", cpus, v1alpha1.LimitMaxCPUsPerUser, *q, caps.From[v1alpha1.LimitMaxCPUsPerUser]))
	}
	// Each request is charged in whole MiB, rounded up, against the cap in whole MiB, rounded down, as the plugin sends and
	// compares them: Slurm charges a 1.5 MiB request 2 MiB (review of #756, Astra 8).
	if q := caps.MaxMemPerUser; q != nil && memMiB > q.Value()>>mibShift {
		over = append(over, fmt.Sprintf("%s of memory, above the %s %s of QOS %s", resource.NewQuantity(memMiB<<mibShift, resource.BinarySI).String(), v1alpha1.LimitMaxMemPerUser, q.String(), caps.From[v1alpha1.LimitMaxMemPerUser]))
	}
	if len(over) == 0 {
		return true, ""
	}
	where := ""
	if scope != nil {
		where = " under QOS " + scope.qos
	}
	return false, fmt.Sprintf("our Allocations on Provider %s%s with a new one would need %s", provider, where, strings.Join(over, " and "))
}

// noteSize records, for a reservation that counts nothing (its Provider has no submit limit to reach), the expectation of
// its Allocation with its size, and drops the Provider's expectations that have outlived expectationsTimeout, since no count
// observes them here. The caller holds the Provider's lock.
func (t *slotTable) noteSize(q slotAsk, at time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for k, raised := range t.expect[q.provider] {
		if at.Sub(raised) >= expectationsTimeout {
			delete(t.expect[q.provider], k)
			delete(t.params[q.provider], k)
			delete(t.gpus[q.provider], k)
		}
	}
	if t.expect[q.provider] == nil {
		t.expect[q.provider] = map[string]time.Time{}
	}
	t.expect[q.provider][q.key] = at
	t.recordSize(q)
}

// recordSize keeps the new Allocation's size, and its GPU count when the Provider counts per QOS, with its expectation.
func (t *slotTable) recordSize(q slotAsk) {
	rec := q.size
	if rec == nil {
		rec = q.params
	}
	if rec != nil {
		if t.params[q.provider] == nil {
			t.params[q.provider] = map[string]v1alpha1.BatchParameters{}
		}
		t.params[q.provider][q.key] = *rec
	}
	if q.scope != nil && q.gpus > 0 {
		if t.gpus[q.provider] == nil {
			t.gpus[q.provider] = map[string]int32{}
		}
		t.gpus[q.provider][q.key] = q.gpus
	}
}

// release gives back the slot reserved for the Allocation key: its creation
// failed. A reservation the list already shows is not affected, since it is
// counted as listed.
func (t *slotTable) release(provider, key string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.expect[provider], key)
	delete(t.params[provider], key)
	delete(t.gpus[provider], key)
}

// count returns the Provider's count against its submit limit now, excluding
// the Allocations in skip (namespace/name), without reserving, with no profile
// and no takers (countAsk).
func (t *slotTable) count(ctx context.Context, r client.Reader, provider string, now time.Time, skip ...string) (int, error) {
	n, _, _, err := t.countAsk(ctx, r, slotAsk{provider: provider}, now, skip...)
	return n, err
}

// countAsk returns the Provider's count against its submit limit now, without
// reserving: the Allocations that hold a slot, not counting those in skip
// (namespace/name), plus the expectations, plus the reserved slots the
// question's takers leave (counted), and of those how many are reserved, with
// the deployments that hold them. It
// is the no-overlap path's question, whether a successor could run beside its
// predecessor (nooverlap.go, slotFor); the predecessor is then the taker, so
// its own reserved slot, held for the very replacement being judged, never
// keeps that replacement from running beside it.
func (t *slotTable) countAsk(ctx context.Context, r client.Reader, q slotAsk, now time.Time, skip ...string) (n, reserved int, by []string, err error) {
	c, err := t.countScoped(ctx, r, q, now, skip...)
	return c.n, c.reserved, c.by, err
}

// askCounts is countScoped's answer: the Provider-wide count, how many of it are reserved slots and the deployments
// that hold them, and, for a question with a scope, the same counted over the scope's QOS alone.
type askCounts struct {
	n, reserved int
	by          []string
	nq          int
	reservedQ   int
	byQ         []string
}

// countScoped is countAsk, and, with q.scope, the count over the scope's QOS alone too (nq, reservedQ and byQ): the
// Allocations that hold a slot, the expectations and the reserved slots that run under that QOS, without those in
// skip. Without a scope its Provider-wide counts are countAsk's, unchanged.
func (t *slotTable) countScoped(ctx context.Context, r client.Reader, q slotAsk, now time.Time, skip ...string) (askCounts, error) {
	l := t.slotLock(q.provider)
	l.Lock()
	defer l.Unlock()
	rd, err := t.readBounded(ctx, r, q.provider, true, q.profile)
	if err != nil {
		return askCounts{}, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	c := t.observe(q.provider, rd.seen, rd.listed, now)
	n := c.total()
	for _, k := range skip {
		if t.holds(q.provider, k, c) {
			n--
		}
	}
	var out askCounts
	out.reserved, out.by = counted(rd.reserved, "", q.takers, t.expect[q.provider])
	out.n = n + out.reserved
	if q.scope != nil {
		nq := t.countUnder(q.provider, rd, q.scope)
		for _, k := range skip {
			if t.holds(q.provider, k, c) && t.keyUnder(q.provider, rd, q.scope, k) {
				nq--
			}
		}
		out.reservedQ, out.byQ = counted(q.scope.reservedUnder(rd.reserved), "", q.takers, t.expect[q.provider])
		out.nq = nq + out.reservedQ
	}
	return out, nil
}

// slotReads are the reads a count is made from, under the Provider's lock.
type slotReads struct {
	// seen holds every listed Allocation of the Provider, listed those that
	// hold a slot, and allocs the Allocations themselves, all by namespace/name.
	seen, listed map[string]bool
	allocs       map[string]*v1alpha1.Allocation
	// reserved are the Provider's reserved slots (reservedOn).
	reserved []reservedSlot
	// handovers are the reads an extra's unit set is made from (reservedAndReadsFrom).
	handovers handoverReads
	// snap is the snapshot every other read is derived from, the headroom's included.
	snap slotSnapshot
}

// readBounded makes the count's reads under one context bounded by the table's
// timeout: the Allocations, and, withReserved, the reserved slots.
func (t *slotTable) readBounded(ctx context.Context, r client.Reader, provider string, withReserved bool, profile *v1alpha1.PlatformProfileSpec) (slotReads, error) {
	ctx, cancel := context.WithTimeout(ctx, t.listTimeout)
	defer cancel()
	var rd slotReads
	var err error
	if rd.snap, err = readSlotSnapshot(ctx, r, provider, withReserved); err != nil {
		return slotReads{}, err
	}
	rd.seen, rd.listed, rd.allocs = rd.snap.providerAllocations(provider)
	if withReserved {
		if rd.reserved, rd.handovers, err = reservedAndReadsFrom(ctx, r, rd.snap, provider, profile, rd.allocs); err != nil {
			return slotReads{}, err
		}
	}
	return rd, nil
}

// holdsSlot reports whether the Allocation still holds a submit slot as the
// count reads it: its phase is not Ended, or its job is still completing
// (status.atProvider.jobCompleting). A job whose state still carries COMPLETING
// has the phase of its base state, Ended for a cancel or a lease end, but its
// processes and its epilog may run: the Allocation counts until the flag clears,
// and then until its deletion completes (HBEP-7, Provisioning, Per-user limits;
// HBEP-4, Phases, A completing job). The queued-successor mark reads it too
// (queuedMark), so the two never disagree about a primary that has left the slot.
// An Allocation whose deletion has completed is not listed at all.
//
// The Provider's controller writes jobCompleting from the same value that gates
// the deletion finalizer, so on a deleting Allocation it is also true while
// another job with the tag completes (internal/providerctl, completingBlocker):
// the slot and the finalizer never disagree.
func holdsSlot(a *v1alpha1.Allocation) bool {
	o := &a.Status.AtProvider
	return o.Phase != v1alpha1.AllocationEnded || o.JobCompleting
}

// listProviderAllocations lists the Allocations of every namespace whose
// providerConfigRef names the Provider: seen holds all of them, listed those
// that hold a slot (holdsSlot), and allocs the Allocations themselves. A
// deleting Allocation counts until its deletion completes.
func listProviderAllocations(ctx context.Context, r client.Reader, provider string) (seen, listed map[string]bool, allocs map[string]*v1alpha1.Allocation, err error) {
	snap, err := readSlotSnapshot(ctx, r, provider, false)
	if err != nil {
		return nil, nil, nil, err
	}
	seen, listed, allocs = snap.providerAllocations(provider)
	return seen, listed, allocs, nil
}

// slots returns the controller's slot table.
func (r *Reconciler) slots() *slotTable {
	r.slotsOnce.Do(func() { r.slotTab = newSlotTable() })
	return r.slotTab
}

// submitLimitText names a Provider's submit limit and what set it: the QOS, or
// the host-dialed cap (hostDialedLimits).
func submitLimitText(pv *providerView) string {
	limit, from := *pv.limits.MaxSubmitPerUser, pv.limits.From[v1alpha1.LimitMaxSubmitPerUser]
	if from == hostDialedLimitSource {
		return fmt.Sprintf("%s %d (%s)", v1alpha1.LimitMaxSubmitPerUser, limit, from)
	}
	return fmt.Sprintf("%s %d of QOS %s", v1alpha1.LimitMaxSubmitPerUser, limit, from)
}

// reserveSlotFor reserves a slot on the Provider for the Allocation name in
// the deployment's namespace, taking the reserved slots of takers
// (namespace/name; slotAsk.takers), and reports, from the reservation's own
// list, whether the Allocation holder (namespace/name; "" for none) still holds
// its slot. When none is free it records the Provider, its limit and the
// handovers holding reserved slots there, for SubmitLimitReached, and returns
// false. With params, the reservation also checks the Provider's per-user caps
// for an Allocation of that size (capsFit). quiet records nothing for a
// condition: a hedge's member that finds no room is extra capacity, and the
// Provider passed over sets no reason (HBEP-7, Hedging (beta)).
func (p *pass) reserveSlotFor(pv *providerView, name, holder string, takers []string, params *v1alpha1.BatchParameters, quiet bool) (ok, holds bool, err error) {
	return p.reserveSlotWith(pv, name, holder, takers, params, quiet, extraAsk{})
}

// reserveSlotWith is reserveSlotFor with an extra's ask (extraAsk): the admission headroom (slotAsk.headroom) and what the
// unit set of the handovers it leaves room for needs (slotAsk.deployment, unitExclude, unitSizing). The zero extraAsk is every
// other ask. The new Allocation's GPU count, which says which QOS it runs under where the partition sets qosByGpus, is the
// params' when given, else the plan's.
func (p *pass) reserveSlotWith(pv *providerView, name, holder string, takers []string, params *v1alpha1.BatchParameters, quiet bool, x extraAsk) (ok, holds bool, err error) {
	gpus := p.plan.gpus * p.plan.workers
	if params != nil {
		gpus = params.GPUs
	}
	return p.reserveSlotAs(pv, gpus, name, holder, takers, params, params, quiet, x)
}

// reserveSlotAs is reserveSlotWith for an Allocation of gpus GPUs. size is the new Allocation's size, recorded with its
// expectation always; params, when set, is the same size asked for the caps check as well. Where the Provider's
// partition sets qosByGpus the view is resolved for that count first (providerView.forGPUs): the Provider-wide limit
// is the partition QOS's and the host-dialed ceiling, and the QOS the Allocation runs under counts its own.
func (p *pass) reserveSlotAs(pv *providerView, gpus int32, name, holder string, takers []string, size, params *v1alpha1.BatchParameters, quiet bool, x extraAsk) (ok, holds bool, err error) {
	ok, holds, _, err = p.reserveSlotWhy(pv, gpus, name, holder, takers, size, params, quiet, x)
	return ok, holds, err
}

// reserveSlotWhy is reserveSlotAs that also returns why the per-user caps refused, in the words of the refusal (capsWhy), or ""
// when the reservation was admitted or was refused for the submit limit: the caller that must tell the two apart reads it
// (ensureAllocation, a hedge member's retry; endsOnRefusal).
func (p *pass) reserveSlotWhy(pv *providerView, gpus int32, name, holder string, takers []string, size, params *v1alpha1.BatchParameters, quiet bool, x extraAsk) (ok, holds bool, capsWhy string, err error) {
	rv, err := pv.forGPUs(gpus)
	if err != nil {
		return false, false, "", fmt.Errorf("reserve a slot on Provider %s: %w", pv.name, err)
	}
	q := slotAsk{provider: pv.name, key: p.key.Namespace + "/" + name, holder: holder, takers: takers, limit: rv.limits.MaxSubmitPerUser,
		params: params, size: size, caps: rv.limits, headroom: x.headroom, deployment: x.deployment, unitExclude: x.exclude, unitSizing: x.sizing,
		scope: rv.scope, gpus: gpus, qosHeadroom: x.qosHeadroom}
	if pv.profile != nil {
		q.profile = &pv.profile.Spec
	}
	a, err := p.r.slots().reserveAsk(p.ctx, p.r.Reader, q, p.reserveTime)
	if err != nil || a.ok || quiet {
		return a.ok, a.holds, a.capsWhy, err
	}
	if a.capsWhy != "" {
		// Refused for the per-user caps, not the submit limit: no SubmitLimitReached words, and a Provider with
		// no submit limit has none to name.
		return false, a.holds, a.capsWhy, nil
	}
	if p.noSlot == nil {
		p.noSlot = map[string]string{}
	}
	if a.scoped {
		p.noSlot[pv.name] = fmt.Sprintf("Provider %s has %d Allocations under QOS %s still holding a slot, at its %s%s", pv.name, a.count-a.reserved, rv.scope.qos, scopedLimitText(rv.scope), reservedText(a.reserved, a.reservedBy))
		return false, a.holds, "", nil
	}
	p.noSlot[pv.name] = fmt.Sprintf("Provider %s has %d Allocations still holding a slot, at its %s%s", pv.name, a.count-a.reserved, submitLimitText(rv), reservedText(a.reserved, a.reservedBy))
	return false, a.holds, "", nil
}

// scopedLimitText names the submit limit of the QOS a scope counts, as submitLimitText names a Provider's.
func scopedLimitText(sc *qosScope) string {
	return fmt.Sprintf("%s %d of QOS %s", v1alpha1.LimitMaxSubmitPerUser, *sc.limits.MaxSubmitPerUser, sc.limits.From[v1alpha1.LimitMaxSubmitPerUser])
}

// reserveTime is the clock's time, as a pass reads it: whole seconds, UTC. A
// reservation reads it when it is made, never the pass's start time (p.now).
func (p *pass) reserveTime() time.Time { return p.r.Clock.Now().UTC().Truncate(time.Second) }

// releaseSlot gives back a slot whose creation failed.
func (p *pass) releaseSlot(pv *providerView, name string) {
	p.r.slots().release(pv.name, p.key.Namespace+"/"+name)
}
