package front

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/utils/ptr"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/front/clock"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/front/usage"
)

// The front's heartbeat Lease (HBEP-8, Observers; HBEP-11, Controllers): named
// "front", in v1alpha1.ControllerNamespace, renewed every 10 s with a
// leaseDurationSeconds of 30. It is a heartbeat, not an election: the
// lifecycle controller judges it stale once its renewTime is older than the
// duration. It gives the front's own events (UsageWriteFailed,
// ObservationGap) a namespaced object to regard. Its name is v1alpha1.LeaseFront.
const (
	leaseName            = v1alpha1.LeaseFront
	leaseRenewEvery      = 10 * time.Second
	leaseDurationSeconds = 30
	// fieldManagerFront names the front in the managedFields of what it
	// writes, and as the reportingController of its events.
	fieldManagerFront = "hpcburst-front"
	// leaseLogEvery bounds how often the same failure to renew is logged.
	leaseLogEvery = time.Hour
)

// reasonObservationGap: the front restarted, and what it should have seen
// since its previous heartbeat it did not (HBEP-8, Gaps after a restart).
const reasonObservationGap = "ObservationGap"

// leaseRef is the front's Lease as the subject of an event. The keeper sets
// it when it holds the Lease; the router reads it.
type leaseRef struct {
	mu   sync.Mutex
	have bool
	uid  types.UID
}

// held reports whether the front has taken its Lease.
func (l *leaseRef) held() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.have
}

func (l *leaseRef) set(held bool, uid types.UID) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.have = held
	if uid != "" {
		l.uid = uid
	}
}

// object is a Lease with just the identity an event reference needs. It
// carries no resourceVersion: the recorder keys isomorphic events on the
// reference, and the Lease changes every 10 s.
func (l *leaseRef) object() *coordinationv1.Lease {
	l.mu.Lock()
	defer l.mu.Unlock()
	return &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: v1alpha1.ControllerNamespace, Name: leaseName, UID: l.uid}}
}

// leaseKeeper takes the front's Lease and renews it. A failure to read or
// write it is logged and tried again at the next beat: the front keeps
// serving without it, since serving depends on no metric or event (HBEP-8,
// Operational readiness 7), and the launcher creates the namespace, which may
// not exist yet.
type leaseKeeper struct {
	api    kubernetes.Interface
	clk    clock.Clock
	rec    Recorder
	ref    *leaseRef
	log    *slog.Logger
	holder string
	// runID is the front's run ID (newRunID), written as the annotation
	// v1alpha1.AnnotationFrontRun in the write that takes the Lease and in each
	// renewal, so that the routing record of this run is told apart from
	// another's (HBEP-5, Request path, The routing record). The start's is
	// the first take's; a retake after a loss draws another (beat), so a record
	// written before the loss names another run. It is changed only under mu,
	// by the beat, while the front does not hold the Lease.
	runID string

	// mu guards the hold the routing record's writes rely on (heldContext):
	// until, everHeld, runID's changes and the writes in flight. It is a leaf:
	// nothing is called while it is held but the clock and a context's cancel.
	mu sync.Mutex
	// until is when the hold ends: the renewTime of the last take or renewal
	// that succeeded, plus leaseDurationSeconds, as the others judge the Lease
	// stale (HBEP-8, Observers). Zero after a failed beat.
	until    time.Time
	everHeld bool                          // a take has succeeded in this run
	inflight map[uint64]context.CancelFunc // the writes under the hold, cancelled when it is lost
	nextID   uint64

	// onHeld, when set, runs after each beat that leaves the front holding
	// the Lease: the event that waited for a Lease to regard goes out then.
	onHeld func()
	// onTake, when set, runs after a beat that leaves the front holding the
	// Lease when the hold had lapsed or been lost as the beat began (the first
	// take, or a retake after a failure or a lapse), before onHeld: the routing
	// record is written at once then (HBEP-5, Request path, The routing record).
	onTake func()

	cur *coordinationv1.Lease // the Lease as last written
	// observed, previous: the start's observation. The first read of the
	// Lease in this run, before any write of ours, gives the previous
	// renewTime (nil: no Lease, or none renewed). A write that commits and
	// then reports an error is retried, and the retry reads this run's own
	// heartbeat; the gap is judged from the observation kept here, never
	// from what a later read finds.
	observed bool
	previous *metav1.MicroTime
	gapDone  bool // the start's ObservationGap has been decided
	lastErr  string
	lastErrT time.Time
}

func newLeaseKeeper(api kubernetes.Interface, clk clock.Clock, rec Recorder, ref *leaseRef, log *slog.Logger, runID string) *leaseKeeper {
	return &leaseKeeper{api: api, clk: clk, rec: rec, ref: ref, log: log, holder: fmt.Sprintf("%s/%d", fieldManagerFront, os.Getpid()), runID: runID,
		inflight: map[uint64]context.CancelFunc{}}
}

// heldLocked reports whether the hold covers now. Its caller holds mu.
func (k *leaseKeeper) heldLocked(now time.Time) bool {
	return !k.until.IsZero() && now.Before(k.until)
}

// heldContext is the routing record writer's check of the hold, made under the keeper's lock: when the front holds its
// Lease now, a context for one write, which ends when the hold does (until, on the keeper's clock) or when a beat loses
// the Lease, whichever comes first; the run ID on the Lease; and done, which the writer calls when the write ends. ok is
// false, and there is no context, when the front does not hold its Lease (HBEP-5, Request path, The routing record: the
// front writes the record only while it holds that Lease).
func (k *leaseKeeper) heldContext(parent context.Context) (ctx context.Context, done func(), run string, ok bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	now := k.clk.Now()
	if !k.heldLocked(now) {
		return nil, nil, "", false
	}
	ctx, cancel := context.WithCancel(parent)
	expiry := k.clk.AfterFunc(k.until.Sub(now), cancel)
	id := k.nextID
	k.nextID++
	k.inflight[id] = cancel
	return ctx, func() {
		expiry.Stop()
		cancel()
		k.mu.Lock()
		delete(k.inflight, id)
		k.mu.Unlock()
	}, k.runID, true
}

// lose ends the hold after a failed beat, and cancels the writes in flight under it.
func (k *leaseKeeper) lose() {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.until = time.Time{}
	for id, cancel := range k.inflight {
		cancel()
		delete(k.inflight, id)
	}
}

// newRunID draws the front's run ID: 128 random bits, as 32 hexadecimal
// characters. Run draws it once at each start, and the Lease keeper and the
// routing record share it (HBEP-5, Request path, The routing record).
func newRunID() string {
	var b [16]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read never returns an error (Go 1.24 and later): it aborts the program instead
	return hex.EncodeToString(b[:])
}

// annotate sets the run ID on a Lease about to be written, keeping its other
// annotations.
func (k *leaseKeeper) annotate(l *coordinationv1.Lease) {
	if l.Annotations == nil {
		l.Annotations = map[string]string{}
	}
	l.Annotations[v1alpha1.AnnotationFrontRun] = k.runID
}

// run takes the Lease at once and renews it every leaseRenewEvery on the
// front's clock, until ctx ends. The Lease is left as it is at the end: its
// renewTime is what the next start names as the gap's start.
func (k *leaseKeeper) run(ctx context.Context) {
	for {
		k.beat(ctx)
		tick := make(chan struct{})
		t := k.clk.AfterFunc(leaseRenewEvery, func() { close(tick) })
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-tick:
		}
	}
}

// beat takes the Lease when the front does not hold it, and renews it when it
// does. A beat that starts with the hold lapsed or lost, after an earlier take
// succeeded, is a retake: it draws a new run ID first, which the write that
// retakes the Lease carries (HBEP-5, Request path, The routing record, amended
// 2026-12-29 for #899).
//
// A write that lands late is a lapse, not a hold (#899's delta review): one
// that completes at or after its own start plus the Lease's duration, which the
// renewTime it wrote already makes stale, or a renewal that completes at or
// after the end of the hold it renewed, which had lapsed meanwhile on the
// front's clock and on the API server's. Its run ID is the one before the
// lapse, so the beat retakes at once: a new run ID, written straight away in a
// second update, whose start gives the hold's end, and then onTake, so the
// record follows under the new run. A retake that lands late too is not held,
// and the next beat retakes.
func (k *leaseKeeper) beat(ctx context.Context) {
	start := k.clk.Now()
	k.mu.Lock()
	wasHeld, prevUntil := k.heldLocked(start), k.until
	if !wasHeld && k.everHeld {
		k.runID = newRunID()
	}
	k.mu.Unlock()
	var err error
	if k.cur == nil {
		err = k.take(ctx, metav1.NewMicroTime(start))
	} else {
		err = k.renew(ctx, metav1.NewMicroTime(start))
	}
	if err != nil {
		k.failBeat(err)
		return
	}
	if k.late(start, wasHeld, prevUntil) {
		k.lose()
		k.mu.Lock()
		k.runID, k.everHeld = newRunID(), true
		k.mu.Unlock()
		wasHeld = false
		start = k.clk.Now()
		if err := k.renew(ctx, metav1.NewMicroTime(start)); err != nil {
			k.failBeat(err)
			return
		}
		if k.late(start, false, time.Time{}) {
			k.ref.set(false, "")
			return
		}
	}
	k.mu.Lock()
	k.until, k.everHeld = start.Add(leaseDurationSeconds*time.Second), true
	k.mu.Unlock()
	k.lastErr = ""
	if !wasHeld && k.onTake != nil {
		k.onTake()
	}
	if k.onHeld != nil {
		k.onHeld()
	}
}

// late reports whether a take or renewal that started at start, and has just completed, landed late: at or after
// start plus the Lease's duration, or, for a renewal of a hold (renewing), at or after that hold's end, prevUntil.
func (k *leaseKeeper) late(start time.Time, renewing bool, prevUntil time.Time) bool {
	done := k.clk.Now()
	return !done.Before(start.Add(leaseDurationSeconds*time.Second)) || (renewing && !done.Before(prevUntil))
}

// failBeat ends the hold after a take or renewal that failed.
func (k *leaseKeeper) failBeat(err error) {
	k.lose()
	k.ref.set(false, "")
	k.fail(err)
}

// take reads the Lease, then creates it or updates it with the resourceVersion
// it read (a conflict is an error, to be read again at the next beat, never
// overwritten). The first read of a run is the start's observation: the Lease's
// previous renewTime, kept across retries (see leaseKeeper.previous). Once the
// front holds the Lease, the first take of this run raises one ObservationGap
// naming that renewTime; no previous Lease, or one with no renewTime, raises
// none.
func (k *leaseKeeper) take(ctx context.Context, now metav1.MicroTime) error {
	leases := k.api.CoordinationV1().Leases(v1alpha1.ControllerNamespace)
	prev, err := leases.Get(ctx, leaseName, metav1.GetOptions{})
	var held *coordinationv1.Lease
	switch {
	case apierrors.IsNotFound(err):
		k.observe(nil)
		next := &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Namespace: v1alpha1.ControllerNamespace, Name: leaseName},
			Spec:       k.spec(now),
		}
		k.annotate(next)
		held, err = leases.Create(ctx, next, metav1.CreateOptions{FieldManager: fieldManagerFront})
	case err != nil:
		return fmt.Errorf("read the Lease: %w", err)
	default:
		k.observe(prev.Spec.RenewTime)
		next := prev.DeepCopy()
		next.Spec = k.spec(now)
		k.annotate(next) // the run ID of an earlier run, or of none, is replaced in the write that takes the Lease
		held, err = leases.Update(ctx, next, metav1.UpdateOptions{FieldManager: fieldManagerFront})
	}
	if err != nil {
		return fmt.Errorf("take the Lease: %w", err)
	}
	k.cur = held
	k.ref.set(true, held.UID)
	if !k.gapDone {
		k.gapDone = true
		if k.previous != nil {
			k.observationGap(k.previous.Time)
		}
	}
	return nil
}

// observe keeps the start's observation: the first call of a run sets it, and
// the later ones, which read what this run itself wrote, do not.
func (k *leaseKeeper) observe(renewTime *metav1.MicroTime) {
	if k.observed {
		return
	}
	k.observed, k.previous = true, renewTime
}

// spec is the Lease's content for a take or a renewal at now.
func (k *leaseKeeper) spec(now metav1.MicroTime) coordinationv1.LeaseSpec {
	return coordinationv1.LeaseSpec{
		HolderIdentity:       ptr.To(k.holder),
		LeaseDurationSeconds: ptr.To(int32(leaseDurationSeconds)),
		AcquireTime:          &now,
		RenewTime:            &now,
	}
}

// renew moves renewTime on. The Lease gone, or changed under the front,
// makes the next beat take it again; that is no restart, so it raises no gap.
func (k *leaseKeeper) renew(ctx context.Context, now metav1.MicroTime) error {
	next := k.cur.DeepCopy()
	next.Spec.HolderIdentity = ptr.To(k.holder)
	next.Spec.LeaseDurationSeconds = ptr.To(int32(leaseDurationSeconds))
	next.Spec.RenewTime = &now
	// Each renewal writes the run ID again, whatever the Lease it renews holds.
	k.annotate(next)
	got, err := k.api.CoordinationV1().Leases(v1alpha1.ControllerNamespace).Update(ctx, next, metav1.UpdateOptions{FieldManager: fieldManagerFront})
	if err != nil {
		if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
			k.cur = nil
		}
		return fmt.Errorf("renew the Lease: %w", err)
	}
	k.cur = got
	// A renewal that follows a failure holds the Lease again.
	k.ref.set(true, got.UID)
	return nil
}

// observationGap raises the event for a restart: degraded, regarding the
// Lease, its message naming the previous renewTime, the gap's start.
func (k *leaseKeeper) observationGap(since time.Time) {
	k.rec.Event(k.ref.object(), true, eventDegraded, reasonObservationGap,
		fmt.Sprintf("the front restarted; its previous heartbeat was at %s, and what it should have observed since then was not observed", usage.Time(since)))
}

// fail logs a failure to take or renew, once for each distinct error and then
// at most hourly, so a namespace that does not exist yet does not fill the log
// every 10 s.
func (k *leaseKeeper) fail(err error) {
	now := k.clk.Now()
	if msg := err.Error(); msg == k.lastErr && now.Sub(k.lastErrT) < leaseLogEvery {
		return
	}
	k.lastErr, k.lastErrT = err.Error(), now
	k.log.Error("the front's Lease is not held; serving goes on", "lease", leaseName, "namespace", v1alpha1.ControllerNamespace, "error", err.Error())
}
