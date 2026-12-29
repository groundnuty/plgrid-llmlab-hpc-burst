package front

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/front/clock"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/front/routingrecord"
)

// The routing record (HBEP-5, Request path, The routing record; beta, proposed; #834; amended 2026-12-29). The front
// publishes its view in the ConfigMap v1alpha1.FrontRoutingConfigMap in v1alpha1.ControllerNamespace, which the launcher
// creates empty (HBEP-11): for each Instance it watches, {namespace, uid, name, deployment, member, eligible, paused,
// reason}, with its run ID and the time of the write. It writes the record only while it holds its heartbeat Lease: at
// once when it takes it, then when the view changes, debounced about 2 s, and at least every 5 minutes; a failed write is
// logged and made again at the next change or refresh. It reads the ConfigMap and updates it, and never creates one: its
// role grants get and update on that one name (config/rbac/controllers.yaml).

// recordLocked makes the record's entries from the view the rebuild just made and the pauses at now, and tells
// onRecord when they changed. The control plane's part, member, eligible and the reason, is the view's (inventory.Route);
// the router adds its pause: a paused Instance is not eligible, and its reason is paused when no earlier one holds, as
// stateLocked counts it.
func (r *Router) recordLocked(now time.Time) {
	entries := make([]routingrecord.Entry, 0, len(r.view.Routes))
	for _, rt := range r.view.Routes {
		paused := r.pausedLocked(rt.Key, now)
		e := routingrecord.Entry{
			Namespace: rt.Namespace, UID: string(rt.UID), Name: rt.Name, Deployment: rt.Deployment,
			Member: rt.Member, Eligible: rt.Member && rt.Eligible && !paused, Paused: paused, Reason: rt.Reason,
		}
		if e.Reason == "" && paused {
			e.Reason = routingrecord.Paused
		}
		entries = append(entries, e)
	}
	if slices.Equal(entries, r.record) {
		return
	}
	r.record = entries
	if r.onRecord != nil {
		r.onRecord()
	}
}

// routingEntries is the record's entries as the latest view has them: a reader of the view, which brings a stale one up
// to date first (lockFresh).
func (r *Router) routingEntries() []routingrecord.Entry {
	r.lockFresh()
	defer r.mu.Unlock()
	return slices.Clone(r.record)
}

// recordWriter writes the routing record. Its mutex guards its timers only and is a leaf: nothing is called while it is
// held but the clock, and a write reads the router's entries with no lock of its own held, so the router may call
// changed under its own lock.
type recordWriter struct {
	api kubernetes.Interface
	clk clock.Clock
	log *slog.Logger
	// held is the Lease keeper's heldContext: under the keeper's lock, whether the front holds its Lease now, and if
	// so a context for one write that ends with the hold, and the run ID on the Lease.
	held    func(context.Context) (ctx context.Context, done func(), run string, ok bool)
	entries func() []routingrecord.Entry // the router's (Router.routingEntries)

	kick chan struct{} // a write is due; capacity 1, so requests that come together make one write

	mu       sync.Mutex
	debounce clock.Timer // armed while a change waits for its write
	refresh  clock.Timer // the next write by the clock alone

	// Seams of the tests: written, when set, is told the outcome of each write that fell due (nil: it succeeded;
	// errNotHeld: none was made, as the front did not hold its Lease); onPoke, when set, is called as each write falls
	// due, on the goroutine that makes it fall due (a timer's, or the keeper's).
	written func(error)
	onPoke  func()
}

// errNotHeld is the outcome of a write that fell due while the front did not hold its Lease: none is made.
var errNotHeld = errors.New("the front does not hold its Lease")

func newRecordWriter(api kubernetes.Interface, clk clock.Clock, log *slog.Logger, held func(context.Context) (context.Context, func(), string, bool), entries func() []routingrecord.Entry) *recordWriter {
	return &recordWriter{api: api, clk: clk, log: log, held: held, entries: entries, kick: make(chan struct{}, 1)}
}

// changed is the router's word that the view changed (Router.onRecord). The first change arms one timer of
// routingrecord.Debounce, and the write when it fires carries every change made since; a change while it is armed
// arms nothing more.
func (w *recordWriter) changed() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.debounce != nil {
		return
	}
	w.debounce = w.clk.AfterFunc(routingrecord.Debounce, func() {
		w.mu.Lock()
		w.debounce = nil
		w.mu.Unlock()
		w.poke()
	})
}

// taken is the Lease keeper's word that the front has just come to hold its Lease: the record is written at once.
func (w *recordWriter) taken() { w.poke() }

func (w *recordWriter) poke() {
	if w.onPoke != nil {
		w.onPoke()
	}
	select {
	case w.kick <- struct{}{}:
	default:
	}
}

// run makes each write that is due until ctx ends. Each write arms the refresh again (write), so a write follows at
// most routingrecord.RefreshEvery after the last, whatever its outcome.
func (w *recordWriter) run(ctx context.Context) {
	w.armRefresh()
	defer func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		for _, t := range []clock.Timer{w.debounce, w.refresh} {
			if t != nil {
				t.Stop()
			}
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.kick:
		}
		w.write(ctx)
	}
}

// stopDebounce stops a debounce that waits: the write about to be made carries every change made so far, and a
// change made after this re-arms it.
func (w *recordWriter) stopDebounce() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.debounce != nil {
		w.debounce.Stop()
		w.debounce = nil
	}
}

func (w *recordWriter) armRefresh() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.refresh != nil {
		w.refresh.Stop()
	}
	w.refresh = w.clk.AfterFunc(routingrecord.RefreshEvery, w.poke)
}

// write writes the record when the front holds its Lease, and makes none otherwise: the write that taking the Lease
// makes follows. The hold is checked under the Lease keeper's lock, and the write runs under a context that ends when
// the hold does, at the last take or renewal plus the Lease's duration, or when the keeper loses the Lease (heldContext),
// so a front that lost its Lease, or let it lapse, cancels the write it has in flight as far as the client can. It reads
// the ConfigMap and updates it with the resourceVersion it read; a failure, the ConfigMap absent included, is logged, and
// the next change or refresh writes again: it is never retried at once. It never creates the ConfigMap: the launcher
// does. The refresh is armed again from the attempt's start, so a write follows at most RefreshEvery after the last
// attempt began, however long that took.
func (w *recordWriter) write(ctx context.Context) {
	w.armRefresh()
	err := errNotHeld
	if wctx, done, run, ok := w.held(ctx); ok {
		w.stopDebounce()
		err = w.put(wctx, run)
		done()
		if err != nil {
			w.log.Error("the routing record was not written; the next change or refresh writes it", "configmap", v1alpha1.FrontRoutingConfigMap,
				"namespace", v1alpha1.ControllerNamespace, "error", err.Error())
		}
	}
	if w.written != nil {
		w.written(err)
	}
}

func (w *recordWriter) put(ctx context.Context, run string) error {
	data, err := routingrecord.Encode(routingrecord.Record{Run: run, Written: w.clk.Now(), Instances: w.entries()})
	if err != nil {
		return fmt.Errorf("encode the record: %w", err)
	}
	cms := w.api.CoreV1().ConfigMaps(v1alpha1.ControllerNamespace)
	cm, err := cms.Get(ctx, v1alpha1.FrontRoutingConfigMap, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("read the ConfigMap: %w", err)
	}
	// The hold may have ended while the read was answered: a real client's request is cut by the context, and the
	// update is not sent.
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("the front's Lease ended before the update: %w", err)
	}
	cm.Data = map[string]string{routingrecord.DataKey: data}
	cm.BinaryData = nil
	if _, err := cms.Update(ctx, cm, metav1.UpdateOptions{FieldManager: fieldManagerFront}); err != nil {
		return fmt.Errorf("update the ConfigMap: %w", err)
	}
	return nil
}
