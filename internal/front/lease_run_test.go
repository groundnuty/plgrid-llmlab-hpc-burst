package front

import (
	"regexp"
	"slices"
	"sync"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kubefake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
)

// HBEP-5, Request path, The routing record (amended 2026-12-29, #834): the front draws a run ID, 128 random bits, at each
// start, and writes it on its heartbeat Lease as the annotation hpcburst.groundnuty.github.io/front-run "in the same write
// that takes the Lease and in each renewal". The annotation's key is a literal here, from the HBEP.

const runAnnotation = "hpcburst.groundnuty.github.io/front-run"

// leaseWrites records the run ID of every write of the Lease the keeper sends (create and update), in order. When strip
// is set, the API server's answer to a write, and what it stores, lose the annotation: a renewal that only copied what
// it last read would then write none.
type leaseWrites struct {
	mu    sync.Mutex
	runs  []string // "create:<id>" or "update:<id>"; <id> is empty when the write carries no annotation
	strip bool
}

func (w *leaseWrites) install(cs *kubefake.Clientset) {
	gvr := coordinationv1.SchemeGroupVersion.WithResource("leases")
	for _, verb := range []string{"create", "update"} {
		cs.PrependReactor(verb, "leases", func(a clienttesting.Action) (bool, runtime.Object, error) {
			obj := a.(interface{ GetObject() runtime.Object }).GetObject().(*coordinationv1.Lease).DeepCopy()
			w.mu.Lock()
			w.runs = append(w.runs, verb+":"+obj.Annotations[runAnnotation])
			strip := w.strip
			w.mu.Unlock()
			if strip {
				delete(obj.Annotations, runAnnotation)
			}
			var err error
			if verb == "create" {
				err = cs.Tracker().Create(gvr, obj, obj.Namespace)
			} else {
				err = cs.Tracker().Update(gvr, obj, obj.Namespace)
			}
			if err != nil {
				return true, nil, err
			}
			got, err := cs.Tracker().Get(gvr, obj.Namespace, obj.Name)
			return true, got, err
		})
	}
}

func (w *leaseWrites) all() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.runs...)
}

// The run ID is 128 random bits: 32 hexadecimal characters, and two draws differ.
func TestRunIDIs128RandomBits(t *testing.T) {
	hex32 := regexp.MustCompile(`^[0-9a-f]{32}$`)
	seen := map[string]bool{}
	for range 64 {
		id := newRunID()
		if !hex32.MatchString(id) {
			t.Fatalf("run ID %q is not 32 hexadecimal characters (128 bits)", id)
		}
		if seen[id] {
			t.Fatalf("run ID %q drawn twice in 64 draws", id)
		}
		seen[id] = true
	}
}

// The first start creates the Lease with the run ID, and each renewal writes it again, even when the Lease the API
// server answered with lost it: the renewal does not only carry what it read.
func TestTheLeaseCarriesTheRunIDInTheCreateAndEachRenewal(t *testing.T) {
	w := &leaseWrites{strip: true}
	f := newLkFix(t, nil, w.install)
	f.start()
	f.waitRenewTime(t0)
	errWaitFor(t, "the front to hold the Lease", f.ref.held)
	f.beat()
	f.waitRenewTime(t0.Add(10 * time.Second))
	f.beat()
	f.waitRenewTime(t0.Add(20 * time.Second))
	want := []string{"create:" + f.run, "update:" + f.run, "update:" + f.run}
	if got := w.all(); !slices.Equal(got, want) {
		t.Errorf("the keeper wrote the run IDs %q, want %q: the take and each renewal carry this run's ID", got, want)
	}
}

// A Lease left by an earlier run carries that run's ID: the write that takes it replaces the ID with this run's, and
// keeps the Lease's other annotations.
func TestTheTakeOfAnEarlierRunsLeaseReplacesItsRunID(t *testing.T) {
	prior := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Namespace: leaseNS, Name: leaseObj, Annotations: map[string]string{runAnnotation: "0123456789abcdef0123456789abcdef", "example.test/kept": "yes"}},
		Spec:       coordinationv1.LeaseSpec{HolderIdentity: ptr.To("hpcburst-front/1"), LeaseDurationSeconds: ptr.To(int32(30)), RenewTime: &metav1.MicroTime{Time: t0.Add(-time.Hour)}},
	}
	w := &leaseWrites{}
	f := newLkFix(t, prior, w.install)
	f.start()
	l := f.waitRenewTime(t0)
	if got := l.Annotations[runAnnotation]; got != f.run {
		t.Errorf("after the take the Lease's run ID is %q, want this run's %q", got, f.run)
	}
	if l.Annotations["example.test/kept"] != "yes" {
		t.Errorf("the take dropped the Lease's other annotations: %v", l.Annotations)
	}
	if got := w.all(); len(got) != 1 || got[0] != "update:"+f.run {
		t.Errorf("the take wrote %q, want one update carrying this run's ID", got)
	}
}
