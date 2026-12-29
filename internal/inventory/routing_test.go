package inventory_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/inventory"
)

// HBEP-10, Inventory (amended 2026-12-29, #834): "for each Instance, whether the front routes to it [...]: whether it is a
// routable member and eligible, whether it is paused, and the reason when it is not; for each deployment, how many of its
// Instances are eligible; and the record's age. It says "not known", never a guess, with the reason, when the record is
// absent, older than 10 minutes (twice the front's refresh), when its run ID is not the one on the heartbeat Lease front,
// when that Lease is stale (HBEP-8, Observers), or when either could not be read (a refusal or a failed read is "not
// known", and never fails the inventory) [...]. An Instance the API lists and a current record does not is "not in the
// front's record"." HBEP-8, Observers: the front's Lease is "renewed every 10 s with leaseDurationSeconds 30; stale once
// renewTime is older than that duration". The names, the annotation, the data key and the bounds are typed here; the
// record's write time and the Lease's renewTime are set apart, each on its own, never from one clock.

const (
	runA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	runB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

// withUIDs gives each Instance of objs the UID uid-<name>, as the API server would give one.
func withUIDs(objs []client.Object) []client.Object {
	for _, o := range objs {
		if in, ok := o.(*v1alpha1.Instance); ok {
			in.UID = types.UID("uid-" + in.Name)
		}
	}
	return objs
}

// recordMap is the ConfigMap holding the record JSON (nil data: the launcher's empty one).
func recordMap(data *string) *corev1.ConfigMap {
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "hpcburst-system", Name: "hpcburst-front-routing"}}
	if data != nil {
		cm.Data = map[string]string{"record.json": *data}
	}
	return cm
}

// recordJSON is a record of run, written at written, with entries, as the front writes it.
func recordJSON(run string, written time.Time, entries ...string) *string {
	s := fmt.Sprintf(`{"run":%q,"written":%q,"instances":[%s]}`, run, written.UTC().Format(time.RFC3339Nano), strings.Join(entries, ","))
	return &s
}

func entry(ns, uid, name, deployment string, member, eligible, paused bool, reason string) string {
	return fmt.Sprintf(`{"namespace":%q,"uid":%q,"name":%q,"deployment":%q,"member":%v,"eligible":%v,"paused":%v,"reason":%q}`,
		ns, uid, name, deployment, member, eligible, paused, reason)
}

// frontLease is the heartbeat Lease, last renewed at renewed, carrying run ("" carries none).
func frontLease(run string, renewed *time.Time) *coordinationv1.Lease {
	l := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: "hpcburst-system", Name: "front"},
		Spec: coordinationv1.LeaseSpec{LeaseDurationSeconds: ptr.To(int32(30))}}
	if run != "" {
		l.Annotations = map[string]string{"hpcburst.groundnuty.github.io/front-run": run}
	}
	if renewed != nil {
		l.Spec.RenewTime = &metav1.MicroTime{Time: *renewed}
	}
	return l
}

func readerWith(t *testing.T, f *interceptor.Funcs, objs ...client.Object) client.Reader {
	t.Helper()
	s := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{v1alpha1.AddToScheme, corev1.AddToScheme, coordinationv1.AddToScheme} {
		if err := add(s); err != nil {
			t.Fatal(err)
		}
	}
	b := fake.NewClientBuilder().WithScheme(s).WithObjects(objs...)
	if f != nil {
		b = b.WithInterceptorFuncs(*f)
	}
	return b.Build()
}

func listWith(t *testing.T, r client.Reader) *inventory.Inventory {
	t.Helper()
	inv, err := inventory.List(context.Background(), r, inventory.Options{Namespace: "team"}, now)
	if err != nil {
		t.Fatalf("the inventory failed: %v; the routing record never fails it", err)
	}
	return inv
}

func instanceRouting(t *testing.T, inv *inventory.Inventory, name string) inventory.Fact {
	t.Helper()
	for _, r := range inv.Instances {
		if r.Name == name {
			return r.Routing
		}
	}
	t.Fatalf("no Instance %s", name)
	return inventory.Fact{}
}

func eligibleOf(t *testing.T, inv *inventory.Inventory, name string) inventory.Fact {
	t.Helper()
	for _, r := range inv.ModelDeployments {
		if r.Name == name {
			return r.EligibleInstances
		}
	}
	t.Fatalf("no ModelDeployment %s", name)
	return inventory.Fact{}
}

// A current record: each Instance the API lists shows its entry, matched by namespace and UID; an Instance whose name is
// in the record under another UID (made again since the write), and one the record lacks, are "not in the front's
// record"; each deployment counts its eligible Instances from the record; the record's age is the command's clock minus
// its write time.
func TestACurrentRecordShowsEachInstancesRoutingAndEachDeploymentsEligibleCount(t *testing.T) {
	written, renewed := now.Add(-90*time.Second), now.Add(-5*time.Second)
	rec := recordJSON(runA, written,
		entry("team", "uid-inst-a1", "inst-a1", "md-alice", true, true, false, ""),
		entry("team", "uid-inst-a3", "inst-a3", "md-alice", false, false, false, "not_ready"),
		entry("team", "uid-inst-a4-old", "inst-a4-old", "md-alice", true, false, true, "agent_unreachable"),
		entry("team", "uid-inst-a5-old", "inst-a5-old", "md-alice", true, true, false, ""),
		entry("team", "uid-gone", "inst-gone", "md-alice", true, true, false, ""), // listed in the record, deleted since: still counted
		entry("team", "uid-inst-b5-before", "inst-b5", "md-bob", true, true, false, ""),
		entry("other", "uid-x", "inst-x", "md-alice", true, true, false, ""), // another namespace's md-alice
	)
	r := readerWith(t, nil, append(withUIDs(world()), recordMap(rec), frontLease(runA, &renewed))...)
	inv := listWith(t, r)

	want := map[string]inventory.Fact{
		"inst-a1":       inventory.Routed(inventory.InstanceRouting{Member: true, Eligible: true}),
		"inst-a3":       inventory.Routed(inventory.InstanceRouting{Reason: "not_ready"}),
		"inst-a4-old":   inventory.Routed(inventory.InstanceRouting{Member: true, Paused: true, Reason: "agent_unreachable"}),
		"inst-a5-old":   inventory.Routed(inventory.InstanceRouting{Member: true, Eligible: true}),
		"inst-b2-ended": inventory.Unknown("not in the front's record"),
		"inst-b5":       inventory.Unknown("not in the front's record"), // the record holds an earlier inst-b5
		"inst-old":      inventory.Unknown("not in the front's record"),
	}
	for name, w := range want {
		if got := instanceRouting(t, inv, name); !reflect.DeepEqual(got, w) {
			t.Errorf("%s: routing %v, want %v", name, got, w)
		}
	}
	// The counts are the record's: md-alice's three eligible entries of team (the one deleted since included, the other
	// namespace's not), md-bob's earlier inst-b5, none for md-old.
	for name, n := range map[string]int32{"md-alice": 3, "md-bob": 1, "md-old": 0} {
		if got := eligibleOf(t, inv, name); !reflect.DeepEqual(got, inventory.Count(n)) {
			t.Errorf("%s: eligible %v, want %d", name, got, n)
		}
	}
	if w := inventory.RecordWritten("2026-11-20T10:00:00Z", inventory.Span(90*time.Second)); !reflect.DeepEqual(inv.RoutingRecord, w) {
		t.Errorf("the record's row is %v, want %v", inv.RoutingRecord, w)
	}
}

// Each way the record is not known, with its reason: the inventory does not fail, and the record, every deployment's
// count and every Instance's routing say "not known" with that reason. The record's write time and the Lease's renewal
// are set apart in each case: a fresh record under a stale Lease, an old record under a fresh one.
func TestTheRecordIsNotKnownWithItsReasonAndTheInventoryDoesNotFail(t *testing.T) {
	fresh, freshLease := now.Add(-5*time.Second), now.Add(-5*time.Second)
	old := now.Add(-10*time.Minute - time.Second)
	staleLease := now.Add(-31 * time.Second)
	forbidden := func(kind string) *interceptor.Funcs {
		return &interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if fmt.Sprintf("%T", obj) == kind {
				return apierrors.NewForbidden(schema.GroupResource{Resource: "x"}, key.Name, errors.New("RBAC: access denied"))
			}
			return c.Get(ctx, key, obj, opts...)
		}}
	}
	failing := func(kind string) *interceptor.Funcs {
		return &interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if fmt.Sprintf("%T", obj) == kind {
				return errors.New("connection reset by peer")
			}
			return c.Get(ctx, key, obj, opts...)
		}}
	}
	notJSON := "{not json"
	for _, c := range []struct {
		name   string
		f      *interceptor.Funcs
		objs   []client.Object
		reason string // a prefix of the reason
	}{
		{"no record", nil, []client.Object{frontLease(runA, &freshLease)}, "the front's routing record is absent"},
		{"the launcher's empty record", nil, []client.Object{recordMap(nil), frontLease(runA, &freshLease)},
			"the front's routing record is empty: no front has written it since the launcher made it"},
		{"a record older than 10 minutes under a fresh Lease", nil, []client.Object{recordMap(recordJSON(runA, old)), frontLease(runA, &freshLease)},
			"the front's routing record is older than 10m0s: written at 2026-11-20T09:51:29Z"},
		{"another run's record", nil, []client.Object{recordMap(recordJSON(runB, fresh)), frontLease(runA, &freshLease)},
			"the front's routing record is of another run than the front that holds the heartbeat Lease"},
		{"a Lease with no run ID", nil, []client.Object{recordMap(recordJSON(runA, fresh)), frontLease("", &freshLease)},
			"the front's routing record is of another run than the front that holds the heartbeat Lease"},
		{"a fresh record under a stale Lease", nil, []client.Object{recordMap(recordJSON(runA, fresh)), frontLease(runA, &staleLease)},
			"the front's heartbeat Lease is stale: last renewed at 2026-11-20T10:00:59Z, longer ago than its duration of 30s"},
		{"a Lease never renewed", nil, []client.Object{recordMap(recordJSON(runA, fresh)), frontLease(runA, nil)},
			"the front's heartbeat Lease is stale: it has no renewTime"},
		{"no Lease", nil, []client.Object{recordMap(recordJSON(runA, fresh))}, "the front's heartbeat Lease is absent"},
		{"the record's read refused", forbidden("*v1.ConfigMap"), []client.Object{recordMap(recordJSON(runA, fresh)), frontLease(runA, &freshLease)},
			"the caller may not read the front's routing record"},
		{"the record's read failed", failing("*v1.ConfigMap"), []client.Object{recordMap(recordJSON(runA, fresh)), frontLease(runA, &freshLease)},
			"the front's routing record could not be read (connection reset by peer)"},
		{"the Lease's read refused", forbidden("*v1.Lease"), []client.Object{recordMap(recordJSON(runA, fresh)), frontLease(runA, &freshLease)},
			"the caller may not read the front's heartbeat Lease"},
		{"the Lease's read failed", failing("*v1.Lease"), []client.Object{recordMap(recordJSON(runA, fresh)), frontLease(runA, &freshLease)},
			"the front's heartbeat Lease could not be read (connection reset by peer)"},
		{"a record that is not JSON", nil, []client.Object{recordMap(&notJSON), frontLease(runA, &freshLease)},
			"the front's routing record cannot be read (the routing record is not JSON"},
		// The front's clock 20 s ahead of this one (#899): the record is 9m41s old at the command's clock, but 10m1s older
		// than the Lease's renewal by the front's own clock, so it is not current.
		{"a record more than 10 minutes older than the Lease's renewal, the front's clock ahead", nil,
			[]client.Object{recordMap(recordJSON(runA, now.Add(20*time.Second-10*time.Minute-time.Second))), frontLease(runA, ptr.To(now.Add(20*time.Second)))},
			"the front's routing record is older than 10m0s by the front's own clock: written at 2026-11-20T09:51:49Z, its heartbeat Lease renewed at 2026-11-20T10:01:50Z"},
		// More than 30 s ahead of this clock (HBEP-10, Inventory, amended 2026-12-29 for #899), by the Lease or by the record.
		{"a Lease renewed 31 s after the command's clock", nil, []client.Object{recordMap(recordJSON(runA, fresh)), frontLease(runA, ptr.To(now.Add(31*time.Second)))},
			"the front's clock is ahead of this one: its heartbeat Lease was renewed at 2026-11-20T10:02:01Z, more than 30s after the command's clock 2026-11-20T10:01:30Z"},
		{"a record written 31 s after the command's clock", nil, []client.Object{recordMap(recordJSON(runA, now.Add(31*time.Second))), frontLease(runA, &freshLease)},
			"the front's clock is ahead of this one: its routing record was written at 2026-11-20T10:02:01Z, more than 30s after the command's clock 2026-11-20T10:01:30Z"},
		// Two at once: the first of the order wins (routing.go).
		{"an old record of another run under a stale Lease", nil, []client.Object{recordMap(recordJSON(runB, old)), frontLease(runA, &staleLease)},
			"the front's heartbeat Lease is stale"},
		{"both reads refused", &interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*v1alpha1.ModelDeployment); ok {
				return c.Get(ctx, key, obj, opts...)
			}
			return apierrors.NewForbidden(schema.GroupResource{Resource: "x"}, key.Name, errors.New("RBAC: access denied"))
		}}, nil, "the caller may not read the front's routing record"},
	} {
		t.Run(c.name, func(t *testing.T) {
			inv := listWith(t, readerWith(t, c.f, append(withUIDs(world()), c.objs...)...))
			check := func(what string, f inventory.Fact) {
				t.Helper()
				if !f.IsUnknown() || !strings.HasPrefix(strings.TrimSuffix(strings.TrimPrefix(f.String(), "unknown ("), ")"), c.reason) {
					t.Errorf("%s: %v, want unknown with the reason %q", what, f, c.reason)
				}
			}
			check("the record", inv.RoutingRecord)
			for _, d := range inv.ModelDeployments {
				check(d.Name+"'s eligible count", d.EligibleInstances)
			}
			for _, in := range inv.Instances {
				check(in.Name+"'s routing", in.Routing)
			}
		})
	}
}

// The bounds are the HBEP's: a record exactly 10 minutes old is current, and so is one under a Lease renewed exactly 30 s
// ago; a record written after the command's clock (another host's clock ahead) is current, with its age not known.
func TestTheBoundsOfARecordAndALease(t *testing.T) {
	for _, c := range []struct {
		name             string
		written, renewed time.Time
		age              inventory.Fact
	}{
		{"a record exactly 10 minutes old", now.Add(-10 * time.Minute), now.Add(-time.Second), inventory.Span(10 * time.Minute)},
		{"a Lease renewed exactly 30 s ago", now.Add(-time.Second), now.Add(-30 * time.Second), inventory.Span(time.Second)},
		{"a record written after the command's clock", now.Add(5 * time.Second), now.Add(-time.Second), inventory.Unknown("the record's write time is after the command's clock")},
		// Within 30 s ahead of this clock is current (#899): the record's write time, and the Lease's renewTime.
		{"a record written exactly 30 s after the command's clock", now.Add(30 * time.Second), now.Add(-time.Second), inventory.Unknown("the record's write time is after the command's clock")},
		{"a Lease renewed exactly 30 s after the command's clock", now.Add(-5 * time.Second), now.Add(30 * time.Second), inventory.Span(5 * time.Second)},
		// Exactly 10 minutes older than the Lease's renewal, the front's clock 20 s ahead: current.
		{"a record exactly 10 minutes older than the Lease's renewal", now.Add(20*time.Second - 10*time.Minute), now.Add(20 * time.Second), inventory.Span(9*time.Minute + 40*time.Second)},
	} {
		t.Run(c.name, func(t *testing.T) {
			renewed := c.renewed
			rec := recordJSON(runA, c.written, entry("team", "uid-inst-a1", "inst-a1", "md-alice", true, true, false, ""))
			inv := listWith(t, readerWith(t, nil, append(withUIDs(world()), recordMap(rec), frontLease(runA, &renewed))...))
			if w := inventory.RecordWritten(c.written.UTC().Truncate(time.Second).Format(time.RFC3339), c.age); !reflect.DeepEqual(inv.RoutingRecord, w) {
				t.Errorf("the record's row is %v, want %v", inv.RoutingRecord, w)
			}
			if got := instanceRouting(t, inv, "inst-a1"); got.IsUnknown() {
				t.Errorf("inst-a1's routing is %v, want its entry", got)
			}
		})
	}
}
