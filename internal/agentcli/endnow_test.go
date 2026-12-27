package agentcli

import (
	"context"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// endNowMD is a ModelDeployment of the test namespace with the given end time (nil for none).
func endNowMD(end *time.Time) *v1alpha1.ModelDeployment {
	md := &v1alpha1.ModelDeployment{ObjectMeta: metav1.ObjectMeta{Namespace: testNS, Name: "m"}, Spec: v1alpha1.ModelDeploymentSpec{Instances: 1}}
	if end != nil {
		e := metav1.NewTime(*end)
		md.Spec.EndTime = &e
	}
	return md
}

func (w *world) md(name string) *v1alpha1.ModelDeployment {
	w.t.Helper()
	var md v1alpha1.ModelDeployment
	if err := w.store.Get(context.Background(), client.ObjectKey{Namespace: testNS, Name: name}, &md); err != nil {
		w.t.Fatal(err)
	}
	return &md
}

// hpcburst end --now (HBEP-7, The recorded end; HBEP-10, The first commands): on a serving deployment with no end time,
// or one ahead, it writes now, one update and no Operation. It fails an end that moves the time later and one that makes
// an Operation.
func TestEndNowWritesNowAndNoOperation(t *testing.T) {
	later := t0.Add(24 * time.Hour)
	for _, c := range []struct {
		name string
		end  *time.Time
	}{{"no end time", nil}, {"an end time a day ahead", &later}} {
		t.Run(c.name, func(t *testing.T) {
			w := newWorld(t, []client.Object{endNowMD(c.end)})
			if code := w.run("", "end", "m", "--now", "-n", testNS); code != exitOK {
				t.Fatalf("exit %d, stderr %q", code, w.errs.String())
			}
			md := w.md("m")
			if md.Spec.EndTime == nil || !md.Spec.EndTime.Time.Equal(t0) {
				t.Errorf("spec.endTime %v, want now, %s", md.Spec.EndTime, t0.Format(time.RFC3339))
			}
			if got := w.writes(); len(got) != 1 || got[0] != "update *v1alpha1.ModelDeployment" {
				t.Errorf("writes %v, want the one update of the ModelDeployment", got)
			}
			if ops := w.operations(); len(ops) != 0 {
				t.Errorf("Operations %v, want none", ops)
			}
			if !strings.Contains(w.out.String(), "spec.endTime set to "+t0.Format(time.RFC3339)) {
				t.Errorf("stdout %q", w.out.String())
			}
		})
	}
}

// On a deployment whose end is recorded, whose end time an agent moved a day later (ignored), it writes nothing; and on
// one whose spec.endTime is past while nothing is recorded (the controller stopped), it writes nothing either. It fails
// an end --now that ignores the record, and one that moves a past end time to now.
func TestEndNowWritesNothingOnAnEndedDeployment(t *testing.T) {
	later, past := t0.Add(24*time.Hour), t0.Add(-time.Hour)
	recorded := endNowMD(&later)
	recorded.Status.Ended = &v1alpha1.EndRecord{Time: metav1.NewTime(t0.Add(-2 * time.Hour)), Reason: v1alpha1.EndRecordEndTime}
	for _, c := range []struct {
		name string
		md   *v1alpha1.ModelDeployment
		want string
	}{
		{"the end recorded, the end time moved later", recorded, "its end was recorded at 2026-11-20T08:00:00Z"},
		{"the end time past, nothing recorded", endNowMD(&past), "its spec.endTime 2026-11-20T09:00:00Z has passed"},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newWorld(t, []client.Object{c.md})
			before := w.md("m").ResourceVersion
			if code := w.run("", "end", "m", "--now", "-n", testNS); code != exitOK {
				t.Fatalf("exit %d, stderr %q", code, w.errs.String())
			}
			if got := w.writes(); len(got) != 0 {
				t.Errorf("writes %v, want none", got)
			}
			if rv := w.md("m").ResourceVersion; rv != before {
				t.Errorf("resourceVersion %s, want %s unchanged", rv, before)
			}
			if !strings.Contains(w.out.String(), c.want) || !strings.Contains(w.out.String(), "nothing was written") {
				t.Errorf("stdout %q, want %q and that nothing was written", w.out.String(), c.want)
			}
		})
	}
}

// The write carries the resourceVersion it read: an edit made since fails it, and the command says so. It refuses the
// flags of an Operation beside --now.
func TestEndNowConflictAndFlags(t *testing.T) {
	// A concurrent edit lands between the command's read and its write: the store's resourceVersion moves on, and the
	// command's update, carrying the one it read, is refused by the store itself. An update that dropped the
	// resourceVersion would succeed here and write over the edit.
	edited, sentRV := false, ""
	w := newWorld(t, []client.Object{endNowMD(nil)}, interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if md, ok := obj.(*v1alpha1.ModelDeployment); ok && !edited {
				edited, sentRV = true, md.ResourceVersion
				var cur v1alpha1.ModelDeployment
				if err := c.Get(ctx, client.ObjectKeyFromObject(md), &cur); err != nil {
					return err
				}
				cur.Spec.Instances = 2 // a person's edit, made after the command read the deployment
				if err := c.Update(ctx, &cur); err != nil {
					return err
				}
			}
			return c.Update(ctx, obj, opts...)
		},
	})
	readRV := w.md("m").ResourceVersion
	if code := w.run("", "end", "m", "--now", "-n", testNS); code != exitFail || !strings.Contains(w.errs.String(), "changed since it was read, so nothing was written") {
		t.Errorf("exit %d, stderr %q; want the conflict reported", code, w.errs.String())
	}
	if sentRV != readRV {
		t.Errorf("the update carried resourceVersion %q, want %q, the one it read: the precondition", sentRV, readRV)
	}
	if md := w.md("m"); md.Spec.EndTime != nil || md.Spec.Instances != 2 {
		t.Errorf("after the refused write: endTime %v, instances %d; want no end time and the person's 2 kept", md.Spec.EndTime, md.Spec.Instances)
	}
	for _, extra := range [][]string{{"--delete"}, {"--key", "op-k"}, {"--purpose", "done"}} {
		w := newWorld(t, []client.Object{endNowMD(nil)})
		if code := w.run("", append([]string{"end", "m", "--now", "-n", testNS}, extra...)...); code != exitUsage || len(w.writes()) != 0 {
			t.Errorf("--now %v: exit %d, writes %v; want a usage error and nothing written", extra, code, w.writes())
		}
	}
}
