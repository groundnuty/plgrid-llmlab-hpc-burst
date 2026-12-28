package lifecycle

// Keep on failure inside a one-off serving window (HBEP-7, The one-off serving window, During the window, as amended by
// #874): a windowed primary that fails with less of the window left than the start-to-ready time is not replaced, so no
// retry is planned and keep on failure doesn't hold its Allocation; with enough of the window left it is kept.

import (
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	afake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi/fake"
	pfake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider/fake"
)

// A 2 h window on a 72 h lease, keepOnFailure on the Provider. Staging takes 20 min, so the measured start-to-ready time
// is over 20 min, and restarts are fast (a restart does not stage again). The ready primary crash-loops until its ladder
// is spent (RestartLoop, with its job running): starting 20 min into the window, about 1 h 30 min of it is left when it
// fails, and its Allocation is kept; starting 1 h 40 min in, under 20 min is left, and it is released at once, unmarked.
func TestKeepOnFailureAWindowedPrimaryWithTooLittleWindowLeftIsNotKept(t *testing.T) {
	for _, c := range []struct {
		name  string
		after time.Duration
		kept  bool
	}{
		{"enough of the window left", 20 * time.Minute, true},
		{"too little of the window left", 100 * time.Minute, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			rg, _ := windowRig(t, "2h", nil, withMaxTime(72*time.Hour))
			var prov v1alpha1.Provider
			if err := rg.c.Get(rg.ctx, client.ObjectKey{Name: rigProvider}, &prov); err != nil {
				t.Fatal(err)
			}
			prov.Spec.KeepOnFailure = &v1alpha1.KeepOnFailure{}
			if err := rg.c.Update(rg.ctx, &prov); err != nil {
				t.Fatal(err)
			}
			rg.engine = func(string) afake.Engine { return afake.Engine{StagingDuration: 20 * time.Minute} }
			startUntil(rg, "md", time.Hour, "the first ready", func() bool { return rg.readyCount("md") == 1 })
			for range 8 {
				rg.batch.Enqueue(pfake.Script{QueueWait: 10 * time.Hour})
			}
			in := rg.instances("md")[0]
			alloc := in.Spec.AllocationRef.Name
			s2r := startToReady(rg.md("md"), v1alpha1.AcceleratorClass{GPUModel: rigGPU, CPUArch: rigArch})
			if s2r < 20*time.Minute {
				t.Fatalf("the measured start-to-ready time is %s, want over 20 min for the case to hold", s2r)
			}
			stepUntilClock(rg, in.Status.ReadyTime.Time.Add(c.after), 30*time.Second, nil)
			ag := rg.agentOf(alloc).agent
			for k := 0; k < 5; k++ {
				starts := len(ag.Starts())
				ag.CrashWorker(healthWorker, 1)
				healthUntilEvent(rg, in.Name, k, 3*time.Minute, startTick)
				if k < 4 {
					for len(ag.Starts()) == starts {
						startStep(rg, "md", startTick)
					}
				}
			}
			startUntil(rg, "md", 5*time.Minute, "the primary ended", func() bool { return ended(rg.instance(in.Name)) })
			got := rg.instance(in.Name)
			if got.Status.EndReason != v1alpha1.ReasonRestartLoop {
				t.Fatalf("the primary ended %q, want RestartLoop", got.Status.EndReason)
			}
			end := rg.md("md").Status.ServingWindow.End.Time
			left := end.Sub(got.Status.EndTime.Time)
			if (left >= s2r) != c.kept {
				t.Fatalf("%s of the window left at the failure against %s start-to-ready: the case needs it on the other side", left, s2r)
			}
			a, ok := rg.allocation(alloc)
			kept := ok && !allocReleased(rg, alloc) && a.Annotations[v1alpha1.AnnotationKeptAfterFailure] != ""
			if kept != c.kept {
				t.Errorf("with %s of the window left the Allocation is kept %v, want %v", left, kept, c.kept)
			}
		})
	}
}
