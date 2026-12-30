package livechecks

// The dry run's queue estimate ("queue estimate: a start in about ...") reads sbatch --test-only's start without the
// scheduler's time zone getting into it. On Sano (29 Dec 2026) sbatch printed the start in the scheduler's local time
// (Europe/Warsaw, an hour east of UTC in winter) and the login shell's `date -d` read that time, which has no zone marker, in
// its own zone: every estimate was off by exactly the offset, "about 0d 1h 0m" for a job that started within 3 s and "4d 5h"
// for a worst case of "4d 4h". The stub reproduces that with two zones the test names, never the test host's: the scheduler's
// (STUB_SLURM_TZ, the zone sbatch prints in) and the shell's that runs the remote script (TZ), which differ. Both are POSIX TZ
// strings: they need no tz database, which a test container may lack, where a named zone would silently become UTC. A same-zone
// pair could not show the bug, since `date -d` in the zone sbatch printed in is right.
//
// The stub's start is 95430 s (1 d 2 h 30 m 30 s) from its own now. The expected estimate is written out here, not computed by
// the script's conversion or by anything like it; the 30 s over the whole minute absorbs the time between the stub's clock read
// and the script's.

import "testing"

func TestTheQueueEstimateDoesNotReadTheSchedulersZoneAsTheShells(t *testing.T) {
	const want = "conformance-helios-gh200: queue estimate: a start in about 1d 2h 30m\n"
	for _, c := range []struct{ name, shellTZ, slurmTZ, ignoresFormat string }{
		// Sano's case: the scheduler an hour east of the shell. The old reading gave 1d 3h 30m.
		{"scheduler one hour east of the shell", "UTC0", "<+01>-1", ""},
		// The other direction, so that no sign is assumed. The old reading gave 0d 21h 30m.
		{"scheduler five hours west of the shell", "UTC0", "<-05>5", ""},
		// A site that ignores SLURM_TIME_FORMAT prints the default form, read in the shell's own zone, which here is the scheduler's.
		{"a site that ignores the time format, one zone", "<+01>-1", "", "1"},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newWorld(t)
			w.useStubGo()
			extra := []string{"TZ=" + c.shellTZ, "STUB_TESTONLY_START_IN=95430", "STUB_SLURM_TZ=" + c.slurmTZ, "STUB_TESTONLY_IGNORES_FORMAT=" + c.ignoresFormat}
			res := w.run(extra, "--run", "conformance-helios-gh200")
			if res.code != 4 {
				t.Fatalf("exit %d, want 4 (a dry run ends at the estimate):\n%s", res.code, res.out)
			}
			w.contains(res, want)
			w.noSubmit()
		})
	}
}
