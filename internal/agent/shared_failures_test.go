package agent_test

// The two kinds of failure of a shared device (HBEP-259, phase 1, The agent: Two kinds of failure; amended
// 2026-12-30): a malformed share refuses the whole desired state, nothing of it applied and what runs kept running;
// a cap out of range fails only that worker's start, with its log naming the cause, while its co-tenant starts.

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// A named device with no share (shareBytes 0) is a malformed share: A runs alone on device 0, then a desired state
// lists A and B, B naming device 0 with no share. The agent logs the refusal once, naming it, and acts on none of that
// desired state: in every report, the ones sent after the refusal was logged included, B is never listed, nothing of
// B is pulled or started, and A keeps its process. Fails a named device with no share run as an uncapped engine on
// that device, and a refusal of the malformed Instance alone that still applies the rest.
func TestANamedDeviceWithNoShareRefusesTheWholeDesiredState(t *testing.T) {
	h := newHarness(t, harnessOptions{hub: listHub(), gpus: []agentapi.GPU{{Index: 0, Name: "A100", MemoryMiB: 81920}}})
	a := shEntry{entryA(""), shDev(0), 40 * shGiB, shDigestA}
	h.set(h.sharedState(a))
	r := h.waitReport("A running", 30*time.Second, listRunning(lUIDA))
	pidA := listWorker0(listInst(r, lUIDA)).PID

	h.set(h.sharedState(a, shEntry{entryB(""), shDev(0), 0, shDigestB}))
	// The desired state is either refused, and says so in the log, or applied, and B shows in a report.
	listsB := func() bool {
		return slices.ContainsFunc(h.backend.Reports(hAllocUID), func(r agentapi.Report) bool { return slices.Contains(listUIDs(r), lUIDB) })
	}
	eventually(t, 30*time.Second, "the refusal logged, or B listed", func() bool {
		return strings.Contains(h.logs.String(), "it names device 0 and has no share") || listsB()
	})
	if listsB() {
		t.Fatalf("a report lists B, whose desired state names device 0 with no share: the malformed desired state was applied")
	}
	n := len(h.backend.Reports(hAllocUID))
	eventually(t, 30*time.Second, "two more reports after the refusal", func() bool { return len(h.backend.Reports(hAllocUID)) >= n+2 })
	if c := strings.Count(h.logs.String(), "it names device 0 and has no share"); c != 1 {
		t.Errorf("the refusal was logged %d times, want once", c)
	}
	for _, r := range h.backend.Reports(hAllocUID) {
		if slices.Contains(listUIDs(r), lUIDB) {
			t.Fatalf("a report lists B, whose desired state is malformed: %v", listUIDs(r))
		}
	}
	for _, r := range reportsFrom(h, listRunning(lUIDA)) {
		if w := listWorker0(listInst(r, lUIDA)); w == nil || w.Phase != agentapi.PartRunning || w.PID != pidA {
			t.Fatalf("A's engine is %+v after the malformed desired state: want still running as process %d", w, pidA)
		}
	}
	if n := h.pullsOf(shDigestB); n != 0 {
		t.Errorf("B's image was pulled %d times: something of the malformed desired state was applied", n)
	}
	if n := len(h.execs()); n != 1 {
		t.Errorf("%d engines ran, want A's alone", n)
	}
}

// A cap out of range fails only that worker's start (The cap: "one that rounds down to 0, one above 1, or one on a
// device registered with no memory"): A's share of device 0 makes such a cap, B's is 30 GiB of 81,920 MiB on the same
// device. A's worker is reported exited with the start-failure code, 127, its log naming the cause, and no engine of
// A runs; B's engine runs, capped at 0.375. Fails a cap out of range run uncapped or clamped, and a failed start that
// holds its co-tenant back.
func TestACapOutOfRangeFailsThatWorkersStartAloneWhileItsCoTenantStarts(t *testing.T) {
	const MiB = int64(1) << 20
	for _, c := range []struct {
		name      string
		deviceMiB int64
		shareA    int64
		why       string
	}{
		{"above 1: one byte more than the device", 81920, 81920*MiB + 1, "more than the device's registered 81920 MiB"},
		{"rounding down to 0: 8589934 bytes of 81920 MiB", 81920, 8589934, "rounds down to a cap of 0"},
		{"a device registered with no memory", 0, 30 * shGiB, "registered no memory"},
	} {
		t.Run(c.name, func(t *testing.T) {
			gpus := []agentapi.GPU{{Index: 0, Name: "A100", MemoryMiB: c.deviceMiB}, {Index: 1, Name: "A100", MemoryMiB: 81920}}
			h := newHarness(t, harnessOptions{hub: listHub(), gpus: gpus})
			a := shEntry{entryA(""), shDev(0), c.shareA, shDigestA}
			// B shares A's device when that device has memory to cap it by, else it is on device 1.
			devB := shDev(0)
			if c.deviceMiB == 0 {
				devB = shDev(1)
			}
			b := shEntry{entryB(""), devB, 30 * shGiB, shDigestB}
			h.set(h.sharedState(a, b))
			r := h.waitReport("B running and A's worker exited", 30*time.Second, func(r agentapi.Report) bool {
				w := listWorker0(listInst(r, lUIDA))
				return listRunning(lUIDB)(r) && w != nil && w.Phase == agentapi.PartExited
			})
			w := listWorker0(listInst(r, lUIDA))
			if w.ExitCode == nil || *w.ExitCode != 127 || !strings.Contains(w.LogTail, c.why) {
				t.Errorf("A's worker: exit %v, log tail %q; want 127 and a log naming %q", w.ExitCode, w.LogTail, c.why)
			}
			eventually(t, 30*time.Second, "B's exec recorded", func() bool { return len(h.execs()) >= 1 })
			execs := h.execs()
			if len(execs) != 1 {
				t.Fatalf("%d engines ran, want B's alone", len(execs))
			}
			if got := execs[0].Argv[len(execs[0].Argv)-1]; got != "--gpu-memory-utilization=0.375" {
				t.Errorf("B's engine's last argument is %q, want its cap --gpu-memory-utilization=0.375", got)
			}
		})
	}
}
