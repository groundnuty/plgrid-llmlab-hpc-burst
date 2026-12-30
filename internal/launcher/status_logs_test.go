package launcher

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// sparse makes path a file of size bytes that takes no disk: status reads sizes, never content.
func sparse(t *testing.T, path string, size int64) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := f.Truncate(size); err != nil {
		t.Fatal(err)
	}
}

// TestStatusNamesAnOverdueRotation: a k3s.log one byte over 100 MiB, whose rotation was skipped under the
// floor, is named "log rotation overdue: k3s.log 100.0 MiB, 20.0 GiB free", with the logs directory's
// total and its largest live log (audit.log at 150 MiB, larger, is a live log too; a rotated file of
// 300 MiB is not). The health and the reasons are those of the same host without the overdue log, healthy
// on a fake healthy host and unhealthy on a host whose k3s is gone, so the exit code, which follows the
// health alone, is unchanged; and the line clears once the log is under the cap.
func TestStatusNamesAnOverdueRotation(t *testing.T) {
	free := 20 * testGiB
	space := &fakeSpace{f: func(int) (int64, int64) { return free, 2000 * testGiB }} // under the 20 GiB floor: 1% of 2,000 GiB
	type outcome struct {
		health  string
		reasons []string
		logs    *LogsReport
	}
	for _, c := range []struct {
		name  string
		state func(t *testing.T) layout
	}{
		{"a healthy host", func(t *testing.T) layout { return newFakeHost(t).l }},
		{"a host whose k3s is gone", func(t *testing.T) layout {
			cmd := startBystander(t, "sleep", "300")
			rec, _ := newRec("k3s", cmd.Process.Pid)
			killAndWaitExited(t, rec)
			return statusFixture(t, rec, Ports{API: 1, HTTPS: 2, KCM: 3, LB: 4})
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			l := c.state(t)
			if err := os.MkdirAll(l.logDir(), 0o700); err != nil {
				t.Fatal(err)
			}
			sparse(t, l.logFile(), 100*testMiB+1)
			sparse(t, l.auditLog(), 150*testMiB)
			sparse(t, filepath.Join(l.logDir(), "k3s.log.20261228T000000Z.gz"), 300*testMiB)
			sparse(t, l.supervisorLog(), 10*testKiB)
			// The rotation is skipped: the free space is under the floor.
			r := logRotator{space: space, now: fixedClock(rotationT0)}.filled(io.Discard)
			if rot, err := r.rotate(context.Background(), l.logFile(), false); err == nil || rot != nil {
				t.Fatalf("rotate = %+v, %v; want a skip under the floor", rot, err)
			}
			status := func() outcome {
				rep, err := Status(context.Background(), StatusOptions{StateDir: l.dir, NoAPI: true, NoGCProbe: true, logSpace: space})
				if err != nil {
					t.Fatal(err)
				}
				return outcome{rep.Health, rep.Reasons, rep.Logs}
			}
			over := status()
			if over.logs == nil {
				t.Fatal("status reports no logs")
			}
			want := []string{
				"logs: 550.0 MiB in " + l.logDir() + ", largest live log audit.log 150.0 MiB",
				"log rotation overdue: k3s.log 100.0 MiB, 20.0 GiB free",
			}
			if got := over.logs.Lines(); !slices.Equal(got, want) {
				t.Errorf("lines\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
			b, err := json.Marshal(over.logs)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(b), `"rotation_overdue":[{"name":"k3s.log","bytes":104857601}]`) {
				t.Errorf("JSON %s", b)
			}
			sparse(t, l.logFile(), 100*testMiB) // at the cap, not over it
			under := status()
			if len(under.logs.Overdue) != 0 || len(under.logs.Lines()) != 1 {
				t.Errorf("a log at the cap is still overdue: %v", under.logs.Lines())
			}
			if over.health != under.health || !slices.Equal(over.reasons, under.reasons) {
				t.Errorf("the overdue log changed the health: %s %v, and without it %s %v", over.health, over.reasons, under.health, under.reasons)
			}
			if wantHealth := map[string]string{"a healthy host": Healthy, "a host whose k3s is gone": Unhealthy}[c.name]; over.health != wantHealth {
				t.Errorf("health %s %v, want %s", over.health, over.reasons, wantHealth)
			}
		})
	}
}

// TestStatusOfAStoppedHostPrintsNoLogs: a state directory without a record says only that it is stopped,
// as the operator's guide shows it, logs or not.
func TestStatusOfAStoppedHostPrintsNoLogs(t *testing.T) {
	l, err := newLayout(shortDir(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(l.logDir(), 0o700); err != nil {
		t.Fatal(err)
	}
	sparse(t, l.logFile(), 200*testMiB)
	rep, err := Status(context.Background(), StatusOptions{StateDir: l.dir, logSpace: plenty()})
	if err != nil || rep.Health != Stopped || rep.Logs != nil {
		t.Fatalf("status %+v, %v; want stopped with no logs", rep, err)
	}
}
