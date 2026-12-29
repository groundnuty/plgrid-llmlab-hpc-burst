package livechecks

// The two safety rules of PR 809's review on the shared Athena login node, held through the script with the stubs.
//
// Point 1: the run's own stack is stopped BEFORE its jobs are cancelled. The launcher detaches its supervisor, so a test that a timeout or a signal stopped never ran
// its Go cleanup, and the controller of the run is still running: it can submit another job, and reopen relays, after the cancel by tag. The test writes the stack's
// state directory to its record directory before it starts the stack (internal/alpha, StackStateFile) and the script runs `hpcburst down` on that directory, waits for
// it, and only then cancels by tag; every stack row's path is the same code, so each is run here.
//
// Point 2: a run that was stopped, or left a submission it could not settle, may have a submission still in flight (the Provider's submit and release can land inside
// the profiles' inflightWindow of 5 minutes, profiles/athena-now.yaml:72), and on plgrid-now a late job takes the owner's one-job slot. The cleanup cancels by the run's
// OWN tag and re-reads until none is listed for at least that window, and fails if one still is.

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"sigs.k8s.io/yaml"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/alpha"
)

// stackRowsOfEveryKind are the stack rows the cleanup serves, one of each flow: the handover, row A, the tunnel hour, Row 1 and the Athena baseline.
var stackRowsOfEveryKind = []string{"alpha-athena-handover", "alpha-athena-now-serve", "tunnel-hour-athena", "beta-sano-llmlab-baseline", "beta-athena-now-llmlab-baseline"}

const downAnnounced = "cleanup: the run's own stack was stopped (hpcburst down) before its jobs were cancelled"

// A run stopped by a signal, a panic or a timeout leaves its stack named in its record directory: the script stops that stack, then cancels the job by its tag, on every
// stack row. The order is read from the stubs' events: the down comes before the first scancel.
func TestTheRunsOwnStackIsStoppedBeforeItsJobsAreCancelled(t *testing.T) {
	for _, row := range stackRowsOfEveryKind {
		for _, mode := range []string{"stack-die", "stack-timeout", "stack-sleep"} {
			t.Run(row+"/"+mode, func(t *testing.T) {
				w := newAlphaWorld(t)
				var out string
				if mode == "stack-sleep" {
					if hostDialedOnly(row) {
						hostDialed(w)
					}
					cmd, buf := w.start([]string{"STUB_ALPHA_MODE=stack-sleep"}, "--run", row, "--yes")
					w.waitFor("started")
					w.signal(cmd, syscall.SIGTERM)
					_ = w.waitStopped(cmd, buf)
					w.noLeak(buf.String())
					out = buf.String()
				} else {
					if hostDialedOnly(row) {
						hostDialed(w)
					}
					res := w.run([]string{"STUB_ALPHA_MODE=" + mode}, "--run", row, "--yes")
					if res.code != 1 {
						t.Fatalf("exit %d, want 1:\n%s", res.code, res.out)
					}
					w.noLeak(res.out)
					out = res.out
				}
				if !strings.Contains(out, downAnnounced) || !strings.Contains(out, "cleanup: left behind 0 (cancelled 1)") {
					t.Errorf("the output lacks the stop of the stack or the cancel:\n%s", out)
				}
				ev := w.events()
				down, cancel := index(ev, "hpcburst down", 1), index(ev, "scancel", 1)
				if down < 0 || cancel < 0 || down > cancel {
					t.Errorf("the stack's down is event %d and the first cancel event %d: the stack must be stopped first:\n%s", down, cancel, strings.Join(ev, "\n"))
				}
				if n := len(regexp.MustCompile(`(?m)^hpcburst down$`).FindAllString(strings.Join(ev, "\n"), -1)); n != 1 {
					t.Errorf("the stack was stopped %d times, want once", n)
				}
				argv := strings.TrimSpace(w.stateFile("down-argv"))
				if want := "down --state-dir " + filepath.Join(w.state, "stack", "st"); argv != want {
					t.Errorf("the down was run as %q, want exactly %q: the run's own state directory alone", argv, want)
				}
			})
		}
	}
}

// stubK3s is the stack's own k3s in LIVE_BIN_DIR, as the cleanup runs it: kubectl alone. It records each call and the K3S_DATA_DIR and KUBECONFIG it
// was given, and stands for the stack's API with one Allocation in it, its job still running, whose deployment's delete alone would drain it for long
// past the release's bound. The Allocation goes, its job cancelled, its files removed and its finalizer lifted, only once it is deleted directly: on the
// STUB_ALLOC_READS-th read after that delete (3 unless set), and only while the stack is up, since once its down has run the controllers are stopped and
// it never goes. STUB_K3S_FAIL fails every read, STUB_K3S_DELETE_FAIL the deployments' delete, STUB_K3S_ALLOC_DELETE_FAIL the Allocations'.
const stubK3s = `#!/bin/bash
printf 'k3s %s\n' "$*" >> "$STUB_STATE/events"
printf 'K3S_DATA_DIR=%s KUBECONFIG=%s\n' "${K3S_DATA_DIR:-unset}" "${KUBECONFIG:-unset}" >> "$STUB_STATE/k3s-env"
[ "$1" = kubectl ] || exit 2
up() { ! grep -qx "hpcburst down" "$STUB_STATE/events"; }
case "$2 $3" in
  "delete modeldeployments."*) [ -z "${STUB_K3S_DELETE_FAIL:-}" ] || exit 1
          echo 'modeldeployment.hpcburst.groundnuty.github.io "alpha-seedmd" deleted' ;;
  "delete allocations."*) [ -z "${STUB_K3S_ALLOC_DELETE_FAIL:-}" ] || exit 1
          # The delete path removes each Allocation's directory at the provider, its agent's log with it.
          up && rm -rf "$STUB_STATE"/scratch-*/alloc
          up && [ ! -f "$STUB_STATE/alloc-deleted" ] && touch "$STUB_STATE/alloc-deleted"
          echo 'allocation.hpcburst.groundnuty.github.io "alpha-seedalloc-x7k2p" deleted' ;;
  "get allocations."*) [ -z "${STUB_K3S_FAIL:-}" ] || { echo "The connection to the server 127.0.0.1:29706 was refused" >&2; exit 1; }
       n=0
       if [ -f "$STUB_STATE/alloc-deleted" ] && up; then
         n=$(( $(cat "$STUB_STATE/alloc-reads" 2>/dev/null || echo 0) + 1 )); echo "$n" > "$STUB_STATE/alloc-reads"
       fi
       if [ "$n" -eq 0 ] || [ "$n" -lt "${STUB_ALLOC_READS:-3}" ]; then echo "allocation.hpcburst.groundnuty.github.io/alpha-seedalloc-x7k2p"; fi ;;
  *) exit 2 ;;
esac
`

// useStubK3s puts stubK3s where the alpha settings' LIVE_BIN_DIR has k3s.
func (w *world) useStubK3s() {
	w.t.Helper()
	write(w.t, filepath.Join(w.dir, "bindir", "k3s-1.36.5", "k3s"), stubK3s, 0o755)
}

const allocationsGone = "cleanup: the run's deployments and then its Allocations were deleted, and the Allocations are gone, their files removed at the provider, before its stack was stopped"

// The run's Allocations go BEFORE its stack is stopped (internal/alpha, allocsleft.go): a down while an Allocation is in its delete path, or never
// released, stops the controllers before its files at the provider are removed, and the run's stack is thrown away. A stopped run leaves its stack up,
// its deployment and its running job with it; the script deletes the run's deployments, then its Allocations directly, through the stack's own API, with
// the stack's own k3s, K3S_DATA_DIR and KUBECONFIG, waits until no Allocation is left, and only then runs the down, then the cancel. The stub's
// Allocation goes only once deleted directly, on the third read after that, and never once the down has run: a script that stopped the stack first, or
// deleted only the deployments, would read it there for ever. Every stack row's path is the same code.
func TestTheRunsAllocationsGoBeforeItsStackIsStopped(t *testing.T) {
	for _, row := range stackRowsOfEveryKind {
		t.Run(row, func(t *testing.T) {
			w := newAlphaWorld(t)
			if hostDialedOnly(row) {
				hostDialed(w)
			}
			w.useStubK3s()
			// Three reads at no pause; a bound of 20 s (not the 240 s default) so that a script that never sees the Allocation go fails here, not at
			// the package's deadline.
			res := w.run([]string{"STUB_ALPHA_MODE=stack-die", "LIVE_ALLOCATIONS_POLL_SECONDS=0", "LIVE_ALLOCATIONS_GONE_SECONDS=20"}, "--run", row, "--yes")
			if res.code != 1 {
				t.Fatalf("exit %d, want 1:\n%s", res.code, res.out)
			}
			w.noLeak(res.out)
			w.contains(res, allocationsGone, downAnnounced, "cleanup: left behind 0 (cancelled 1)")
			if strings.Contains(res.out, "alpha-seed") {
				t.Errorf("the output names an Allocation or a deployment:\n%s", res.out)
			}
			ev := w.events()
			md, alloc := index(ev, "k3s kubectl delete modeldeployments.", 1), index(ev, "k3s kubectl delete allocations.", 1)
			third, down, cancel := index(ev, "k3s kubectl get", 3), index(ev, "hpcburst down", 1), index(ev, "scancel", 1)
			if md < 0 || alloc < 0 || third < 0 || down < 0 || cancel < 0 || !(md < alloc && alloc < third && third < down && down < cancel) {
				t.Errorf("the deployments' delete is event %d, the Allocations' first delete %d, the third read of the Allocations %d, the down %d and the first cancel %d: want them in that order:\n%s",
					md, alloc, third, down, cancel, strings.Join(ev, "\n"))
			}
			for i, want := range map[int]string{md: "k3s kubectl delete modeldeployments.hpcburst.groundnuty.github.io --all --all-namespaces --wait=false",
				alloc: "k3s kubectl delete allocations.hpcburst.groundnuty.github.io --all --all-namespaces --wait=false"} {
				if i >= 0 && ev[i] != want {
					t.Errorf("a delete was %q, want %q", ev[i], want)
				}
			}
			if index(ev, "k3s kubectl get", 4) >= 0 {
				t.Errorf("the Allocations were read again after they were gone:\n%s", strings.Join(ev, "\n"))
			}
			st := filepath.Join(w.state, "stack", "st")
			want := "K3S_DATA_DIR=" + filepath.Join(st, "data") + " KUBECONFIG=" + filepath.Join(st, "kubeconfig")
			for _, l := range lines(w.stateFile("k3s-env")) {
				if l != want {
					t.Errorf("k3s ran with %q, want %q: the stack's own data directory and kubeconfig, never the host's", l, want)
				}
			}
		})
	}
}

// What the release says when it cannot tell the Allocations went, each a failure that says an Allocation's files may be left at the provider and
// never names one, with the stack stopped and the jobs cancelled all the same: an Allocation still there at the bound (the down comes after the
// release's last read); an API whose every read fails, which tells nothing; a deployments' delete that fails, and an Allocations' delete that fails,
// which wait for nothing; and a stack with no kubeconfig, whose API the release cannot reach, which runs no k3s.
func TestAnAllocationTheReleaseCannotSeeGoIsSaid(t *testing.T) {
	const row = "alpha-athena-now-serve"
	for _, c := range []struct {
		name  string
		env   []string
		want  string
		reads bool // the release read the Allocations
		noK3s bool // the release ran no k3s
	}{
		{"one still there at the bound", []string{"STUB_ALLOC_READS=100000"},
			"cleanup: 1 of the run's Allocations remained 2s after they were deleted, so an Allocation's files may be left at the provider: its stack is stopped all the same", true, false},
		{"an API that cannot be read", []string{"STUB_K3S_FAIL=1"},
			"cleanup: the run's Allocations could not be deleted or read through its stack's API before the stack was stopped (the output is in the record directory), so an Allocation's files may be left at the provider", true, false},
		{"an Allocations' delete that fails", []string{"STUB_K3S_ALLOC_DELETE_FAIL=1"},
			"cleanup: the run's Allocations could not be deleted or read through its stack's API before the stack was stopped (the output is in the record directory), so an Allocation's files may be left at the provider", false, false},
		{"a deployments' delete that fails", []string{"STUB_K3S_DELETE_FAIL=1"},
			"cleanup: the run's deployments could not be deleted through its stack's API before the stack was stopped (the output is in the record directory), so an Allocation's files may be left at the provider", false, false},
		{"a stack with no kubeconfig", []string{"STUB_NO_KUBECONFIG=1"},
			"cleanup: the run's Allocations could not be released before its stack was stopped (the stack's k3s or its kubeconfig is not there), so an Allocation's files may be left at the provider", false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newAlphaWorld(t)
			w.useStubK3s()
			env := append([]string{"STUB_ALPHA_MODE=stack-die", "LIVE_ALLOCATIONS_GONE_SECONDS=2", "LIVE_ALLOCATIONS_POLL_SECONDS=1"}, c.env...)
			res := w.run(env, "--run", row, "--yes")
			if res.code != 1 {
				t.Fatalf("exit %d, want 1:\n%s", res.code, res.out)
			}
			w.noLeak(res.out)
			w.contains(res, c.want, downAnnounced, "cleanup: left behind 0 (cancelled 1)")
			if strings.Contains(res.out, allocationsGone) || strings.Contains(res.out, "alpha-seed") {
				t.Errorf("the output says the Allocations went, or names one:\n%s", res.out)
			}
			ev := w.events()
			last, down := -1, index(ev, "hpcburst down", 1)
			for i, e := range ev {
				if strings.HasPrefix(e, "k3s ") {
					last = i
				}
			}
			if down < 0 || last > down {
				t.Errorf("the release's last k3s call is event %d and the down %d: the down comes after it:\n%s", last, down, strings.Join(ev, "\n"))
			}
			if got := index(ev, "k3s kubectl get", 1) >= 0; got != c.reads {
				t.Errorf("the release read the Allocations: %t, want %t:\n%s", got, c.reads, strings.Join(ev, "\n"))
			}
			if c.noK3s && last >= 0 {
				t.Errorf("the release ran k3s with no kubeconfig to give it:\n%s", strings.Join(ev, "\n"))
			}
		})
	}
}

// The release's bound is the longest of the test's own close's (internal/alpha, MaxAllocationsGoneWait, each profile's KillWait, epilog, lostGrace
// or inflightWindow and passes), so that it holds whichever row was stopped: read from the script and the package, never written beside the script's
// number.
func TestTheReleasesBoundIsTheClosesWait(t *testing.T) {
	b, err := os.ReadFile(scriptPath(t))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^ALLOCATIONS_GONE_SECONDS=\$\{LIVE_ALLOCATIONS_GONE_SECONDS:-(\d+)\}$`).FindSubmatch(b)
	if m == nil {
		t.Fatal("the script has no ALLOCATIONS_GONE_SECONDS default")
	}
	seconds, _ := strconv.Atoi(string(m[1]))
	got := time.Duration(seconds) * time.Second
	if got != alpha.MaxAllocationsGoneWait {
		t.Errorf("the script's release waits %s for the run's Allocations, the longest of the test's closes %s", got, alpha.MaxAllocationsGoneWait)
	}
	for _, r := range builtRows() {
		if r.AllocationsGoneWait() > got {
			t.Errorf("%s: its close waits %s for its Allocations, over the script's %s", r.Name, r.AllocationsGoneWait(), got)
		}
	}
}

// A stopped run's agents' logs are kept BEFORE the release deletes its Allocations, whose directories at the provider hold them (the delta review of
// #903): the stub's Allocation directory holds the run's job's standard error, alloc/<tag>/job.err under the login node's $SCRATCH, and the stub k3s's
// delete of the Allocations removes it, as the delete path does. The script copies it into the record directory's evidence directory first, mode 600,
// says so by count and names neither the tag nor the path.
func TestAStoppedRunsAgentLogsAreKeptBeforeTheRelease(t *testing.T) {
	const row, tag, log = "alpha-athena-now-serve", "hb-alphaleft-aaaaaaaaaaaa", "agent: the image staged and verified\nagent: the engine started\n"
	w := newAlphaWorld(t)
	w.useStubK3s()
	write(t, filepath.Join(w.state, "scratch-athena", "alloc", tag, "job.err"), log, 0o600)
	res := w.run([]string{"STUB_ALPHA_MODE=stack-die", "LIVE_ALLOCATIONS_POLL_SECONDS=0", "LIVE_ALLOCATIONS_GONE_SECONDS=20"}, "--run", row, "--yes")
	if res.code != 1 {
		t.Fatalf("exit %d, want 1:\n%s", res.code, res.out)
	}
	w.noLeak(res.out)
	w.contains(res, "cleanup: kept 1 agent log(s) of the run's Allocations in the record directory before their release (0 not there; 0 could not be read)", allocationsGone, downAnnounced)
	if strings.Contains(res.out, tag) || strings.Contains(res.out, "job.err") {
		t.Errorf("the output names the run's tag or the log's path:\n%s", res.out)
	}
	kept, _ := filepath.Glob(filepath.Join(w.out(), row+"-*", "evidence", "agent-*.log"))
	if len(kept) != 1 {
		t.Fatalf("the record directory keeps %d agent logs, want 1: %v", len(kept), kept)
	}
	b, err := os.ReadFile(kept[0])
	if err != nil || string(b) != log {
		t.Errorf("the kept agent log is %q (%v), want the job's standard error as it was before the release, %q", b, err, log)
	}
	if fi, err := os.Stat(kept[0]); err != nil || fi.Mode().Perm() != 0o600 {
		t.Errorf("the kept agent log's mode: %v %v, want 600", fi, err)
	}
}

// Where the script reads a stopped run's agents' logs is the run's Provider's staging root: a row whose Provider has its own (internal/alpha,
// Row.ProviderStaging, the Sano rows') reads LIVE_SANO_STAGING_DIR, which env_alpha hands its test; every other stack row's profile, as shipped, has
// $SCRATCH, which the script's root for it is.
func TestTheStoppedRunsAgentLogsAreReadUnderTheProvidersStagingRoot(t *testing.T) {
	b, err := os.ReadFile(scriptPath(t))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `case $n in alpha-sano-*|beta-sano-*) ACTIVE_STAGING=${S[LIVE_SANO_STAGING_DIR]:-} ;; *) ACTIVE_STAGING='$SCRATCH' ;; esac`) {
		t.Fatal("the script's staging root for the agents' logs is not the one this test reads")
	}
	sano := regexp.MustCompile(`^(alpha|beta)-sano-`)
	for _, r := range builtRows() {
		if r.ProviderStaging != sano.MatchString(r.Name) {
			t.Errorf("%s: its Provider's own staging directory %t, the script's Sano case %t", r.Name, r.ProviderStaging, sano.MatchString(r.Name))
			continue
		}
		if r.ProviderStaging {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(repoRoot(t), "profiles", r.ProfileName()+".yaml"))
		if err != nil {
			t.Fatal(err)
		}
		var pp struct {
			Spec struct {
				StagingDir string `json:"stagingDir"`
			} `json:"spec"`
		}
		if err := yaml.Unmarshal(raw, &pp); err != nil {
			t.Fatal(err)
		}
		if pp.Spec.StagingDir != "$SCRATCH" {
			t.Errorf("%s: its profile %s's stagingDir is %q, the script reads its agents' logs under $SCRATCH", r.Name, r.ProfileName(), pp.Spec.StagingDir)
		}
	}
}

// The release's kubectl calls name the stack's own kinds as config/crd installs them (hpcburst up --manifests): the plural and the group of
// ModelDeployments and of Allocations, both namespaced, which is why each call takes --all-namespaces. The stub k3s takes whatever it is given, so
// this reads the kinds from the CRDs, never from the script, and the calls from the script.
func TestTheReleaseNamesTheStacksOwnKinds(t *testing.T) {
	b, err := os.ReadFile(scriptPath(t))
	if err != nil {
		t.Fatal(err)
	}
	for kind, calls := range map[string][]string{
		"modeldeployments": {`stack_kubectl "$st" delete %s --all --all-namespaces --wait=false`},
		"allocations":      {`stack_kubectl "$st" delete %s --all --all-namespaces --wait=false`, `stack_kubectl "$st" get %s --all-namespaces -o name`},
	} {
		raw, err := os.ReadFile(filepath.Join(repoRoot(t), "config", "crd", "hpcburst.groundnuty.github.io_"+kind+".yaml"))
		if err != nil {
			t.Fatal(err)
		}
		var crd struct {
			Spec struct {
				Group string `json:"group"`
				Names struct {
					Plural string `json:"plural"`
				} `json:"names"`
				Scope string `json:"scope"`
			} `json:"spec"`
		}
		if err := yaml.Unmarshal(raw, &crd); err != nil {
			t.Fatal(err)
		}
		if crd.Spec.Scope != "Namespaced" {
			t.Errorf("%s: scope %q; the release's --all-namespaces reads a namespaced kind", kind, crd.Spec.Scope)
		}
		for _, call := range calls {
			if want := fmt.Sprintf(call, crd.Spec.Names.Plural+"."+crd.Spec.Group); !strings.Contains(string(b), want) {
				t.Errorf("the script has no %q: the release would name another kind than the CRD's", want)
			}
		}
	}
}

// What the script will not do: a normal run leaves no stack named (nothing to stop); a stack whose directory is gone (the test removed it itself) is not stopped
// again; a name that is not a plain absolute <directory>/st is refused and nothing is run; and a down that fails fails the row while the jobs are still cancelled.
func TestTheStackIsStoppedOnlyAsTheRunNamedIt(t *testing.T) {
	const row = "alpha-athena-now-serve"
	t.Run("a run that ended well names no stack", func(t *testing.T) {
		w := newAlphaWorld(t)
		res := w.run(nil, "--run", row, "--yes")
		if res.code != 0 || strings.Contains(res.out, "hpcburst down") || index(w.events(), "hpcburst down", 1) >= 0 {
			t.Errorf("exit %d, or a stack was stopped in a run that named none:\n%s", res.code, res.out)
		}
	})
	t.Run("a stack whose directory is gone", func(t *testing.T) {
		w := newAlphaWorld(t)
		res := w.run([]string{"STUB_ALPHA_MODE=stack-die", "STUB_STACK_STATE=state=" + w.state + "/removed/st"}, "--run", row, "--yes")
		if index(w.events(), "hpcburst down", 1) >= 0 || strings.Contains(res.out, downAnnounced) {
			t.Errorf("a down was run for a directory that is not there:\n%s", res.out)
		}
	})
	for name, line := range map[string]string{"a relative path": "state=stack/st", "a path that climbs": "state=/tmp/../stack/st", "a path not ending in st": "state=/tmp/stackdir", "a path with a space": "state=/tmp/a b/st"} {
		t.Run(name, func(t *testing.T) {
			w := newAlphaWorld(t)
			res := w.run([]string{"STUB_ALPHA_MODE=stack-die", "STUB_STACK_STATE=" + line}, "--run", row, "--yes")
			if res.code != 1 || index(w.events(), "hpcburst down", 1) >= 0 {
				t.Errorf("exit %d, or a down was run for the name %q:\n%s", res.code, line, res.out)
			}
			w.contains(res, "cleanup: the run's stack was named by a path that is not a plain absolute <directory>/st; nothing was stopped")
		})
	}
	t.Run("a down that fails", func(t *testing.T) {
		w := newAlphaWorld(t)
		res := w.run([]string{"STUB_ALPHA_MODE=stack-die", "STUB_DOWN_FAIL=1"}, "--run", row, "--yes")
		if res.code != 1 {
			t.Fatalf("exit %d, want 1:\n%s", res.code, res.out)
		}
		w.contains(res, "cleanup: hpcburst down could not stop the run's stack", "cleanup: left behind 0 (cancelled 1)")
		if strings.Contains(res.out, downAnnounced) {
			t.Errorf("a failed down was reported as a stop:\n%s", res.out)
		}
	})
}

// Point 2, through the pre-staging row of the Athena baseline (a conformance run on plgrid-now, whose submit can be interrupted): a run that died leaves a job that the
// queue shows only after many reads, as a submission in flight lands late. The cleanup of a stopped run waits for the window and cancels it by its own tag; with the
// window of the world's default (off), or short of the reads, it would have declared the queue clear. A job that is cancelled and still listed fails the row.
func TestAStoppedRunsCleanupReadsForTheSubmissionWindow(t *testing.T) {
	const row = "alpha-athena-now-stage-qwen3-vl"
	t.Run("a late job inside the window is cancelled by its tag", func(t *testing.T) {
		w := newAlphaWorld(t)
		res := w.run([]string{"STUB_ALPHA_MODE=late-hidden-die", "STUB_HIDE_READS=20", "LIVE_CLEAN_QUIET_POLLS=3", "LIVE_CLEAN_UNRESOLVED_POLLS=2", "LIVE_CLEAN_WINDOW_SECONDS=6"}, "--run", row, "--yes")
		w.contains(res, "cleanup: the test was stopped before it finished, so a submission in flight may still register; waited for it", "cleanup: left behind 0 (cancelled 1)")
		if got := strings.TrimSpace(w.stateFile("cancelled")); !strings.Contains(got, "9003") {
			t.Errorf("the late job of the run's tag was not cancelled: %q", got)
		}
		if q := w.stateFile("queue"); strings.Contains(q, "9003|") {
			t.Errorf("the late job is still in the queue after a cleanup that said it left 0 behind:\n%s", q)
		}
		if reads, _ := strconv.Atoi(strings.TrimSpace(w.stateFile("late-reads"))); reads <= 20 {
			t.Errorf("the cleanup read the queue %d times, want more than the 20 that hid the job (a plain window of 5 would have ended long before)", reads)
		}
	})
	t.Run("a job still listed after the window fails the cleanup", func(t *testing.T) {
		w := newAlphaWorld(t)
		res := w.run([]string{"STUB_ALPHA_MODE=late-hidden-die", "STUB_HIDE_READS=2", "STUB_SCANCEL_KEEP=1", "LIVE_CLEAN_WINDOW_SECONDS=2", "LIVE_CLEAN_MAX_POLLS=2"}, "--run", row, "--yes")
		if res.code != 1 {
			t.Fatalf("exit %d, want 1:\n%s", res.code, res.out)
		}
		w.contains(res, "cleanup: left behind 1", "a job was left behind")
		if strings.Contains(res.out, "left behind 0") {
			t.Errorf("the cleanup said 0 while the job was listed:\n%s", res.out)
		}
	})
	t.Run("a run that finished by its own verdict keeps the plain window", func(t *testing.T) {
		w := newAlphaWorld(t)
		res := w.run([]string{"STUB_ALPHA_MODE=late-hidden", "STUB_HIDE_READS=20", "LIVE_CLEAN_QUIET_POLLS=3", "LIVE_CLEAN_UNRESOLVED_POLLS=2", "LIVE_CLEAN_WINDOW_SECONDS=6"}, "--run", row, "--yes")
		if strings.Contains(res.out, "was stopped before it finished") {
			t.Errorf("a run that ended on its own was treated as stopped:\n%s", res.out)
		}
	})
}

// The window the script gives a stopped run's cleanup is at least the submission window of every shipped profile (inflightWindow, whose framework default is 5 minutes and
// which athena-now.yaml sets at line 72): read from the profiles and the script, never written beside the script's number.
func TestTheStoppedCleanupWindowCoversTheProfilesSubmissionWindow(t *testing.T) {
	b, err := os.ReadFile(scriptPath(t))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^CLEAN_WINDOW_SECONDS=\$\{LIVE_CLEAN_WINDOW_SECONDS:-(\d+)\}$`).FindSubmatch(b)
	if m == nil {
		t.Fatal("the script has no CLEAN_WINDOW_SECONDS default")
	}
	window, _ := strconv.Atoi(string(m[1]))
	profiles, err := filepath.Glob(filepath.Join(repoRoot(t), "profiles", "*.yaml"))
	if err != nil || len(profiles) == 0 {
		t.Fatalf("no profiles (%v)", err)
	}
	seen := 0
	for _, f := range profiles {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		var pp struct {
			Spec struct {
				InflightWindow string `json:"inflightWindow"`
			} `json:"spec"`
		}
		if err := yaml.Unmarshal(raw, &pp); err != nil || pp.Spec.InflightWindow == "" {
			continue
		}
		d, err := time.ParseDuration(pp.Spec.InflightWindow)
		if err != nil {
			t.Fatalf("%s: %v", filepath.Base(f), err)
		}
		seen++
		if window < int(d.Seconds()) {
			t.Errorf("the stopped cleanup's window is %d s, under %s's inflightWindow of %s", window, filepath.Base(f), pp.Spec.InflightWindow)
		}
	}
	if seen == 0 {
		t.Fatal("no profile names an inflightWindow, so this checked nothing")
	}
	// And the alpha package names the file the stack's state is written to, which the script reads.
	if !strings.Contains(string(b), alpha.StackStateFile) {
		t.Errorf("the script does not read %s", alpha.StackStateFile)
	}
}
