package livechecks

// The attach row of hack/live-checks.sh (issue #735): alpha-sano-model-attach runs the model rows' checks against a deployment a persistent service stack
// already serves, read-only. The script's side of that is tested here: it is a local row with no cluster, no estimate, no --yes, no run lock and no job tag,
// so no path of it reaches the cleanup or a cancel, whatever the test binary does; its settings are held to their shapes, by key and never by value; the
// commit the check ran from is named by the script, since the test binary carries none; and its timeout is over the package's worst case. The test binary is
// the stub of stubs_test.go, which also queues a job and writes a job tag when asked to, so that a cleanup that did run would show.

import (
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/alpha"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/modelcheck"
)

const (
	attachRow = "alpha-sano-model-attach"
	// attachServiceCommit is the commit the fixture's settings give as the service's: hex, and a leak seed (harness_test.go).
	attachServiceCommit = "5eedc0de1234"
	attachTestName      = "TestAlphaSanoModelAttach"
)

// attachTestEnv is the environment the stub test binary was started with, the HPCBURST_ and HB_ part of it.
func (w *world) attachTestEnv() map[string]string {
	w.t.Helper()
	m := map[string]string{}
	for _, l := range lines(w.stateFile("test-env-" + attachTestName)) {
		k, v, _ := strings.Cut(l, "=")
		m[k] = v
	}
	return m
}

// headOf is the commit of the fixture repository, read by git.
func (w *world) headOf() string {
	w.t.Helper()
	return git(w.t, w.repo, "rev-parse", "HEAD")
}

// noClusterTouched fails when the run asked anything of the cluster, or of the queue, or cancelled, or left a lock: the stubs write every such call down.
func (w *world) noClusterTouched() {
	w.t.Helper()
	for _, f := range []string{"ssh-argv", "sbatch-argv", "cancelled", "sacct-json-argv"} {
		if got := w.stateFile(f); got != "" {
			w.t.Errorf("the attach row touched the cluster: %s holds %q", f, got)
		}
	}
	for _, e := range w.events() {
		if e != "go test" && e != "testbin "+attachTestName {
			w.t.Errorf("the attach row's run holds an event that is neither its build nor its test: %q (all: %v)", e, w.events())
		}
	}
	if m, _ := filepath.Glob(filepath.Join(w.dir, "locks", "*")); len(m) != 0 {
		w.t.Errorf("the attach row took a lock: %v", m)
	}
}

func TestTheAttachRowIsALocalRowThatTouchesNoCluster(t *testing.T) {
	w := newWorld(t)
	w.useStubGo()
	// The settings are the attach row's alone: no lock directory, no account, no credentials, no dial-home, no binary directory.
	w.writeSettings(func(m map[string]string) {
		for k := range m {
			if !strings.HasPrefix(k, "LIVE_ATTACH_") && k != "LIVE_OUT_DIR" {
				delete(m, k)
			}
		}
	})
	res := w.run(nil, "--run", attachRow)
	if res.code != 0 {
		t.Fatalf("exit %d:\n%s", res.code, res.out)
	}
	w.contains(res, attachRow+": tests: 1 passed, 0 failed, 0 skipped", attachRow+": PASS")
	w.noClusterTouched()
	if got := w.events(); len(got) != 2 || got[0] != "go test" || got[1] != "testbin "+attachTestName {
		t.Errorf("events %v, want the one build and the one run of the test binary", got)
	}
	// What the test is given: the gate, the settings as they are, the commit the script ran from, and a record directory of its own.
	env := w.attachTestEnv()
	read := map[string]string{}
	for _, l := range lines(w.settingsText()) {
		k, v, _ := strings.Cut(l, "=")
		read[k] = v
	}
	for name, key := range map[string]string{"HPCBURST_ATTACH_FRONT": "LIVE_ATTACH_FRONT", "HPCBURST_ATTACH_KEY_FILE": "LIVE_ATTACH_KEY_FILE", "HPCBURST_ATTACH_KUBECONFIG": "LIVE_ATTACH_KUBECONFIG",
		"HPCBURST_ATTACH_DEPLOYMENT": "LIVE_ATTACH_DEPLOYMENT", "HPCBURST_ATTACH_IMAGE_CHECK": "LIVE_ATTACH_IMAGE_CHECK", "HPCBURST_ATTACH_SERVICE_COMMIT": "LIVE_ATTACH_SERVICE_COMMIT", "HPCBURST_ATTACH_HUB_TOKEN_FILE": "LIVE_ATTACH_HUB_TOKEN_FILE"} {
		if got := env[name]; got == "" || got != read[key] {
			t.Errorf("%s is %q, want the setting %s (%q)", name, got, key, read[key])
		}
	}
	if env["HPCBURST_ATTACH_ROW"] != attachRow {
		t.Errorf("the gate is %q, want the row's name", env["HPCBURST_ATTACH_ROW"])
	}
	if env["HPCBURST_ATTACH_CHECK_COMMIT"] != w.headOf() || env["HPCBURST_ATTACH_CHECK_DIRTY"] != "0" {
		t.Errorf("the check's commit is %q (dirty %q), want %s and a clean tree", env["HPCBURST_ATTACH_CHECK_COMMIT"], env["HPCBURST_ATTACH_CHECK_DIRTY"], w.headOf())
	}
	out := env["HPCBURST_ATTACH_OUT"]
	if fi, err := os.Stat(out); err != nil || !fi.IsDir() || fi.Mode().Perm() != 0o700 || filepath.Dir(out) != w.out() || !strings.HasPrefix(filepath.Base(out), attachRow+"-") {
		t.Errorf("the record directory %q is not a private directory of the output directory named for the row: %v", out, err)
	}
	if _, err := os.Stat(filepath.Join(out, "job-tags.txt")); err == nil {
		t.Errorf("the attach row has a job tag file, and it has no job")
	}
	// The test binary's own run: the row's pattern, and the row's own timeout (a minute more for go test's).
	argv := w.stateFile("testbin-argv-" + attachTestName)
	n := attachTimeoutMinutes(t)
	if !strings.Contains(argv, "-test.run ^TestAlphaSanoModelAttach$") || !strings.Contains(argv, "-test.timeout "+strconv.Itoa(n+1)+"m") {
		t.Errorf("the test binary was run as %q, want its pattern and a -test.timeout of %dm", argv, n+1)
	}
}

func (w *world) settingsText() string {
	b, err := os.ReadFile(w.settings)
	if err != nil {
		w.t.Fatal(err)
	}
	return string(b)
}

// The tree the check ran from: a tracked file that differs from HEAD says so, an untracked file does not, and a tree that cannot name its commit refuses the
// run before anything is built.
func TestTheAttachRowNamesTheCommitItRanFrom(t *testing.T) {
	w := newWorld(t)
	w.useStubGo()
	res := w.run(nil, "--run", attachRow)
	if res.code != 0 {
		t.Fatalf("exit %d:\n%s", res.code, res.out)
	}
	if env := w.attachTestEnv(); env["HPCBURST_ATTACH_CHECK_COMMIT"] != w.headOf() || env["HPCBURST_ATTACH_CHECK_DIRTY"] != "0" {
		t.Errorf("a clean tree: %v", env)
	}
	// An untracked file is no difference from the commit; a changed tracked file is.
	write(t, filepath.Join(w.repo, "untracked.txt"), "x\n", 0o644)
	if res := w.run(nil, "--run", attachRow); res.code != 0 || w.attachTestEnv()["HPCBURST_ATTACH_CHECK_DIRTY"] != "0" {
		t.Errorf("an untracked file made the tree dirty: exit %d, %v", res.code, w.attachTestEnv())
	}
	write(t, filepath.Join(w.repo, "docs/notes.md"), "changed after the commit\n", 0o644)
	res = w.run(nil, "--run", attachRow)
	if env := w.attachTestEnv(); res.code != 0 || env["HPCBURST_ATTACH_CHECK_DIRTY"] != "1" || env["HPCBURST_ATTACH_CHECK_COMMIT"] != w.headOf() {
		t.Errorf("a changed tracked file: exit %d, %v, want dirty and the same commit", res.code, env)
	}
	// No repository: no commit to name, so the run is refused, with nothing built.
	w2 := newWorld(t)
	w2.useStubGo()
	// git must not look above the fixture for a repository of some other tree (a TMPDIR inside a worktree would give one).
	if err := os.Rename(filepath.Join(w2.repo, ".git"), filepath.Join(w2.dir, "not-a-repo")); err != nil {
		t.Fatal(err)
	}
	res = w2.run([]string{"GIT_CEILING_DIRECTORIES=" + w2.dir}, "--run", attachRow)
	if res.code != 3 {
		t.Errorf("a tree with no commit: exit %d, want 3:\n%s", res.code, res.out)
	}
	w2.contains(res, "refused: "+attachRow+": this tree's commit could not be read, so the post could not name it")
	if w2.stateFile("go-argv") != "" {
		t.Errorf("a refused run built the test binary")
	}
}

// The attach row runs alone: another row beside it is a usage error, before any setting is read or anything is built.
func TestTheAttachRowRunsAlone(t *testing.T) {
	for _, args := range [][]string{{attachRow, "hub-golden"}, {"hub-golden", attachRow}, {attachRow, attachRow}, {"conformance-athena", attachRow}} {
		w := newWorld(t)
		w.useStubGo()
		res := w.run(nil, append([]string{"--run"}, append(args, "--yes")...)...)
		if res.code != 2 {
			t.Errorf("%v: exit %d, want 2:\n%s", args, res.code, res.out)
		}
		w.contains(res, "live-checks: alpha-sano-model-attach runs alone: it attaches to a live service deployment, and no other row runs with it")
		if w.stateFile("go-argv") != "" || w.stateFile("ssh-argv") != "" {
			t.Errorf("%v: a refused invocation built or called the cluster", args)
		}
	}
}

// Whatever the test binary does, nothing of the run reaches a cleanup or a cancel: with a job of the stub's in the queue and its tag written wherever a
// cluster row's tag would be, a failed, skipped, timed-out and interrupted run each ends by its own verdict and leaves the queue as it found it. Each
// observation is first made on a cluster row, where the cleanup does run, so that it is one that sees a cancel.
func TestTheAttachRowNeverReachesACleanupOrACancel(t *testing.T) {
	// The controls: a cluster row under the same modes does cancel, and the observations below see it.
	w := newWorld(t)
	w.useStubGo()
	res := w.run(quick("STUB_TEST_MODE=leave-fail", "STUB_FOREIGN=1"), "--run", "conformance-helios", "--yes")
	if res.code != 1 || !strings.Contains(w.stateFile("cancelled"), "9001") || w.stateFile("ssh-argv") == "" {
		t.Fatalf("the control (a cluster row's leave-fail) did not cancel what it left: exit %d, cancelled %q, ssh %t\n%s", res.code, w.stateFile("cancelled"), w.stateFile("ssh-argv") != "", res.out)
	}
	if events := strings.Join(w.events(), "\n"); !strings.Contains(events, "scancel 9001") || !strings.Contains(events, "squeue") {
		t.Fatalf("the control's events do not show a scancel and a squeue, so the observations below would see none: %s", events)
	}

	cases := []struct {
		mode string
		code int
		want string
	}{
		{"fail", 1, attachRow + ": FAIL (exit status 1)"},
		{"leave-fail", 1, attachRow + ": FAIL (exit status 1)"},
		{"leave-pass", 0, attachRow + ": PASS"},
		{"late-fail", 1, attachRow + ": FAIL (exit status 1)"},
		{"skip", 1, attachRow + ": FAIL (skipped: its gate was not met, so nothing ran)"},
		{"not-run", 1, attachRow + ": FAIL (skipped: its gate was not met, so nothing ran)"}, // a local row has no NOT RUN
		{"fail-sub", 1, attachRow + ": FAIL (exit status 1)"},
		{"timed-out", 1, attachRow + ": FAIL (timed out)"},
	}
	for _, c := range cases {
		t.Run(c.mode, func(t *testing.T) {
			w := newWorld(t)
			w.useStubGo()
			// The caller's HPCBURST_CONF_OUT is a cluster row's record directory: the attach row's test is never given it, so the stub's modes that write a job
			// tag there fail on the redirect (a directory that is not there), as they would for a row with no record directory.
			res := w.run(quick("STUB_TEST_MODE="+c.mode, "STUB_FOREIGN=1", "HPCBURST_CONF_OUT="+filepath.Join(w.dir, "conf-out")), "--run", attachRow)
			if res.code != c.code {
				t.Errorf("exit %d, want %d:\n%s", res.code, c.code, res.out)
			}
			w.contains(res, c.want)
			w.noClusterTouched()
			// What the stub queued is still queued: nothing cancelled it.
			if strings.HasPrefix(c.mode, "leave") {
				if q := w.stateFile("queue"); !strings.Contains(q, "9001|hb-leftover-aaaaaaaaaaaa") || !strings.Contains(q, "9002|hb-controller-xxxxxxxxxxxx") {
					t.Errorf("the queue lost a job the stub put there: %q", q)
				}
			}
			if strings.Contains(res.out, "cleanup:") {
				t.Errorf("the output reports a cleanup:\n%s", res.out)
			}
		})
	}
}

// An interrupted run (a signal to the script while the test runs) stops the test and ends as a failure of the row; its queue is untouched, and nothing of the
// cluster is called.
func TestTheAttachRowInterruptedCancelsNothing(t *testing.T) {
	w := newWorld(t)
	w.useStubGo()
	cmd, out := w.start([]string{"STUB_TEST_MODE=sleep", "STUB_FOREIGN=1"}, "--run", attachRow)
	w.waitFor("started")
	w.signal(cmd, syscall.SIGTERM)
	err := w.waitStopped(cmd, out)
	w.noLeak(out.String())
	w.noLeftoverProcess(cmd)
	if exitCode(err) == 0 {
		t.Errorf("a killed run exited 0:\n%s", out)
	}
	if !strings.Contains(out.String(), attachRow+": FAIL (interrupted)") || strings.Contains(out.String(), "cleanup:") {
		t.Errorf("the report of an interrupted attach run is not an interrupt with no cleanup:\n%s", out)
	}
	w.noClusterTouched()
	if q := w.stateFile("queue"); !strings.Contains(q, "9001|hb-leftover-aaaaaaaaaaaa") || !strings.Contains(q, "9002|") {
		t.Errorf("the queue changed under an interrupted attach run: %q", q)
	}
}

// The script's own text: no function of the attach row's path names a cluster, a cleanup, a queue, a cancel or a lock, and the cleanup that on_exit runs
// is guarded by the host of a cluster run, which only run_cluster sets. The behaviour above is the proof; this pins the cause, so that a later edit that
// routes the row through them fails here and not only on a day a job is left.
func TestNoFunctionOfTheAttachRowsPathReachesTheCluster(t *testing.T) {
	b, err := os.ReadFile(scriptPath(t))
	if err != nil {
		t.Fatal(err)
	}
	script := string(b)
	forbidden := []string{"clean_cluster", "cancel_ids", "scancel", "squeue", "sbatch", "sacct", "ssh", "remote ", "slot_jobs", "check_slot", "queue_jobs", "ACTIVE_HOST", "RUN_FD",
		"run_cluster", "execute_cluster", "own_tags", "OWN_TAGS_FILE", "REC_DIR", "flock"}
	for _, fn := range []string{"prepare_attach", "env_attach", "check_attach_settings"} {
		body := bashFunction(t, script, fn)
		for _, f := range forbidden {
			if strings.Contains(stripComments(body), f) {
				t.Errorf("%s names %q", fn, f)
			}
		}
	}
	// run_local is shared with the other local rows; its attach arm is the one line that names the row, and the function never names the cluster's.
	rl := stripComments(bashFunction(t, script, "run_local"))
	for _, f := range []string{"clean_cluster", "cancel_ids", "scancel", "ACTIVE_HOST", "run_cluster", "execute_cluster", "slot_jobs", "check_slot", "REC_DIR"} {
		if strings.Contains(rl, f) {
			t.Errorf("run_local names %q", f)
		}
	}
	// The host of a cluster run is set in run_cluster alone, and on_exit's cleanup is guarded by it.
	for fn, body := range bashFunctions(script) {
		if fn != "run_cluster" && regexp.MustCompile(`(?m)^\s*ACTIVE_HOST=\$`).MatchString(stripComments(body)) {
			t.Errorf("%s sets ACTIVE_HOST, which only run_cluster may: a run that sets it reaches the cleanup", fn)
		}
	}
	if !strings.Contains(stripComments(bashFunction(t, script, "on_exit")), `if [ -n "$ACTIVE_HOST" ]; then clean_cluster`) {
		t.Errorf("on_exit's cleanup is no longer guarded by ACTIVE_HOST")
	}
}

var (
	funcStart = regexp.MustCompile(`(?m)^([a-z_0-9]+)\(\) \{`)
	comment   = regexp.MustCompile(`(?m)^\s*#.*$|\s#\s.*$`)
)

func stripComments(s string) string { return comment.ReplaceAllString(s, "") }

// bashFunctions are the script's top-level functions by name: each from its "name() {" line to the "}" that starts a line.
func bashFunctions(script string) map[string]string {
	out := map[string]string{}
	ls := strings.Split(script, "\n")
	for i := 0; i < len(ls); i++ {
		m := funcStart.FindStringSubmatch(ls[i])
		if m == nil {
			continue
		}
		j := i
		for j < len(ls) && ls[j] != "}" && !(j == i && strings.HasSuffix(ls[j], "}")) {
			j++
		}
		out[m[1]] = strings.Join(ls[i:min(j+1, len(ls))], "\n")
	}
	return out
}

func bashFunction(t *testing.T, script, name string) string {
	t.Helper()
	body, ok := bashFunctions(script)[name]
	if !ok || strings.Count(body, "\n") < 2 {
		t.Fatalf("the script has no function %s of any size", name)
	}
	return body
}

// attachTimeoutMinutes is the attach row's timeout as the script holds it.
func attachTimeoutMinutes(t *testing.T) int {
	t.Helper()
	b, err := os.ReadFile(scriptPath(t))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^ATTACH_TIMEOUT_MIN=(\d+)\b`).FindSubmatch(b)
	if m == nil {
		t.Fatal("the script has no ATTACH_TIMEOUT_MIN")
	}
	n, _ := strconv.Atoi(string(m[1]))
	return n
}

// The row's timeout is over the package's worst case: five requests, each bounded, and the margin of the calls round them (modelcheck.AttachWorstCase). A
// timeout that fires first would end a healthy run as a timeout; one the test's own deadline is over would hide its message.
func TestTheAttachRowsTimeoutIsOverThePackagesWorstCase(t *testing.T) {
	n := time.Duration(attachTimeoutMinutes(t)) * time.Minute
	if n <= modelcheck.AttachWorstCase+time.Minute {
		t.Errorf("the attach row's timeout %s does not clear the package's worst case %s by a minute", n, modelcheck.AttachWorstCase)
	}
	// The worst case is itself the five requests at their cap and the margin: no figure of the script's own.
	if modelcheck.AttachWorstCase < modelcheck.AttachMostRequests*modelcheck.AttachRequestCap {
		t.Errorf("the worst case %s is under %d requests of %s", modelcheck.AttachWorstCase, modelcheck.AttachMostRequests, modelcheck.AttachRequestCap)
	}
}

// The environment of the other rows' families that the caller's shell holds never reaches the attach test, and a caller's own HPCBURST_ATTACH_ values are
// replaced by the settings'.
func TestTheAttachRowIsGivenNoOtherRowsEnvironment(t *testing.T) {
	w := newWorld(t)
	w.useStubGo()
	res := w.run([]string{"HPCBURST_ALPHA_DRY=1", "HPCBURST_CONF_PROFILE=other", "HPCBURST_LLMLAB_CREDENTIALS=/elsewhere", "HPCBURST_ATTACH_FRONT=http://caller.invalid:1", "HPCBURST_ATTACH_CHECK_DIRTY=1"}, "--run", attachRow)
	if res.code != 0 {
		t.Fatalf("exit %d:\n%s", res.code, res.out)
	}
	env := w.attachTestEnv()
	for k := range env {
		if strings.HasPrefix(k, "HPCBURST_ALPHA_") || strings.HasPrefix(k, "HPCBURST_CONF_") || strings.HasPrefix(k, "HPCBURST_LLMLAB_") {
			t.Errorf("the attach test is given %s", k)
		}
	}
	if env["HPCBURST_ATTACH_FRONT"] == "http://caller.invalid:1" || env["HPCBURST_ATTACH_CHECK_DIRTY"] != "0" {
		t.Errorf("the caller's own values reached the test: %v", env)
	}
}

// The settings are held to their shapes, every problem at once, and each named by its key: never by its value, which is a leak seed here. A refused run builds
// nothing and calls nothing.
func TestTheAttachRowsSettingsAreCheckedAllAtOnceByKey(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(w *world, m map[string]string)
		want   []string
	}{
		{"every setting missing", func(_ *world, m map[string]string) {
			for k := range m {
				if strings.HasPrefix(k, "LIVE_ATTACH_") {
					delete(m, k)
				}
			}
		}, []string{"setting LIVE_ATTACH_FRONT is missing", "setting LIVE_ATTACH_KEY_FILE is missing", "setting LIVE_ATTACH_KUBECONFIG is missing", "setting LIVE_ATTACH_DEPLOYMENT is missing",
			"setting LIVE_ATTACH_IMAGE_CHECK is missing", "setting LIVE_ATTACH_SERVICE_COMMIT is missing"}},
		{"a key file others can read", func(w *world, _ map[string]string) { _ = os.Chmod(filepath.Join(w.dir, "attach.key"), 0o644) },
			[]string{"LIVE_ATTACH_KEY_FILE names a file that is not mode 600 and owned by you"}},
		{"a kubeconfig that is not there", func(w *world, _ map[string]string) { _ = os.Remove(filepath.Join(w.dir, "attach.kubeconfig")) },
			[]string{"LIVE_ATTACH_KUBECONFIG does not name a regular file"}},
		{"a kubeconfig that is a link", func(w *world, _ map[string]string) {
			p := filepath.Join(w.dir, "attach.kubeconfig")
			_ = os.Remove(p)
			_ = os.Symlink(filepath.Join(w.dir, "attach.key"), p)
		}, []string{"LIVE_ATTACH_KUBECONFIG does not name a regular file"}},
		{"a key file with a relative path", func(_ *world, m map[string]string) { m["LIVE_ATTACH_KEY_FILE"] = "attach.key" }, []string{"LIVE_ATTACH_KEY_FILE must be an absolute path"}},
		// The Hub token file is optional, and a private file when it is given.
		{"a Hub token file others can read", func(w *world, _ map[string]string) { _ = os.Chmod(filepath.Join(w.dir, "attach.hubtoken"), 0o644) },
			[]string{"LIVE_ATTACH_HUB_TOKEN_FILE names a file that is not mode 600 and owned by you"}},
		{"a Hub token file that is not there", func(w *world, _ map[string]string) { _ = os.Remove(filepath.Join(w.dir, "attach.hubtoken")) },
			[]string{"LIVE_ATTACH_HUB_TOKEN_FILE does not name a regular file"}},
		{"a Hub token file with a relative path", func(_ *world, m map[string]string) { m["LIVE_ATTACH_HUB_TOKEN_FILE"] = "attach.hubtoken" },
			[]string{"LIVE_ATTACH_HUB_TOKEN_FILE must be an absolute path"}},
		{"a front with a path", func(_ *world, m map[string]string) { m["LIVE_ATTACH_FRONT"] = "https://seedfront.seed.example:8443/v1" },
			[]string{"LIVE_ATTACH_FRONT is not an http or https URL of a host and a port alone"}},
		{"a front that is ftp", func(_ *world, m map[string]string) { m["LIVE_ATTACH_FRONT"] = "ftp://seedfront.seed.example:21" },
			[]string{"LIVE_ATTACH_FRONT is not an http or https URL of a host and a port alone"}},
		{"a front with credentials", func(_ *world, m map[string]string) {
			m["LIVE_ATTACH_FRONT"] = "https://user:pw@seedfront.seed.example:8443"
		},
			[]string{"LIVE_ATTACH_FRONT is not an http or https URL of a host and a port alone"}},
		{"a front with no scheme", func(_ *world, m map[string]string) { m["LIVE_ATTACH_FRONT"] = "seedfront.seed.example:8443" },
			[]string{"LIVE_ATTACH_FRONT is not an http or https URL of a host and a port alone"}},
		{"a front with a port out of range", func(_ *world, m map[string]string) { m["LIVE_ATTACH_FRONT"] = "https://seedfront.seed.example:70000" },
			[]string{"LIVE_ATTACH_FRONT has a port that is not 1 to 65535"}},
		{"a front on port 0", func(_ *world, m map[string]string) { m["LIVE_ATTACH_FRONT"] = "http://seedfront.seed.example:0" },
			[]string{"LIVE_ATTACH_FRONT has a port that is not 1 to 65535"}},
		{"a deployment in upper case", func(_ *world, m map[string]string) { m["LIVE_ATTACH_DEPLOYMENT"] = "seedns/Seeddep" },
			[]string{"LIVE_ATTACH_DEPLOYMENT is not <namespace>/<name> in DNS-1123 form"}},
		{"a deployment with no namespace", func(_ *world, m map[string]string) { m["LIVE_ATTACH_DEPLOYMENT"] = "seeddep" },
			[]string{"LIVE_ATTACH_DEPLOYMENT is not <namespace>/<name> in DNS-1123 form"}},
		{"a deployment of three parts", func(_ *world, m map[string]string) { m["LIVE_ATTACH_DEPLOYMENT"] = "seedns/seeddep/x" },
			[]string{"LIVE_ATTACH_DEPLOYMENT is not <namespace>/<name> in DNS-1123 form"}},
		{"an image check of 2", func(_ *world, m map[string]string) { m["LIVE_ATTACH_IMAGE_CHECK"] = "2" }, []string{"LIVE_ATTACH_IMAGE_CHECK must be 1 or 0"}},
		{"a commit in upper case", func(_ *world, m map[string]string) { m["LIVE_ATTACH_SERVICE_COMMIT"] = "5EEDC0DE1234" },
			[]string{"LIVE_ATTACH_SERVICE_COMMIT must be 7 to 40 lowercase hex characters"}},
		{"a commit of six", func(_ *world, m map[string]string) { m["LIVE_ATTACH_SERVICE_COMMIT"] = "5eedc0" },
			[]string{"LIVE_ATTACH_SERVICE_COMMIT must be 7 to 40 lowercase hex characters"}},
		{"a commit of 41", func(_ *world, m map[string]string) { m["LIVE_ATTACH_SERVICE_COMMIT"] = strings.Repeat("a", 41) },
			[]string{"LIVE_ATTACH_SERVICE_COMMIT must be 7 to 40 lowercase hex characters"}},
		{"several at once", func(w *world, m map[string]string) {
			m["LIVE_ATTACH_FRONT"], m["LIVE_ATTACH_IMAGE_CHECK"] = "seedfront", "yes"
			delete(m, "LIVE_ATTACH_DEPLOYMENT")
			_ = os.Chmod(filepath.Join(w.dir, "attach.kubeconfig"), 0o644)
		}, []string{"LIVE_ATTACH_FRONT is not an http or https URL of a host and a port alone", "LIVE_ATTACH_IMAGE_CHECK must be 1 or 0", "setting LIVE_ATTACH_DEPLOYMENT is missing",
			"LIVE_ATTACH_KUBECONFIG names a file that is not mode 600 and owned by you"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			w := newWorld(t)
			w.useStubGo()
			w.writeSettings(func(m map[string]string) { c.mutate(w, m) })
			res := w.run(nil, "--run", attachRow)
			if res.code != 3 {
				t.Errorf("exit %d, want 3:\n%s", res.code, res.out)
			}
			w.contains(res, c.want...)
			if w.stateFile("go-argv") != "" || w.stateFile("ssh-argv") != "" {
				t.Errorf("a refused run built or called the cluster")
			}
		})
	}
	// Another row asks for none of these.
	w := newWorld(t)
	w.useStubGo()
	w.writeSettings(func(m map[string]string) {
		for k := range m {
			if strings.HasPrefix(k, "LIVE_ATTACH_") {
				delete(m, k)
			}
		}
	})
	if res := w.run(nil, "--run", "hub-golden"); res.code != 0 {
		t.Errorf("hub-golden asked for the attach row's settings: exit %d:\n%s", res.code, res.out)
	}
}

// The row's name is the package's one constant; the script's table names the row by it, with the test and the gate the package has, and as a local row of
// internal/alpha (a cluster row has a shape here, and this one has none).
func TestTheAttachRowIsTheTableRowOfThePackagesConstant(t *testing.T) {
	if attachRow != alpha.SanoModelAttachName {
		t.Fatalf("this file's row %q is not the package's constant %q", attachRow, alpha.SanoModelAttachName)
	}
	var found []row
	for _, r := range readRows(t) {
		if r.name == alpha.SanoModelAttachName {
			found = append(found, r)
		}
	}
	if len(found) != 1 {
		t.Fatalf("the table has %d rows named %s, want 1", len(found), alpha.SanoModelAttachName)
	}
	r := found[0]
	if r.kind != "local" || r.pkg != "internal/alpha" || r.test != "^"+attachTestName+"$" || r.gates != "HPCBURST_ATTACH_ROW" || r.status != "ready" {
		t.Errorf("the attach row's line is %+v", r)
	}
	for _, shape := range readShapeNames(t) {
		if shape == alpha.SanoModelAttachName {
			t.Errorf("the attach row has a cluster shape, and it asks nothing of the scheduler")
		}
	}
}
