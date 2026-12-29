package launcher

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// recordingUpgrade stands in for the steps of an upgrade that reach k3s (upgradeOps) and records each one: the
// binary's resolution, the health check, the snapshots, the stop and the start, and up's steps that depend on the
// build. stop writes the old release's last bytes to the store and start the new release's, as fakeHostOps does.
type recordingUpgrade struct {
	t     *testing.T
	l     layout
	steps []string
	// buildsErr is what the agent builds' check returns: nil, or an *AgentBuildsError, up's exit 4.
	buildsErr error
	// needed is the agent builds the stack needs; nil is x86_64's agent and frpc.
	needed []string
}

func (r *recordingUpgrade) neededBuilds(context.Context, layout, *State) ([]string, error) {
	return r.neededList(), nil
}

func (r *recordingUpgrade) neededList() []string {
	if r.needed == nil {
		return []string{"frpc-x86_64", "hb-agent-x86_64"}
	}
	return r.needed
}

func (r *recordingUpgrade) add(s string) { r.steps = append(r.steps, s) }

func (r *recordingUpgrade) resolveBinary(binDir, version string) (Binary, error) {
	r.add("resolve")
	v, err := ParseVersion(version)
	return Binary{Version: v}, err
}

func (r *recordingUpgrade) health(context.Context, StatusOptions) error { r.add("health"); return nil }

func (r *recordingUpgrade) snapshot(context.Context, layout, Ports) (Snapshot, error) {
	r.add("snapshot")
	return Snapshot{"/configmaps/default/kept": {UID: "u1", Created: "2026-12-29T10:00:00Z"}}, nil
}

func (r *recordingUpgrade) stop(context.Context, *State, time.Duration, io.Writer) error {
	r.add("stop")
	return os.WriteFile(r.l.storeDB(), []byte("v1-final"), 0o600)
}

func (r *recordingUpgrade) start(_ context.Context, spec launchSpec, front Front, _ time.Duration, _ io.Writer) (*State, time.Duration, error) {
	r.add("start")
	putStore(r.t, r.l, "v2", "tok", "")
	rec, err := newRec("k3s", os.Getpid())
	if err != nil {
		return nil, 0, err
	}
	st := &State{Schema: stateSchema, Version: spec.bin.Version.String(), Ports: spec.ports, Procs: []ProcRec{rec},
		Front: front, Controllers: spec.controllers, FrontRun: spec.frontRun, Frps: spec.frps}
	return st, time.Millisecond, r.l.saveState(st)
}

func (r *recordingUpgrade) applyManifests(context.Context, layout, Ports, string, io.Writer) (int, error) {
	r.add("apply")
	return 3, nil
}

func (r *recordingUpgrade) installGuard(context.Context, layout, Ports, io.Writer) error {
	r.add("guard")
	return nil
}

func (r *recordingUpgrade) installAgentAccess(context.Context, layout, Ports, io.Writer) (bool, error) {
	r.add("access")
	return true, nil
}

func (r *recordingUpgrade) ensureApprovalPolicy(context.Context, layout, Ports, io.Writer) (string, error) {
	r.add("policy")
	return GlobalPolicyExists, nil
}

func (r *recordingUpgrade) checkControllerCRDs(context.Context, layout, Ports, string) error {
	r.add("crds")
	return nil
}

func (r *recordingUpgrade) checkBuilds(context.Context, layout, Ports) (*AgentBuilds, error) {
	r.add("builds")
	return &AgentBuilds{Checked: true}, r.buildsErr
}

// upgradeRig is a buildFixture whose host runs: its record, the store's release and the store, with the steps that
// reach k3s recorded, the supervisor's start among them (supervisorStartSteps).
type upgradeRig struct {
	*buildFixture
	ops       *recordingUpgrade
	manifests string // a directory with one manifest that decodes
}

func newUpgradeRig(t *testing.T) *upgradeRig {
	t.Helper()
	f := newBuildFixture(t)
	if err := f.l.saveState(f.state(t)); err != nil {
		t.Fatal(err)
	}
	if err := f.l.saveStoreVersion("v1.35.9+k3s1", "up"); err != nil {
		t.Fatal(err)
	}
	putStore(t, f.l, "v1", "tok", "")
	r := &upgradeRig{buildFixture: f, ops: &recordingUpgrade{t: t, l: f.l}, manifests: t.TempDir()}
	if err := os.WriteFile(filepath.Join(r.manifests, "crd.yaml"), []byte("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: stands-for-a-crd\n  namespace: default\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	old := supervisorStartSteps
	t.Cleanup(func() { supervisorStartSteps = old })
	supervisorStartSteps.prepare = func(context.Context, layout, Ports, io.Writer) ([]ControllerIdentity, error) {
		r.ops.add("identities")
		return nil, nil
	}
	supervisorStartSteps.start = func(context.Context, layout, *State, []string, time.Duration, io.Writer) error {
		r.ops.add("controllers")
		return nil
	}
	return r
}

func (r *upgradeRig) upgrade(t *testing.T, to, manifests string) (*UpgradeReport, error) {
	t.Helper()
	return Upgrade(context.Background(), UpgradeOptions{StateDir: r.l.dir, BinDir: t.TempDir(), To: to, ManifestsDir: manifests,
		supervisorArgv: []string{"/bin/true"}, ops: r.ops})
}

// An upgrade refused for its build stops nothing: no step that reaches k3s runs, not even the health check, no
// backup is made, and the store's record and the host's are as they were. The same build and release is nothing to
// upgrade, --manifests or not; a changed build without --manifests is refused naming the flag and what changed,
// whichever part changed, and so is a record with no digests or none at all; manifests that do not decode are
// refused too. Each case's digests are real: the record is the test's own sha256 of the files, and a change is a
// change of bytes.
func TestUpgradeRefusalsForTheBuildStopNothing(t *testing.T) {
	recorded := func(t *testing.T, r *upgradeRig) { r.writeLastUp(t, lastUpSchema, r.recorded(t)) }
	for _, c := range []struct {
		name      string
		setUp     func(t *testing.T, r *upgradeRig)
		to        string
		manifests bool
		want      []string
		not       string
	}{
		{"the same build and release", recorded, "", false, []string{"nothing to upgrade", "nothing was stopped"}, ""},
		{"the same build, the running release named", recorded, "1.35.9", false, []string{"nothing to upgrade"}, ""},
		{"the same build, with --manifests", recorded, "", true, []string{"nothing to upgrade"}, ""},
		{"a new controller without --manifests", func(t *testing.T, r *upgradeRig) {
			recorded(t, r)
			replaceByRename(t, r.ctl, "controller build 2")
		}, "", false, []string{"--manifests DIR", "nothing was stopped", "(hpcburst-controller)", "re-applying unchanged CRDs is harmless"}, ""},
		{"a new agent build alone without --manifests", func(t *testing.T, r *upgradeRig) {
			recorded(t, r)
			replaceByRename(t, r.agent, "agent build 2")
		}, "", false, []string{"--manifests DIR", "(hb-agent-x86_64)"}, ControllerBinName},
		{"a new build with a k3s step, without --manifests", func(t *testing.T, r *upgradeRig) {
			recorded(t, r)
			replaceByRename(t, r.front, "front build 2")
		}, "1.36.5", false, []string{"--manifests DIR", "(hpcburst-front)"}, ""},
		{"a schema-1 record without --manifests", func(t *testing.T, r *upgradeRig) { r.writeLastUp(t, 1, nil) }, "", false,
			[]string{"--manifests DIR", "(schema 1) records no build digests"}, ""},
		{"no record without --manifests", func(*testing.T, *upgradeRig) {}, "", false, []string{"--manifests DIR", "no " + LastUpFileName}, ""},
		{"a new build with manifests that do not decode", func(t *testing.T, r *upgradeRig) {
			recorded(t, r)
			replaceByRename(t, r.ctl, "controller build 2")
			if err := os.WriteFile(filepath.Join(r.manifests, "broken.yaml"), []byte("kind: [\n"), 0o600); err != nil {
				t.Fatal(err)
			}
		}, "", true, []string{"--manifests:", "nothing was stopped", "broken.yaml"}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newUpgradeRig(t)
			c.setUp(t, r)
			stateBefore := fileText(t, r.l.stateFile())
			manifests := ""
			if c.manifests {
				manifests = r.manifests
			}
			_, err := r.upgrade(t, c.to, manifests)
			if err == nil {
				t.Fatal("the upgrade was not refused")
			}
			for _, w := range c.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("the refusal does not say %q: %v", w, err)
				}
			}
			if c.not != "" && strings.Contains(err.Error(), c.not) {
				t.Errorf("the refusal names %s, which did not change: %v", c.not, err)
			}
			if len(r.ops.steps) != 0 {
				t.Errorf("a refused upgrade ran %v", r.ops.steps)
			}
			if _, err := os.Stat(r.l.backupsDir()); !os.IsNotExist(err) {
				t.Errorf("a refused upgrade made a backup: %v", err)
			}
			if sv, err := r.l.loadStoreVersion(); err != nil || sv.Version != "v1.35.9+k3s1" {
				t.Errorf("the store's record moved: %+v, %v", sv, err)
			}
			if fileText(t, r.l.stateFile()) != stateBefore || fileText(t, r.l.storeDB()) != "v1" {
				t.Error("a refused upgrade changed the host's record or the store")
			}
		})
	}
}

// A build-only upgrade (HBEP-11, amended 2026-12-29): with a changed build and the running release, the upgrade
// runs whole, in this order: the binary, the health check, the snapshot, the stop, the backup (store and agent
// builds), the start on the same release, the second snapshot and its comparison; then up's steps that depend on
// the build, the manifests after k3s is back and before the controllers start; then the controllers; then
// last-up.json with the new digests; and the agent builds' check last. The same build afterwards is nothing to
// upgrade.
func TestBuildOnlyUpgradeRunsUpsStepsInOrder(t *testing.T) {
	r := newUpgradeRig(t)
	r.writeLastUp(t, lastUpSchema, r.recorded(t))
	replaceByRename(t, r.ctl, "controller build 2")
	writeBuildFile(t, r.agent, "agent build 2")
	rep, err := r.upgrade(t, "", r.manifests)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"resolve", "health", "snapshot", "stop", "start", "snapshot", "apply", "guard", "access", "policy", "crds", "identities", "controllers", "builds"}
	if !slices.Equal(r.ops.steps, want) {
		t.Errorf("the steps ran in the order\n %v\nwant\n %v", r.ops.steps, want)
	}
	start, apply, ctl := slices.Index(r.ops.steps, "start"), slices.Index(r.ops.steps, "apply"), slices.Index(r.ops.steps, "controllers")
	if start < 0 || apply < 0 || ctl < 0 || !(start < apply && apply < ctl) {
		t.Errorf("the manifests were applied at step %d, k3s came back at %d and the controllers started at %d: want after k3s, before the controllers", apply, start, ctl)
	}
	if rep.From != "v1.35.9+k3s1" || rep.To != "v1.35.9+k3s1" || !slices.Equal(rep.BuildChanged, []string{ControllerBinName, "hb-agent-x86_64"}) || rep.Applied != 3 || !rep.Verification.OK() {
		t.Errorf("the report: from %s to %s, changed %q, applied %d, verification %+v", rep.From, rep.To, rep.BuildChanged, rep.Applied, rep.Verification)
	}
	// The backup holds the store as the old host left it at its stop, and, with no copy of the agent builds that ran,
	// the agent builds as they were then: the new one was put in place before the upgrade.
	if got := fileText(t, filepath.Join(rep.Backup, "db", "state.db")); got != "v1-final" {
		t.Errorf("the backup's store holds %q, want the old host's last write", got)
	}
	if got := fileText(t, filepath.Join(rep.Backup, backupAgentBuildsDir, "hb-agent-x86_64")); got != "agent build 2" {
		t.Errorf("the backup's agent build holds %q, want the one in place at the upgrade", got)
	}
	// With no copy of the agent builds that ran (a host started before it was kept), the backup falls back to the
	// live builds, says so in backup.json, and the upgrade warns.
	if !slices.ContainsFunc(rep.Warnings, func(w string) bool {
		return strings.Contains(w, "no copy of the agent builds that ran is kept") && strings.Contains(w, "this upgrade's backup copies them as they are now")
	}) {
		t.Errorf("the upgrade does not say that its backup holds the new agent builds: %q", rep.Warnings)
	}
	if info := readBackupJSON(t, rep.Backup); info.AgentBuilds == nil || info.AgentBuilds.From != "live" {
		t.Errorf("backup.json's agent builds: %+v, want them from the live directory", info.AgentBuilds)
	}
	lu, err := r.l.readLastUp()
	if err != nil {
		t.Fatal(err)
	}
	if lu.WrittenBy != "upgrade" || lu.Builds == nil || lu.Builds.Controller != fileDigest(t, r.ctl) || lu.Builds.AgentBuilds["hb-agent-x86_64"] != fileDigest(t, r.agent) {
		t.Errorf("last-up.json after the upgrade: by %q, builds %+v; want the new build's digests", lu.WrittenBy, lu.Builds)
	}
	if sv, err := r.l.loadStoreVersion(); err != nil || sv.Version != "v1.35.9+k3s1" {
		t.Errorf("the store's record: %+v, %v", sv, err)
	}

	r.ops.steps = nil
	if _, err := r.upgrade(t, "", r.manifests); err == nil || !strings.Contains(err.Error(), "nothing to upgrade") {
		t.Errorf("the same build again: %v, want nothing to upgrade", err)
	}
	if len(r.ops.steps) != 0 {
		t.Errorf("the refused second upgrade ran %v", r.ops.steps)
	}
}

// A k3s step with the build last-up.json keeps needs no --manifests and runs none of the build's steps, as before
// the build-only upgrade; the backup holds the agent builds all the same.
func TestK3sStepWithTheSameBuildRunsNoBuildSteps(t *testing.T) {
	r := newUpgradeRig(t)
	r.writeLastUp(t, lastUpSchema, r.recorded(t))
	rep, err := r.upgrade(t, "1.36.5", "")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"resolve", "health", "snapshot", "stop", "start", "snapshot", "identities", "controllers"}
	if !slices.Equal(r.ops.steps, want) {
		t.Errorf("the steps ran in the order\n %v\nwant\n %v", r.ops.steps, want)
	}
	if !strings.HasPrefix(rep.To, "v1.36.5") || len(rep.BuildChanged) != 0 {
		t.Errorf("the report: to %s, changed %q", rep.To, rep.BuildChanged)
	}
	if got := fileText(t, filepath.Join(rep.Backup, backupAgentBuildsDir, "hb-agent-x86_64")); got != "agent build 1" {
		t.Errorf("the backup's agent build holds %q", got)
	}
}
