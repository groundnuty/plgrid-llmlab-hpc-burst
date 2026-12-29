package launcher

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/eventlog"
)

// keptState is a record whose every option a resume carries has a value that is not up's default,
// so a resume that drops one can't pass by accident (HBEP-11, Test plan, Resuming a stopped stack:
// "a resume whose first up uses only the defaults" is a forbidden verification).
func keptState(t *testing.T) *State {
	t.Helper()
	ports, err := PortsFromBase(29800)
	if err != nil {
		t.Fatal(err)
	}
	return &State{
		Schema: stateSchema, Version: "v1.36.5+k3s1", Binary: "/opt/hb/k3s-1.36.5/k3s", Nice: 7, Ports: ports,
		Front:       Front{Mode: "ssh", Addr: "gw.example.test:2222", KeyPath: "/opt/hb/keys/front"},
		Controllers: &ControllerConfig{Binary: "/opt/hb/bin/hpcburst-controller"},
		FrontRun:    &FrontRunConfig{Binary: "/opt/hb/bin/hpcburst-front", Config: "/etc/hb/front.json"},
		Frps:        &FrpsRunConfig{Binary: "/opt/hb/frp-0.61.1/frps", Version: "0.61.1"},
		RelayKeeper: true, BulkPath: true, InstanceRouter: "envoy",
		EventLog: &EventLogConfig{Caps: eventlog.Caps{Events: 3 << 30, Usage: 1 << 30}, Floor: 20_000_000_000},
	}
}

// The file gives back every option the start ran with, compared with this test's own literal
// values, not with the record it was built from. No release is kept, so the store's version rule
// picks it at the resume, and no manifests directory.
func TestLastUpCarriesEveryOptionBack(t *testing.T) {
	l, err := newLayout(shortDir(t))
	if err != nil {
		t.Fatal(err)
	}
	lu, err := lastUpFrom(keptState(t), "/opt/hb/bins", true, "up", time.Date(2026, 12, 26, 21, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	// Since schema 2 the file holds the build's digests too, under builds (HBEP-11, amended 2026-12-29).
	lu.Builds = &BuildDigests{Hpcburst: strings.Repeat("a", 64), Controller: strings.Repeat("b", 64), Front: strings.Repeat("c", 64),
		AgentBuilds: map[string]string{"hb-agent-x86_64": strings.Repeat("d", 64)}}
	if err := l.saveLastUp(lu); err != nil {
		t.Fatal(err)
	}
	back, err := ReadLastUp(l.dir)
	if err != nil {
		t.Fatal(err)
	}
	o := back.Options(l.dir)
	checks := []struct {
		name      string
		got, want any
	}{
		{"StateDir", o.StateDir, l.dir},
		{"BinDir", o.BinDir, "/opt/hb/bins"},
		{"PortBase", o.PortBase, 29800},
		{"Nice", o.Nice, 7},
		{"Front", o.Front, Front{Mode: "ssh", Addr: "gw.example.test:2222", KeyPath: "/opt/hb/keys/front"}},
		{"FrontAddrExternal", o.FrontAddrExternal, true},
		{"ControllerBin", o.ControllerBin, "/opt/hb/bin/hpcburst-controller"},
		{"FrontConfig", o.FrontConfig, "/etc/hb/front.json"},
		{"FrontBin", o.FrontBin, "/opt/hb/bin/hpcburst-front"},
		{"FrpsBin", o.FrpsBin, "/opt/hb/frp-0.61.1/frps"},
		{"RelayKeeper", o.RelayKeeper, true},
		{"BulkPath", o.BulkPath, true},
		{"InstanceRouter", o.InstanceRouter, "envoy"},
		{"EventLog", o.EventLog, true},
		{"EventLogEventsCap", o.EventLogEventsCap, ByteSize(3 << 30)},
		{"EventLogUsageCap", o.EventLogUsageCap, ByteSize(1 << 30)},
		{"EventLogFloor", o.EventLogFloor, ByteSize(20_000_000_000)},
		{"Version", o.Version, ""},
		{"ManifestsDir", o.ManifestsDir, ""},
		{"Preflight", o.Preflight, false}, // the caller sets it
		{"ExactBinaries", o.ExactBinaries, true},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, c.got, c.want)
		}
	}
	raw, err := os.ReadFile(l.lastUpFile())
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"version", "binary", "binary_sha256", "processes"} {
		if _, ok := m[k]; ok {
			t.Errorf("last-up.json holds %q; it keeps options, not the record or a release", k)
		}
	}
	// The digests are a record of the build, not an option, and still no release or the record's k3s binary: they
	// sit under their own member, which holds the four digests and nothing else, and the resume above ignores them.
	b, ok := m["builds"].(map[string]any)
	if !ok {
		t.Fatalf("last-up.json holds no builds: %s", raw)
	}
	for k := range b {
		if k != "hpcburst" && k != "controller" && k != "front" && k != "agent_builds" {
			t.Errorf("builds holds %q; it keeps the build's digests only", k)
		}
	}
	if back.Builds == nil || back.Builds.Controller != strings.Repeat("b", 64) || back.Builds.AgentBuilds["hb-agent-x86_64"] != strings.Repeat("d", 64) {
		t.Errorf("the digests read back: %+v", back.Builds)
	}
}

// A relative binary directory is made absolute at the start, so a resume from another working
// directory (a systemd unit) finds it.
func TestLastUpMakesTheBinDirAbsolute(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	st := keptState(t)
	st.Front.KeyPath = "keys/front" // up keeps --front-key as given
	lu, err := lastUpFrom(st, "bins", false, "up", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(dir, "bins"); lu.BinDir != want {
		t.Errorf("bin_dir %q, want %q", lu.BinDir, want)
	}
	if want := filepath.Join(dir, "keys", "front"); lu.Front.KeyPath != want {
		t.Errorf("front.key_path %q, want %q", lu.Front.KeyPath, want)
	}
}

// A resume starts what the last start ran and nothing more: an empty controller or frps binary in
// the file means none ran, so none is started, not the default found beside hpcburst or under the
// binary directory. A fresh up keeps the defaults.
func TestAResumeStartsNoBinaryTheLastStartDidNotRun(t *testing.T) {
	resume := LastUp{Schema: lastUpSchema, BinDir: "/b", PortBase: 29800}.Options("/s")
	if got := exactControllerBin(resume, "/found/beside/hpcburst-controller"); got != "" {
		t.Errorf("a resume of a start with no controllers runs %q", got)
	}
	if wantsFrps(resume) {
		t.Error("a resume of a start with no frps looks for frps")
	}
	ran := LastUp{Schema: lastUpSchema, BinDir: "/b", PortBase: 29800, ControllerBin: "/c/hpcburst-controller", FrpsBin: "/f/frps"}.Options("/s")
	if got := exactControllerBin(ran, "/c/hpcburst-controller"); got != "/c/hpcburst-controller" || !wantsFrps(ran) {
		t.Errorf("a resume of a start with controllers and frps: %q, frps %v", got, wantsFrps(ran))
	}
	fresh := UpOptions{}
	if got := exactControllerBin(fresh, "/found/beside/hpcburst-controller"); got != "/found/beside/hpcburst-controller" || !wantsFrps(fresh) {
		t.Errorf("a fresh up: %q, frps %v; want the defaults", got, wantsFrps(fresh))
	}
}

func TestReadLastUpRefusesWhatUpCannotRunFrom(t *testing.T) {
	good, err := lastUpFrom(keptState(t), "/opt/hb/bins", false, "up", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	write := func(t *testing.T, v any) string {
		t.Helper()
		l, err := newLayout(shortDir(t))
		if err != nil {
			t.Fatal(err)
		}
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(l.lastUpFile(), b, 0o600); err != nil {
			t.Fatal(err)
		}
		return l.dir
	}
	relative := good
	relative.FrontConfig = "front.json"
	relativeKey := good
	relativeKey.Front.KeyPath = "keys/front"
	otherSchema := good
	otherSchema.Schema = 3
	schema1Builds := good
	schema1Builds.Schema = 1
	schema1Builds.Builds = &BuildDigests{Hpcburst: strings.Repeat("a", 64)}
	badDigest := good
	badDigest.Builds = &BuildDigests{Hpcburst: "not-a-digest"}
	badName := good
	badName.Builds = &BuildDigests{Hpcburst: strings.Repeat("a", 64), AgentBuilds: map[string]string{"../hb-agent-x86_64": strings.Repeat("d", 64)}}
	noBinDir := good
	noBinDir.BinDir = ""
	cases := []struct {
		name string
		v    any
		want string
	}{
		{"a relative path", relative, `front_config "front.json" is not an absolute path`},
		{"a relative key", relativeKey, `front.key_path "keys/front" is not an absolute path`},
		{"another schema", otherSchema, "schema 3"},
		{"builds in schema 1", schema1Builds, "schema 1 holds no builds"},
		{"a digest that is not sha256", badDigest, "is not a sha256 digest"},
		{"an agent build that is no build's name", badName, "no agent, frpc or Envoy build"},
		{"no bin dir", noBinDir, "no bin_dir"},
		{"an unknown member", map[string]any{"schema": 1, "bin_dir": "/b", "port_base": 29800, "front": map[string]any{}, "portbase": 1}, "unknown field"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := ReadLastUp(write(t, c.v))
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("got %v, want an error with %q", err, c.want)
			}
		})
	}
	t.Run("no file", func(t *testing.T) {
		_, err := ReadLastUp(shortDir(t))
		if !errors.Is(err, ErrNoLastUp) {
			t.Fatalf("got %v, want ErrNoLastUp", err)
		}
	})
	// A schema-1 file, written before the digests were kept, still resumes: it reads as one with no digests.
	t.Run("schema 1", func(t *testing.T) {
		old := good
		old.Schema = 1
		lu, err := ReadLastUp(write(t, old))
		if err != nil || lu.Schema != 1 || lu.Builds != nil || lu.BinDir != "/opt/hb/bins" {
			t.Fatalf("got %+v, %v; want the schema-1 file read, with no digests", lu, err)
		}
	})
}

// The file is private and written atomically; the record's own cleanup, which down and a stale
// record's replacement run, leaves it.
func TestLastUpIsPrivateAndOutlivesTheRecord(t *testing.T) {
	l, err := newLayout(shortDir(t))
	if err != nil {
		t.Fatal(err)
	}
	lu, err := lastUpFrom(keptState(t), "/opt/hb/bins", false, "up", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if err := l.saveLastUp(lu); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(l.lastUpFile())
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("mode: %v, %v", fi, err)
	}
	ents, _ := os.ReadDir(l.dir)
	for _, e := range ents {
		if strings.Contains(e.Name(), ".tmp") {
			t.Errorf("leftover %s", e.Name())
		}
	}
	before, _ := os.ReadFile(l.lastUpFile())
	if err := os.WriteFile(l.stateFile(), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := l.clearRecord(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(l.stateFile()); !os.IsNotExist(err) {
		t.Fatalf("clearRecord left the record: %v", err)
	}
	after, err := os.ReadFile(l.lastUpFile())
	if err != nil || string(after) != string(before) {
		t.Fatalf("clearRecord changed last-up.json: %v", err)
	}
}

// withBinaryFiles points st's controller and front at files that exist, each with its own bytes, so that a start's
// digests can be read; keptState's literal paths are no files.
func withBinaryFiles(t *testing.T, st *State) {
	t.Helper()
	dir := t.TempDir()
	ctl, front := filepath.Join(dir, ControllerBinName), filepath.Join(dir, FrontBinName)
	for p, c := range map[string]string{ctl: "a controller build", front: "a front build"} {
		if err := os.WriteFile(p, []byte(c), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	st.Controllers = &ControllerConfig{Binary: ctl}
	st.FrontRun = &FrontRunConfig{Binary: front, Config: st.FrontRun.Config}
}

// A failure to keep the file is a warning, never a failed start.
func TestKeepLastUpWarnsOnFailure(t *testing.T) {
	l, err := newLayout(shortDir(t))
	if err != nil {
		t.Fatal(err)
	}
	st := keptState(t)
	st.Ports = Ports{} // a port base of 0 can't be resumed from
	var log strings.Builder
	w := l.keepLastUp(st, "/opt/hb/bins", false, "up", &log)
	if !strings.Contains(w, "not kept for up --resume") || !strings.Contains(log.String(), w) {
		t.Fatalf("warning %q, log %q", w, log.String())
	}
	if _, err := os.Stat(l.lastUpFile()); !os.IsNotExist(err) {
		t.Fatalf("a refused file was written: %v", err)
	}
}

// A successful upgrade keeps its options from the new record, written by "upgrade", and carries
// --front-addr-external from the previous file, which the record does not hold.
func TestUpgradeKeepsItsOptionsAndTheExternalAddress(t *testing.T) {
	l, err := newLayout(shortDir(t))
	if err != nil {
		t.Fatal(err)
	}
	st := keptState(t)
	st.Front = Front{Mode: "direct", Addr: "198.51.100.7:8443"}
	prev, err := lastUpFrom(st, "/opt/hb/old-bins", true, "up", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if err := l.saveLastUp(prev); err != nil {
		t.Fatal(err)
	}
	nst := keptState(t)
	nst.Front = Front{Mode: "direct", Addr: "198.51.100.7:8443"}
	nst.Version = "v1.37.1+k3s1"
	withBinaryFiles(t, nst) // the digests are read from them
	if w := l.keepUpgradeLastUp(nst, "/opt/hb/new-bins", nil); w != "" {
		t.Fatal(w)
	}
	got, err := l.readLastUp()
	if err != nil {
		t.Fatal(err)
	}
	if got.WrittenBy != "upgrade" || got.BinDir != "/opt/hb/new-bins" || !got.FrontAddrExternal {
		t.Errorf("after the upgrade: by %q, bin_dir %q, front_addr_external %v; want upgrade, /opt/hb/new-bins, true", got.WrittenBy, got.BinDir, got.FrontAddrExternal)
	}
	// With no earlier file (a stack started before last-up.json existed), the upgrade writes one,
	// without the flag.
	l2, err := newLayout(shortDir(t))
	if err != nil {
		t.Fatal(err)
	}
	if w := l2.keepUpgradeLastUp(nst, "/opt/hb/new-bins", nil); w != "" {
		t.Fatal(w)
	}
	if got, err := l2.readLastUp(); err != nil || got.FrontAddrExternal {
		t.Errorf("an upgrade with no earlier file: %+v, %v; want a file without the flag", got, err)
	}
}

// An upgrade takes a relative front key from the previous file, made absolute in the first up's
// working directory, never from its own; with no previous file it keeps nothing, with a warning.
func TestUpgradeCarriesARelativeFrontKeyFromThePreviousFile(t *testing.T) {
	l, err := newLayout(shortDir(t))
	if err != nil {
		t.Fatal(err)
	}
	first := t.TempDir()
	t.Chdir(first)
	st := keptState(t)
	st.Front.KeyPath = "dial-home-key" // as up records it, relative to its working directory
	prev, err := lastUpFrom(st, "/opt/hb/bins", false, "up", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if err := l.saveLastUp(prev); err != nil {
		t.Fatal(err)
	}
	t.Chdir(t.TempDir())   // the upgrade runs elsewhere
	withBinaryFiles(t, st) // the digests are read from them
	if w := l.keepUpgradeLastUp(st, "/opt/hb/bins", nil); w != "" {
		t.Fatal(w)
	}
	got, err := l.readLastUp()
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(first, "dial-home-key"); got.Front.KeyPath != want || got.WrittenBy != "upgrade" {
		t.Errorf("after the upgrade: key %q by %q; want %q by upgrade", got.Front.KeyPath, got.WrittenBy, want)
	}
	l2, err := newLayout(shortDir(t))
	if err != nil {
		t.Fatal(err)
	}
	var log strings.Builder
	if w := l2.keepUpgradeLastUp(st, "/opt/hb/bins", &log); !strings.Contains(w, "relative to the first up's working directory") {
		t.Errorf("no previous file, a relative key: warning %q", w)
	}
	if _, err := os.Stat(l2.lastUpFile()); !os.IsNotExist(err) {
		t.Errorf("a file was kept with a key resolved against the upgrade's directory: %v", err)
	}
}

// Up itself honours ExactBinaries: with a default controller beside the executable, a resume of a
// start that ran none finds none, so a front configuration is refused for want of controllers; and
// with a default frps under the binary directory (here an impostor the pin refuses), a resume of a
// start that ran no frps never looks at it.
func TestUpHonoursExactBinaries(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	beside := filepath.Join(filepath.Dir(exe), ControllerBinName)
	if _, err := os.Stat(beside); err == nil {
		t.Skipf("%s already exists beside the test binary", beside)
	}
	if err := os.WriteFile(beside, []byte("#!/bin/sh\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Remove(beside) })
	cfg := filepath.Join(t.TempDir(), "front.json")
	if err := os.WriteFile(cfg, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	frontBin := fakeControllerBin(t) // any regular file
	base := UpOptions{BinDir: t.TempDir(), PortBase: 29840, FrontConfig: cfg, FrontBin: frontBin}
	resume, fresh := base, base
	resume.StateDir, resume.ExactBinaries = shortDir(t), true
	fresh.StateDir = shortDir(t)
	if _, err := Up(context.Background(), resume); err == nil || !strings.Contains(err.Error(), "no controller binary was found") {
		t.Errorf("a resume of a start with no controllers: got %v, want the refusal for want of controllers", err)
	}
	if _, err := Up(context.Background(), fresh); err != nil && strings.Contains(err.Error(), "no controller binary was found") {
		t.Errorf("a fresh up did not find the default controller beside hpcburst: %v", err)
	}

	bins := t.TempDir()
	if err := os.MkdirAll(filepath.Join(bins, FrpDirName(DefaultFrpVersion)), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bins, FrpDirName(DefaultFrpVersion), "frps"), []byte("not the pinned frps"), 0o755); err != nil {
		t.Fatal(err)
	}
	withCtl := UpOptions{BinDir: bins, PortBase: 29840, ControllerBin: fakeControllerBin(t)}
	resume, fresh = withCtl, withCtl
	resume.StateDir, resume.ExactBinaries = shortDir(t), true
	fresh.StateDir = shortDir(t)
	if _, err := Up(context.Background(), resume); err != nil && strings.Contains(err.Error(), "frps") {
		t.Errorf("a resume of a start with no frps looked at the default frps: %v", err)
	}
	if _, err := Up(context.Background(), fresh); err == nil || !strings.Contains(err.Error(), "frps") {
		t.Errorf("a fresh up did not look at the default frps (the impostor should fail the pin): %v", err)
	}
}
