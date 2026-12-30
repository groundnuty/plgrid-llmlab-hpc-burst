package launcher

// The launcher's half of the front's client keys and its restart (HBEP-10, Client keys and the front's
// restart; HBEP-11, the launcher; #834, amended 2026-12-29), on a real supervisor with the fake front
// (testdata/fakecontroller installed as hpcburst-front), and status's keyless probe on the fake host. The
// real front's side of the reload, and the commands against it, are in cmd/hpcburst (keys_front_test.go).

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestFindFrontConfigOrder: --front-config first; else the record of the running host's front; else
// last-up.json, which down keeps; with none, ErrNoFrontConfig.
func TestFindFrontConfigOrder(t *testing.T) {
	l, err := newLayout(filepath.Join(shortDir(t), "st"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(l.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := FindFrontConfig(l.dir, ""); !errors.Is(err, ErrNoFrontConfig) {
		t.Fatalf("an empty state directory: %v, want ErrNoFrontConfig", err)
	}
	lu := LastUp{Schema: lastUpSchema, BinDir: "/opt/bin", PortBase: 29800, FrontConfig: "/etc/hb/last-front.json"}
	if err := l.saveLastUp(lu); err != nil {
		t.Fatal(err)
	}
	if f, err := FindFrontConfig(l.dir, ""); err != nil || f.Path != lu.FrontConfig || f.Source != FrontConfigFromLastUp || f.Recorded != "" {
		t.Fatalf("with last-up.json only: %+v, %v", f, err)
	}
	st := &State{Version: "v1.36.5+k3s1", Procs: []ProcRec{{Name: "k3s", PID: 4242, StartTicks: 1, BootID: "boot-A"}},
		FrontRun: &FrontRunConfig{Binary: "/opt/bin/hpcburst-front", Config: "/etc/hb/running-front.json"}}
	if err := l.saveState(st); err != nil {
		t.Fatal(err)
	}
	if f, err := FindFrontConfig(l.dir, ""); err != nil || f.Path != st.FrontRun.Config || f.Source != FrontConfigFromRecord || !f.RecordedIsThis() {
		t.Fatalf("with a record: %+v, %v", f, err)
	}
	f, err := FindFrontConfig(l.dir, "/etc/hb/other.json")
	if err != nil || f.Path != "/etc/hb/other.json" || f.Source != FrontConfigFromFlag || f.Recorded != st.FrontRun.Config || f.RecordedIsThis() {
		t.Fatalf("with --front-config: %+v, %v", f, err)
	}
	// The same file by another path is the running front's configuration.
	cfgFile := filepath.Join(t.TempDir(), "front.json")
	if err := os.WriteFile(cfgFile, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(t.TempDir(), "link.json")
	if err := os.Symlink(cfgFile, link); err != nil {
		t.Fatal(err)
	}
	if !(FrontConfigFound{Path: link, Recorded: cfgFile}).RecordedIsThis() {
		t.Error("a link to the recorded configuration is not the recorded configuration")
	}
	// A last start with no front names no configuration.
	st2 := filepath.Join(shortDir(t), "st2")
	l2, _ := newLayout(st2)
	if err := os.MkdirAll(l2.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := l2.saveLastUp(LastUp{Schema: lastUpSchema, BinDir: "/opt/bin", PortBase: 29800}); err != nil {
		t.Fatal(err)
	}
	if _, err := FindFrontConfig(l2.dir, ""); !errors.Is(err, ErrNoFrontConfig) {
		t.Fatalf("a last start with no front: %v, want ErrNoFrontConfig", err)
	}
}

func TestResolveKeysFileAndProbeAddr(t *testing.T) {
	if got := ResolveKeysFile("/st", "keys/client.json"); got != "/st/keys/client.json" {
		t.Errorf("a relative keys file resolves to %s, want it under the state directory", got)
	}
	if got := ResolveKeysFile("/st", "/etc/keys.json"); got != "/etc/keys.json" {
		t.Errorf("an absolute keys file resolves to %s", got)
	}
	for in, want := range map[string]string{
		"0.0.0.0:8000":   "127.0.0.1:8000",
		"[::]:8000":      "[::1]:8000",
		":8000":          "127.0.0.1:8000",
		"127.0.0.1:8000": "127.0.0.1:8000",
		"10.1.2.3:9000":  "10.1.2.3:9000",
	} {
		if got, err := ProbeAddr(in); err != nil || got != want {
			t.Errorf("ProbeAddr(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
}

// clientStub answers GET /v1/models with code, standing in for the front's client port.
// newFrontClient steers the next front the supervisor starts to listen, as its client port, on a loopback port the
// kernel chooses (so no other process can hold it), and to answer a keyless GET /v1/models there with code. It
// returns restart front's ClientAddr: the address the newest front recorded binding, so the probe reaches the new
// front's own client port, which restart front checks the new front holds.
func (f *ctlFixture) newFrontClient(code int) func(string) (string, error) {
	f.t.Helper()
	f.steer("models-code", strconv.Itoa(code))
	f.steer("listen-tcp", "127.0.0.1:0")
	f.t.Cleanup(func() { f.unsteer("listen-tcp"); f.unsteer("models-code") })
	return func(string) (string, error) {
		files, _ := filepath.Glob(filepath.Join(f.ctl, "extra-bound-*"))
		var newest string
		var at time.Time
		for _, p := range files {
			if strings.HasSuffix(p, ".tmp") {
				continue
			}
			if st, err := os.Stat(p); err == nil && st.ModTime().After(at) {
				newest, at = p, st.ModTime()
			}
		}
		if newest == "" {
			return "", errors.New("no front has recorded its client port yet")
		}
		var bound []string
		if b, err := os.ReadFile(newest); err != nil || json.Unmarshal(b, &bound) != nil {
			return "", errors.New("the front's record of its bound ports cannot be read: " + newest)
		}
		for _, l := range bound {
			if a, ok := strings.CutPrefix(l, "tcp "); ok {
				return a, nil
			}
		}
		return "", errors.New(newest + " names no TCP address")
	}
}

func clientStub(t *testing.T, code int) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/models" || r.Header.Get("Authorization") != "" {
			w.WriteHeader(http.StatusTeapot)
			return
		}
		w.WriteHeader(code)
	}))
	t.Cleanup(srv.Close)
	u, _ := url.Parse(srv.URL)
	return u.Host
}

// closedAddr is a loopback address that nothing listens on.
func closedAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	return addr
}

// TestStatusFrontClientKeysAndProbe: with the reader of the front's configuration, status reads /healthz's
// keys and probes the client port with no key, under --no-api. 401 is healthy; a 200 (keys not enforced), a
// closed port, and any other answer are unhealthy; none in force is unhealthy, and so is a body that is not
// JSON; a JSON body with no keys member (a front built before v0.1.0-alpha.6) is KeysNotReported and healthy,
// the probe still made (the science agent's rulings of 30 Dec 2026); a lastError with a set in force is degraded, exit 0. Nothing is probed while the
// front's /healthz does not answer, and nothing at all when no front is configured.
func TestStatusFrontClientKeysAndProbe(t *testing.T) {
	const okKeys = `"keys":{"generation":3,"loadedAt":"2026-12-29T00:00:00.000Z","count":2,"sha256":"aa","attempts":2,"lastAttemptAt":"2026-12-29T00:00:00.000Z","lastAttemptSha256":"aa","lastError":""}`
	const rejected = `"keys":{"generation":3,"loadedAt":"2026-12-29T00:00:00.000Z","count":2,"sha256":"aa","attempts":3,"lastAttemptAt":"2026-12-29T00:01:00.000Z","lastAttemptSha256":"bb","lastError":"an id appears twice"}`
	const noneInForce = `"keys":{"generation":1,"count":0,"sha256":"aa","attempts":0,"lastError":""}`
	front := func(t *testing.T, body string, addr func(string) (string, error)) *StatusReport {
		t.Helper()
		s := newSupervisedFakeHost(t)
		*s.body = `{"synced":true,"usage":{"state":"ok"},` + body + `}`
		s.st.FrontRun = &FrontRunConfig{Binary: "/opt/hpcburst-front", Config: "/etc/hb/front.json"}
		if err := s.l.saveState(s.st); err != nil {
			t.Fatal(err)
		}
		s.writeSupervisorFile(s.supRec, EntryRecord{Name: "front", Health: s.health, State: entryRunning, Proc: &s.childRec})
		rep, err := Status(context.Background(), StatusOptions{StateDir: s.l.dir, NoAPI: true, NoGCProbe: true, FrontClientAddr: addr})
		if err != nil {
			t.Fatal(err)
		}
		return rep
	}
	at := func(addr string) func(string) (string, error) {
		return func(cfg string) (string, error) {
			if cfg != "/etc/hb/front.json" {
				return "", errors.New("asked for another configuration: " + cfg)
			}
			return addr, nil
		}
	}
	reasons := func(r *StatusReport) string { return strings.Join(r.Reasons, "; ") }
	t.Run("401 and keys in force: healthy", func(t *testing.T) {
		addr := clientStub(t, http.StatusUnauthorized)
		rep := front(t, okKeys, at(addr))
		c := rep.Controllers[0]
		if rep.Health != Healthy || c.ClientProbe == nil || c.ClientProbe.Status != 401 || c.ClientProbe.Addr != addr || c.Keys == nil || c.Keys.Count != 2 || c.Degraded != "" {
			t.Fatalf("health %s (%s), front %+v, probe %+v", rep.Health, reasons(rep), c, c.ClientProbe)
		}
	})
	t.Run("200: keys not enforced, unhealthy", func(t *testing.T) {
		rep := front(t, okKeys, at(clientStub(t, http.StatusOK)))
		if rep.Health != Unhealthy || !strings.Contains(reasons(rep), "answered 200, not 401: client keys are not enforced") || rep.Controllers[0].ClientProbe.Status != 200 {
			t.Fatalf("health %s: %s", rep.Health, reasons(rep))
		}
	})
	t.Run("another answer: unhealthy", func(t *testing.T) {
		rep := front(t, okKeys, at(clientStub(t, http.StatusNotFound)))
		if rep.Health != Unhealthy || !strings.Contains(reasons(rep), "answered 404, not 401") {
			t.Fatalf("health %s: %s", rep.Health, reasons(rep))
		}
	})
	t.Run("a closed port: unhealthy", func(t *testing.T) {
		addr := closedAddr(t)
		rep := front(t, okKeys, at(addr))
		if rep.Health != Unhealthy || !strings.Contains(reasons(rep), "a request with no key to its client address "+addr+" failed") || rep.Controllers[0].ClientProbe.Error == "" {
			t.Fatalf("health %s: %s", rep.Health, reasons(rep))
		}
	})
	t.Run("an unspecified host is dialled on loopback", func(t *testing.T) {
		addr := clientStub(t, http.StatusUnauthorized)
		_, port, _ := net.SplitHostPort(addr)
		rep := front(t, okKeys, at("0.0.0.0:"+port))
		if p := rep.Controllers[0].ClientProbe; rep.Health != Healthy || p.Dialled != "127.0.0.1:"+port || p.Status != 401 {
			t.Fatalf("health %s (%s), probe %+v", rep.Health, reasons(rep), p)
		}
	})
	t.Run("no keys member: keys not reported, healthy", func(t *testing.T) {
		addr := clientStub(t, http.StatusUnauthorized)
		rep := front(t, `"other":1`, at(addr))
		c := rep.Controllers[0]
		if rep.Health != Healthy || len(rep.Reasons) != 0 || c.Keys != nil || c.KeysNote != KeysNotReported || c.Degraded != "" ||
			c.ClientProbe == nil || c.ClientProbe.Status != 401 || c.ClientProbe.Addr != addr {
			t.Fatalf("health %s (%s), front %+v, probe %+v", rep.Health, reasons(rep), c, c.ClientProbe)
		}
	})
	t.Run("no keys member and keys not enforced: unhealthy", func(t *testing.T) {
		rep := front(t, `"other":1`, at(clientStub(t, http.StatusOK)))
		if rep.Health != Unhealthy || !strings.Contains(reasons(rep), "answered 200, not 401: client keys are not enforced") || rep.Controllers[0].KeysNote != KeysNotReported {
			t.Fatalf("health %s (%s), note %q", rep.Health, reasons(rep), rep.Controllers[0].KeysNote)
		}
	})
	t.Run("a body that is not JSON: unhealthy, not taken for an older front", func(t *testing.T) {
		s := newSupervisedFakeHost(t)
		*s.body = `{"synced":true,"usage":{"state":"ok"},"keys":{"generation":3,"count":2` // cut short
		s.st.FrontRun = &FrontRunConfig{Binary: "/opt/hpcburst-front", Config: "/etc/hb/front.json"}
		if err := s.l.saveState(s.st); err != nil {
			t.Fatal(err)
		}
		s.writeSupervisorFile(s.supRec, EntryRecord{Name: "front", Health: s.health, State: entryRunning, Proc: &s.childRec})
		rep, err := Status(context.Background(), StatusOptions{StateDir: s.l.dir, NoAPI: true, NoGCProbe: true, FrontClientAddr: at(clientStub(t, http.StatusUnauthorized))})
		if err != nil {
			t.Fatal(err)
		}
		if rep.Health != Unhealthy || !strings.Contains(reasons(rep), "not JSON, so its client keys could not be read") || rep.Controllers[0].KeysNote != "" {
			t.Fatalf("health %s (%s), note %q", rep.Health, reasons(rep), rep.Controllers[0].KeysNote)
		}
	})
	t.Run("no key in force: unhealthy", func(t *testing.T) {
		rep := front(t, noneInForce, at(clientStub(t, http.StatusUnauthorized)))
		if rep.Health != Unhealthy || !strings.Contains(reasons(rep), "0 client keys are in force") || rep.Controllers[0].KeysNote != "" {
			t.Fatalf("health %s (%s), note %q", rep.Health, reasons(rep), rep.Controllers[0].KeysNote)
		}
	})
	t.Run("a rejected file with a set in force: degraded, healthy", func(t *testing.T) {
		rep := front(t, rejected, at(clientStub(t, http.StatusUnauthorized)))
		if c := rep.Controllers[0]; rep.Health != Healthy || len(rep.Reasons) != 0 || c.Degraded != DegradedKeysRejected {
			t.Fatalf("health %s (%s), degraded %q", rep.Health, reasons(rep), c.Degraded)
		}
	})
	t.Run("the configuration cannot be read: unhealthy, no probe", func(t *testing.T) {
		rep := front(t, okKeys, func(string) (string, error) { return "", errors.New("front configuration: unknown field") })
		if rep.Health != Unhealthy || !strings.Contains(reasons(rep), "keyless probe was not made") {
			t.Fatalf("health %s: %s", rep.Health, reasons(rep))
		}
	})
	t.Run("/healthz does not answer: no probe, the existing reason stands", func(t *testing.T) {
		asked := false
		s := newSupervisedFakeHost(t)
		*s.code = http.StatusServiceUnavailable
		*s.body = `{"synced":false,` + okKeys + `}`
		s.st.FrontRun = &FrontRunConfig{Binary: "/opt/hpcburst-front", Config: "/etc/hb/front.json"}
		if err := s.l.saveState(s.st); err != nil {
			t.Fatal(err)
		}
		s.writeSupervisorFile(s.supRec, EntryRecord{Name: "front", Health: s.health, State: entryRunning, Proc: &s.childRec})
		rep, err := Status(context.Background(), StatusOptions{StateDir: s.l.dir, NoAPI: true, FrontClientAddr: func(string) (string, error) { asked = true; return "", nil }})
		if err != nil {
			t.Fatal(err)
		}
		p := rep.Controllers[0].ClientProbe
		if asked || rep.Health != Unhealthy || !strings.Contains(reasons(rep), "503") || strings.Contains(reasons(rep), "no key") || p == nil || p.Skipped == "" {
			t.Fatalf("asked %v, health %s (%s), probe %+v", asked, rep.Health, reasons(rep), p)
		}
	})
	t.Run("no front configured: no probe", func(t *testing.T) {
		s := newSupervisedFakeHost(t) // its one entry is the controller
		rep, err := Status(context.Background(), StatusOptions{StateDir: s.l.dir, NoAPI: true, FrontClientAddr: func(string) (string, error) { t.Error("asked"); return "", nil }})
		if err != nil {
			t.Fatal(err)
		}
		if rep.Health != Healthy || rep.Controllers[0].ClientProbe != nil {
			t.Fatalf("health %s, entries %+v", rep.Health, rep.Controllers)
		}
	})
}

// TestUpgradeHealthCheckTakesAFrontWithoutKeys: upgrade's health check before anything stops
// (realUpgradeOps.health, upgrade.go) passes on a host whose front answers /healthz with no keys member, as a
// front built before v0.1.0-alpha.6 answers, while the keyless probe answers 401: the front's line says
// KeysNotReported (the science agent's rulings of 30 Dec 2026, #145; every alpha.5 host was refused). That
// holds with no last-up.json and with alpha.5's schema-1 one, which keeps no digests; a host whose last start
// kept the front's digest (schema 2, a launcher from alpha.6 on) is still refused for the missing member, and so
// is one whose last-up.json is there but can't be read or parsed (amended 2026-12-30). A front that states its
// keys with none in force is still refused, and so is a front without the member whose client port serves a
// request with no key. The /healthz bodies and the records are written here by hand, never by the code under
// test. The check runs with --no-api and no GC probe, which reach k3s; upgrade passes neither.
func TestUpgradeHealthCheckTakesAFrontWithoutKeys(t *testing.T) {
	// alpha.5's last-up.json (schema 1, no digests), and one written from alpha.6 on (schema 2, the front's digest).
	const lastUpAlpha5 = `{"schema":1,"written_by":"up","written_at":"2026-12-20T10:00:00Z","bin_dir":"/opt/hb/bin","port_base":29840,"front":{},"front_config":"/etc/hb/front.json","front_bin":"/opt/hpcburst-front"}`
	lastUpAlpha6 := `{"schema":2,"written_by":"up","written_at":"2026-12-30T01:00:00Z","bin_dir":"/opt/hb/bin","port_base":29840,"front":{},"front_config":"/etc/hb/front.json","front_bin":"/opt/hpcburst-front",` +
		`"builds":{"hpcburst":"` + strings.Repeat("a", 64) + `","front":"` + strings.Repeat("c", 64) + `","agent_builds":{}}}`
	const noKeys = `{"synced":true,"viewAge":"1s","usage":{"state":"ok","lostRecords":0}}`
	host := func(t *testing.T, body string, code int, lastUp ...string) StatusOptions {
		t.Helper()
		s := newSupervisedFakeHost(t)
		*s.body = body
		s.st.FrontRun = &FrontRunConfig{Binary: "/opt/hpcburst-front", Config: "/etc/hb/front.json"}
		if err := s.l.saveState(s.st); err != nil {
			t.Fatal(err)
		}
		for _, lu := range lastUp {
			if err := os.WriteFile(filepath.Join(s.l.dir, "last-up.json"), []byte(lu), 0o600); err != nil {
				t.Fatal(err)
			}
			// The record must be one the launcher reads, or a pass would only be the no-record case again.
			if _, err := ReadLastUp(s.l.dir); err != nil {
				t.Fatalf("the hand-written last-up.json is not read: %v", err)
			}
		}
		s.writeSupervisorFile(s.supRec, EntryRecord{Name: "front", Health: s.health, State: entryRunning, Proc: &s.childRec})
		addr := clientStub(t, code)
		return StatusOptions{StateDir: s.l.dir, NoAPI: true, NoGCProbe: true, FrontClientAddr: func(string) (string, error) { return addr, nil }}
	}
	for _, c := range []struct {
		name   string
		lastUp []string
	}{{"no last-up.json", nil}, {"alpha.5's last-up.json", []string{lastUpAlpha5}}} {
		t.Run("no keys member, 401, "+c.name+": passes, keys not reported", func(t *testing.T) {
			so := host(t, noKeys, http.StatusUnauthorized, c.lastUp...)
			if err := (realUpgradeOps{}).health(context.Background(), so); err != nil {
				t.Fatalf("the health check before the upgrade refused a front with no keys member: %v", err)
			}
			rep, err := Status(context.Background(), so)
			if err != nil {
				t.Fatal(err)
			}
			f := rep.Controllers[0]
			if f.Name != "front" || f.KeysNote != KeysNotReported || f.Keys != nil || f.ClientProbe == nil || f.ClientProbe.Status != 401 {
				t.Fatalf("front %+v, probe %+v", f, f.ClientProbe)
			}
		})
	}
	t.Run("no keys member, a last start that kept the front's digest: refused", func(t *testing.T) {
		so := host(t, noKeys, http.StatusUnauthorized, lastUpAlpha6)
		err := (realUpgradeOps{}).health(context.Background(), so)
		if err == nil || !strings.Contains(err.Error(), "states no client keys (no keys member), though the host's last start kept the front's digest") {
			t.Fatalf("the health check before the upgrade: %v", err)
		}
	})
	// A last-up.json that is there but can't be read or parsed says nothing of the launcher that wrote it, so the
	// old reason stands, as for one that kept the front's digest; only none, or one that an older launcher wrote,
	// gets the line (the science agent's note on #925; amended 2026-12-30).
	for _, c := range []struct {
		name  string
		write func(path string) error
	}{
		{"not JSON", func(path string) error { return os.WriteFile(path, []byte(`{"schema":2,`), 0o600) }},
		{"a directory", func(path string) error { return os.Mkdir(path, 0o700) }},
	} {
		t.Run("no keys member, a last-up.json that is "+c.name+": refused", func(t *testing.T) {
			so := host(t, noKeys, http.StatusUnauthorized)
			if err := c.write(filepath.Join(so.StateDir, "last-up.json")); err != nil {
				t.Fatal(err)
			}
			// The record must be there and unreadable, or a refusal would be another case's.
			if _, err := ReadLastUp(so.StateDir); err == nil || errors.Is(err, ErrNoLastUp) {
				t.Fatalf("the hand-made last-up.json reads as %v; want an error that is not ErrNoLastUp", err)
			}
			err := (realUpgradeOps{}).health(context.Background(), so)
			if err == nil || !strings.Contains(err.Error(), "states no client keys (no keys member), and last-up.json") || !strings.Contains(err.Error(), "can't be read") {
				t.Fatalf("the health check before the upgrade: %v", err)
			}
			rep, err := Status(context.Background(), so)
			if err != nil {
				t.Fatal(err)
			}
			if f := rep.Controllers[0]; rep.Health != Unhealthy || f.KeysNote != "" {
				t.Fatalf("status: health %s, front %+v; want unhealthy, with no keys note", rep.Health, f)
			}
		})
	}
	t.Run("keys with none in force: refused", func(t *testing.T) {
		so := host(t, `{"synced":true,"usage":{"state":"ok"},"keys":{"generation":1,"count":0,"sha256":"aa","attempts":0,"lastError":""}}`, http.StatusUnauthorized)
		err := (realUpgradeOps{}).health(context.Background(), so)
		if err == nil || !strings.Contains(err.Error(), "0 client keys are in force") || !strings.Contains(err.Error(), "before upgrading") {
			t.Fatalf("the health check before the upgrade: %v", err)
		}
	})
	t.Run("no keys member, keyless 200: refused", func(t *testing.T) {
		so := host(t, noKeys, http.StatusOK)
		err := (realUpgradeOps{}).health(context.Background(), so)
		if err == nil || !strings.Contains(err.Error(), "client keys are not enforced") {
			t.Fatalf("the health check before the upgrade: %v", err)
		}
	})
}

// frontFixture is a real supervisor, run in this process, with the fake controller and the fake front; the
// state's record names the supervisor (this process) as up records it.
func frontFixture(t *testing.T) *ctlFixture {
	t.Helper()
	f := newCtlFixture(t, Front{})
	withFront(f)
	self, err := newRec(supervisorName, os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	f.st.Procs = append(f.st.Procs, self)
	if err := f.l.saveState(f.st); err != nil {
		t.Fatal(err)
	}
	f.supervise(SuperviseOptions{BackoffMin: 100 * time.Millisecond, BackoffMax: 400 * time.Millisecond, TermGrace: 3 * time.Second})
	f.frontUp()
	return f
}

// frontUp waits for the front to run and answer /healthz, and returns its record.
func (f *ctlFixture) frontUp() EntryRecord {
	f.t.Helper()
	e := f.entryNamed(frontEntryName, "the front to run", func(e EntryRecord) bool { return e.State == entryRunning && e.Proc != nil })
	awaitHealthy(f.t, f.st.Ports.FrontHealthAddr())
	return e
}

// alive reports whether the recorded process still runs, through its pidfd.
func alive(rec ProcRec) bool { v, _ := identify(rec); return v == Ours }

func okCheck(FrontStart) error { return nil }

// TestRestartFrontRestartsTheSupervisedFront: SIGTERM through the front's checked pidfd; the supervisor starts
// it again; the command waits for a new process, /healthz healthy and the keyless probe's 401.
func TestRestartFrontRestartsTheSupervisedFront(t *testing.T) {
	f := frontFixture(t)
	old := f.frontUp()
	var checked FrontStart
	client := f.newFrontClient(http.StatusUnauthorized)
	rep := RestartFront(context.Background(), RestartFrontOptions{StateDir: f.l.dir, Grace: 5 * time.Second, Wait: 30 * time.Second,
		Check:      func(s FrontStart) error { checked = s; return nil },
		ClientAddr: client})
	if rep.Outcome != RestartDone || rep.OldPID != old.Proc.PID || rep.NewPID == 0 || rep.NewPID == old.Proc.PID || rep.Killed || rep.Probe != 401 {
		b, _ := os.ReadFile(f.l.childLog(frontEntryName))
		t.Fatalf("restart: %+v\nthe front's log:\n%s", rep, b)
	}
	if checked.Config != f.st.FrontRun.Config || checked.StateDir != f.l.dir || checked.PortBase != f.st.Ports.Base() {
		t.Errorf("the checks were run on %+v", checked)
	}
	if alive(*old.Proc) {
		t.Error("the old front still runs")
	}
	if e := f.entryNamed(frontEntryName, "the new front", func(e EntryRecord) bool { return e.Proc != nil }); e.LastExit == nil || e.LastExit.Detail != "exit status 0" {
		t.Errorf("the old front ended with %+v, want its own exit on SIGTERM", e.LastExit)
	}
}

// TestRestartFrontKillsAFrontThatOutlivesItsGrace: a front that ignores SIGTERM is killed through the same
// pidfd once the grace is over, since the supervisor kills only on its own stop.
func TestRestartFrontKillsAFrontThatOutlivesItsGrace(t *testing.T) {
	f := frontFixture(t)
	first := f.frontUp()
	// The next front ignores SIGTERM: the running one is ended by hand, and the supervisor starts it again.
	f.steer("ignore-term", "")
	if err := syscall.Kill(first.Proc.PID, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	stubborn := f.entryNamed(frontEntryName, "the stubborn front", func(e EntryRecord) bool {
		return e.State == entryRunning && e.Proc != nil && e.Proc.PID != first.Proc.PID
	})
	awaitHealthy(t, f.st.Ports.FrontHealthAddr())
	f.unsteer("ignore-term")
	client := f.newFrontClient(http.StatusUnauthorized)
	rep := RestartFront(context.Background(), RestartFrontOptions{StateDir: f.l.dir, Grace: time.Second, Wait: 30 * time.Second, Check: okCheck,
		ClientAddr: client})
	if rep.Outcome != RestartDone || !rep.Killed || rep.OldPID != stubborn.Proc.PID {
		t.Fatalf("restart: %+v", rep)
	}
	if e := f.entryNamed(frontEntryName, "the new front", func(e EntryRecord) bool { return e.Proc != nil && e.Proc.PID == rep.NewPID }); e.LastExit == nil || e.LastExit.Detail != "signal: killed" {
		t.Errorf("the stubborn front ended with %+v, want SIGKILL", e.LastExit)
	}
}

// TestRestartFrontInterruptedWithinItsGraceKillsNothing: a restart interrupted after its SIGTERM, within the
// grace, never kills the front: it is stopping as on down (cutting its requests and closing its usage sink),
// and the command ends unknown, saying so.
func TestRestartFrontInterruptedWithinItsGraceKillsNothing(t *testing.T) {
	f := frontFixture(t)
	first := f.frontUp()
	f.steer("ignore-term", "")
	t.Cleanup(func() { f.unsteer("ignore-term") })
	if err := syscall.Kill(first.Proc.PID, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	stubborn := f.entryNamed(frontEntryName, "the stubborn front", func(e EntryRecord) bool {
		return e.State == entryRunning && e.Proc != nil && e.Proc.PID != first.Proc.PID
	})
	awaitHealthy(t, f.st.Ports.FrontHealthAddr())
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	client := f.newFrontClient(http.StatusUnauthorized)
	rep := RestartFront(ctx, RestartFrontOptions{StateDir: f.l.dir, Grace: time.Minute, Wait: 30 * time.Second, Check: okCheck,
		ClientAddr: client})
	if rep.Outcome != RestartUnknown || rep.Killed || !strings.Contains(rep.Detail, "it was not killed") {
		t.Fatalf("an interrupted restart: %+v", rep)
	}
	if syscall.Kill(stubborn.Proc.PID, 0) != nil {
		t.Errorf("the front (pid %d) was killed by an interrupted restart", stubborn.Proc.PID)
	}
	_ = syscall.Kill(stubborn.Proc.PID, syscall.SIGKILL)
}

// TestReloadTrustsOnlyTheHeldFrontsAnswer: a /healthz answer on the front's address from another process than the
// held front is never trusted: the reload sends no signal on it (the fake front has no SIGHUP handler, so a signal
// would end it) and ends unknown.
func TestReloadTrustsOnlyTheHeldFrontsAnswer(t *testing.T) {
	f := frontFixture(t)
	first := f.frontUp()
	// The next front serves nothing on its address, and another process answers there with keys.
	f.steer("no-health", "")
	t.Cleanup(func() { f.unsteer("no-health") })
	if err := syscall.Kill(first.Proc.PID, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	quiet := f.entryNamed(frontEntryName, "the quiet front", func(e EntryRecord) bool {
		return e.State == entryRunning && e.Proc != nil && e.Proc.PID != first.Proc.PID
	})
	var ln net.Listener
	var err error
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if ln, err = net.Listen("tcp", f.st.Ports.FrontHealthAddr()); err == nil || time.Now().After(end) {
			break
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"keys":{"generation":1,"count":1,"sha256":"aa","attempts":0}}`))
	})}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	res := ReloadFrontKeys(context.Background(), ReloadOptions{StateDir: f.l.dir, SHA256: "aa", Wait: 2 * time.Second})
	if res.Outcome != ReloadUnknown || res.PID != 0 {
		t.Fatalf("a reload on another process's answer: %+v", res)
	}
	if syscall.Kill(quiet.Proc.PID, 0) != nil {
		t.Errorf("the front (pid %d) was signalled on another process's answer", quiet.Proc.PID)
	}
}

// TestRestartFrontTakesNoProbeAnswerFromAnotherProcess: a keyless probe answered on the client address by another
// process than the new front (here the test's own stub, which holds the port while the new front does not) is never
// taken for the front's: the restart does not report the front back.
func TestRestartFrontTakesNoProbeAnswerFromAnotherProcess(t *testing.T) {
	f := frontFixture(t)
	f.frontUp()
	stub := clientStub(t, http.StatusUnauthorized)
	rep := RestartFront(context.Background(), RestartFrontOptions{StateDir: f.l.dir, Grace: 5 * time.Second, Wait: 5 * time.Second, Check: okCheck,
		ClientAddr: func(string) (string, error) { return stub, nil }})
	if rep.Outcome == RestartDone || !strings.Contains(rep.Detail, "did not hold the client port") {
		t.Fatalf("a restart judged on another process's answer: %+v", rep)
	}
}

// TestRestartFrontReportsAFrontThatCrashesAtStart: the supervisor's record shows the new front exited again
// after the command's signal: exit 1, naming that last exit.
func TestRestartFrontReportsAFrontThatCrashesAtStart(t *testing.T) {
	f := frontFixture(t)
	f.frontUp()
	f.steer("always-exit", "7")
	t.Cleanup(func() { f.unsteer("always-exit") })
	client := f.newFrontClient(http.StatusUnauthorized)
	rep := RestartFront(context.Background(), RestartFrontOptions{StateDir: f.l.dir, Grace: 5 * time.Second, Wait: 30 * time.Second, Check: okCheck,
		ClientAddr: client})
	if rep.Outcome != RestartFailed || rep.LastExit == nil || rep.LastExit.Code != 7 || !strings.Contains(rep.Detail, "crashes at start") || !strings.Contains(rep.Detail, "exit status 7") {
		t.Fatalf("restart: %+v", rep)
	}
}

// TestRestartFrontReportsAFrontWhoseKeysAreNotEnforced: the front comes back, but a request with no key
// answers 200: exit 1.
func TestRestartFrontReportsAFrontWhoseKeysAreNotEnforced(t *testing.T) {
	f := frontFixture(t)
	f.frontUp()
	client := f.newFrontClient(http.StatusOK)
	rep := RestartFront(context.Background(), RestartFrontOptions{StateDir: f.l.dir, Grace: 5 * time.Second, Wait: 30 * time.Second, Check: okCheck,
		ClientAddr: client})
	if rep.Outcome != RestartFailed || rep.Probe != 200 || !strings.Contains(rep.Detail, "not enforced") {
		t.Fatalf("restart: %+v", rep)
	}
}

// TestRestartFrontRefusesWhenTheChecksFail: a check that fails stops nothing: the same front still runs.
func TestRestartFrontRefusesWhenTheChecksFail(t *testing.T) {
	f := frontFixture(t)
	before := f.frontUp()
	rep := RestartFront(context.Background(), RestartFrontOptions{StateDir: f.l.dir, Check: func(FrontStart) error { return errors.New("client keys file: an id appears twice") },
		ClientAddr: func(string) (string, error) { t.Error("probed"); return "", nil }})
	if rep.Outcome != RestartRefused || !strings.Contains(rep.Detail, "an id appears twice") {
		t.Fatalf("restart: %+v", rep)
	}
	if !alive(*before.Proc) {
		t.Fatal("a refused restart stopped the front")
	}
	if e := f.record(); len(e.Entries) == 0 {
		t.Fatal("no record")
	}
	for _, e := range f.record().Entries {
		if e.Name == frontEntryName && (e.Proc == nil || *e.Proc != *before.Proc || e.Restarts != before.Restarts) {
			t.Errorf("a refused restart changed the front's record: %+v, was %+v", e, before)
		}
	}
}

// TestRestartFrontWithNothingToStop: no host (3), no front configured (2), and a front held in its backoff with
// no process (3), each before anything is signalled.
func TestRestartFrontWithNothingToStop(t *testing.T) {
	empty := filepath.Join(shortDir(t), "st")
	if rep := RestartFront(context.Background(), RestartFrontOptions{StateDir: empty, Check: okCheck}); rep.Outcome != RestartUnknown || !strings.Contains(rep.Detail, "no host runs") {
		t.Errorf("no host: %+v", rep)
	}
	s := newSupervisedFakeHost(t)
	if rep := RestartFront(context.Background(), RestartFrontOptions{StateDir: s.l.dir, Check: func(FrontStart) error { t.Error("checked"); return nil }}); rep.Outcome != RestartNotConfigured {
		t.Errorf("no front configured: %+v", rep)
	}
	s.st.FrontRun = &FrontRunConfig{Binary: "/opt/hpcburst-front", Config: "/etc/hb/front.json"}
	if err := s.l.saveState(s.st); err != nil {
		t.Fatal(err)
	}
	s.writeSupervisorFile(s.supRec, EntryRecord{Name: "front", Health: s.health, State: entryBackoff, Restarts: 4,
		LastExit: &ExitRecord{Code: 1, Detail: "exit status 1", At: time.Now().UTC()}})
	rep := RestartFront(context.Background(), RestartFrontOptions{StateDir: s.l.dir, Check: okCheck})
	if rep.Outcome != RestartUnknown || !strings.Contains(rep.Detail, "backoff") {
		t.Errorf("a front in its backoff: %+v", rep)
	}
	if sent := s.f.signals(); len(sent) != 0 {
		t.Errorf("signals were sent: %v", sent)
	}
}

// TestRestartFrontDefaults: the grace is the supervisor's own on down, FrontTermGrace, and the wait 2 minutes.
func TestRestartFrontDefaults(t *testing.T) {
	if DefaultRestartWait != 2*time.Minute || DefaultReloadWait != 30*time.Second || KeylessProbeTimeout != 5*time.Second {
		t.Errorf("waits %s, %s, %s; want 2m, 30s and 5s", DefaultRestartWait, DefaultReloadWait, KeylessProbeTimeout)
	}
	o := RestartFrontOptions{}
	o.defaults()
	if o.Grace != FrontTermGrace || o.Wait != DefaultRestartWait {
		t.Errorf("defaults %+v, want the grace FrontTermGrace (%s)", o, FrontTermGrace)
	}
}

// TestReloadNeverSignalsAFrontWithoutKeys: a front whose /healthz states no keys member has not read its keys,
// or is a front from before the reload, which a SIGHUP would end: the reload signals nothing and its outcome is
// unknown. The fake front does not handle SIGHUP, so a signal would end it.
func TestReloadNeverSignalsAFrontWithoutKeys(t *testing.T) {
	f := frontFixture(t)
	f.steer("no-keys", "")
	before := f.frontUp()
	res := ReloadFrontKeys(context.Background(), ReloadOptions{StateDir: f.l.dir, SHA256: "aa", Wait: time.Second})
	if res.Outcome != ReloadUnknown || !strings.Contains(res.Detail, "nothing was signalled") || res.NotRunning {
		t.Fatalf("reload: %+v", res)
	}
	if !alive(*before.Proc) {
		t.Fatal("the front was signalled before it answered with its keys")
	}
}

// TestReloadWithNoFrontRunning: no record, or a record with no front: unknown, not running, nothing waited for.
func TestReloadWithNoFrontRunning(t *testing.T) {
	start := time.Now()
	res := ReloadFrontKeys(context.Background(), ReloadOptions{StateDir: filepath.Join(shortDir(t), "st"), SHA256: "aa"})
	if res.Outcome != ReloadUnknown || !res.NotRunning || time.Since(start) > 5*time.Second {
		t.Fatalf("reload with no host: %+v after %s", res, time.Since(start))
	}
	// A front held in its backoff with no process is not running: said at once, never after the wait.
	b := newSupervisedFakeHost(t)
	b.st.FrontRun = &FrontRunConfig{Binary: "/opt/hpcburst-front", Config: "/etc/hb/front.json"}
	if err := b.l.saveState(b.st); err != nil {
		t.Fatal(err)
	}
	b.writeSupervisorFile(b.supRec, EntryRecord{Name: "front", Health: b.health, State: entryBackoff, Restarts: 4,
		LastExit: &ExitRecord{Code: 1, Detail: "exit status 1", At: time.Now().UTC()}})
	start = time.Now()
	if res := ReloadFrontKeys(context.Background(), ReloadOptions{StateDir: b.l.dir, SHA256: "aa"}); res.Outcome != ReloadUnknown || !res.NotRunning ||
		time.Since(start) > 5*time.Second || len(b.f.signals()) != 0 {
		t.Fatalf("reload with the front in its backoff: %+v after %s", res, time.Since(start))
	}
	s := newSupervisedFakeHost(t)
	if res := ReloadFrontKeys(context.Background(), ReloadOptions{StateDir: s.l.dir, SHA256: "aa"}); res.Outcome != ReloadUnknown || !res.NotRunning {
		t.Fatalf("reload with no front configured: %+v", res)
	}
}
