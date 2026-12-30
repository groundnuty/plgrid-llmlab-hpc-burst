package agent_test

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/agent"
)

// The list mode's tunnels (HBEP-259, phase 1; HBEP-6 counts frpc per Instance): Frpc serves each listed Instance by
// a frpc process of its own, configured with its own proxy name and serving socket, its files in the Instance's
// own directory, all running at once; dropping one stops that one only; the single form's Instance is apart from
// them; and Run's end stops them all. The stand-in frpc records its PID and the configuration path it was given.
// Fails one frpc for several Instances, a frpc whose files are shared, and a removal that restarts the others.
func TestFrpcServesEachListedInstanceByAFrpcOfItsOwn(t *testing.T) {
	dir := shortTemp(t)
	starts := filepath.Join(dir, "starts.log")
	script := []byte("#!/bin/sh\necho \"$$ $2\" >> " + starts + "\nwhile :; do sleep 1; done\n")
	bin := writeFile(t, filepath.Join(dir, "frpc"), script)
	if err := os.Chmod(bin, 0o700); err != nil {
		t.Fatal(err)
	}
	c := makeCert(t, launcherName)
	cert := writeFile(t, filepath.Join(dir, "staged.crt"), c.pem)
	run := filepath.Join(dir, "run")
	ti := map[string]agent.TunnelInstance{}
	for _, d := range []string{run, filepath.Join(dir, uidA), filepath.Join(dir, uidB)} {
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	for _, u := range []string{uidA, uidB} {
		ti[u] = agent.TunnelInstance{UID: u, Socket: filepath.Join(dir, u, "serve.sock"), Dir: filepath.Join(dir, u)}
	}
	logs := &logBuf{}
	f := &agent.Frpc{
		Binary: bin, FrpcDigest: digestOf(script), CertFile: cert, CertSPKISHA256: c.pin,
		Credential: hCredential, RunDir: run, Socket: filepath.Join(run, "serve.sock"),
		Server: newTestServer(41001).get, MinBackoff: 300 * time.Millisecond, MaxBackoff: 5 * time.Second,
		StopGrace: time.Second, Logger: slogTo(logs),
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.Run(ctx) }()
	ended := false
	end := func() {
		if ended {
			return
		}
		ended = true
		cancel()
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			t.Error("Run did not return within 15 s of its end")
		}
	}
	t.Cleanup(func() {
		end()
		if t.Failed() {
			t.Logf("Frpc's log:\n%s", logs.String())
		}
	})
	// startsByConfig maps each recorded start's configuration path to its PID.
	type start struct {
		pid    int
		config string
	}
	read := func() []start {
		b, _ := os.ReadFile(starts)
		var out []start
		for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
			pid, cfg, ok := strings.Cut(line, " ")
			if n, err := strconv.Atoi(pid); ok && err == nil {
				out = append(out, start{n, cfg})
			}
		}
		return out
	}
	alive := func(pid int) bool { return syscall.Kill(pid, 0) == nil }
	name := regexp.MustCompile(`(?m)^name = "([^"]*)"$`)
	unixPath := regexp.MustCompile(`(?m)^unixPath = "([^"]*)"$`)
	logTo := regexp.MustCompile(`(?m)^log\.to = "([^"]*)"$`)

	f.ServeInstances([]agent.TunnelInstance{ti[uidA], ti[uidB]})
	eventually(t, 10*time.Second, "a frpc for each listed Instance", func() bool { return len(read()) >= 2 })
	got := read()
	if len(got) != 2 {
		t.Fatalf("%d frpc starts, want 2: %+v", len(got), got)
	}
	pids := map[string]int{}
	for _, s := range got {
		cfg, err := os.ReadFile(s.config)
		if err != nil {
			t.Fatalf("frpc %d's configuration %s: %v", s.pid, s.config, err)
		}
		m := name.FindSubmatch(cfg)
		if m == nil {
			t.Fatalf("frpc %d's configuration names no proxy:\n%s", s.pid, cfg)
		}
		u := string(m[1])
		want, ok := ti[u]
		if !ok {
			t.Fatalf("frpc %d serves %q, not a listed Instance", s.pid, u)
		}
		pids[u] = s.pid
		if s.config != filepath.Join(want.Dir, "frpc.toml") {
			t.Errorf("%s's frpc configuration is %s, want in its own directory %s", u, s.config, want.Dir)
		}
		if p := unixPath.FindSubmatch(cfg); p == nil || string(p[1]) != want.Socket {
			t.Errorf("%s's frpc serves %q, want its own socket %s", u, p, want.Socket)
		}
		if l := logTo.FindSubmatch(cfg); l == nil || string(l[1]) != filepath.Join(want.Dir, "frpc.log") {
			t.Errorf("%s's frpc logs to %q, want in its own directory", u, l)
		}
	}
	if len(pids) != 2 || !alive(pids[uidA]) || !alive(pids[uidB]) {
		t.Fatalf("the listed Instances' frpc %v: want one each, both running at once", pids)
	}
	if _, err := os.Stat(f.ConfigPath()); err == nil {
		t.Error("the single form's frpc was configured though Serve named no Instance")
	}

	// B alone: A's frpc stops, B's keeps its process, and nothing starts.
	f.ServeInstances([]agent.TunnelInstance{ti[uidB]})
	eventually(t, 10*time.Second, "A's frpc to stop", func() bool { return !alive(pids[uidA]) })
	time.Sleep(4 * f.MinBackoff)
	if !alive(pids[uidB]) || len(read()) != 2 {
		t.Fatalf("dropping A touched B: B's frpc alive %v, %d starts", alive(pids[uidB]), len(read()))
	}

	// The single form's Instance gets a frpc of its own, apart from B's.
	f.Serve(uidC)
	eventually(t, 10*time.Second, "the single form's frpc", func() bool { return len(read()) >= 3 })
	if s := read()[2]; s.config != f.ConfigPath() || !alive(pids[uidB]) {
		t.Errorf("the single form's frpc is configured at %s (want %s), B's alive %v", s.config, f.ConfigPath(), alive(pids[uidB]))
	}
	single := read()[2].pid

	end()
	for u, pid := range map[string]int{uidB: pids[uidB], uidC: single} {
		if alive(pid) {
			_ = syscall.Kill(pid, syscall.SIGKILL)
			t.Errorf("%s's frpc %d outlived Run", u, pid)
		}
	}
}

// At a switch between the single form and the list for one Instance (Serve and ServeInstances, each run by its own
// loop), the new frpc starts only once the old one's process is gone, so frps never sees two proxies of one name.
// The stand-in frpc ignores TERM, so the old one lives through the whole stop grace after the switch (the test
// checks it is still alive then: the control that an overlap could happen). Fails a Frpc whose listed Instances'
// frpc and its own frpc are supervised apart with nothing between them.
func TestFrpcNeverRunsTwoFrpcForOneInstanceAtASwitch(t *testing.T) {
	dir := shortTemp(t)
	script := []byte("#!/bin/sh\ntrap '' TERM\nwhile :; do sleep 1; done\n")
	bin := writeFile(t, filepath.Join(dir, "frpc"), script)
	if err := os.Chmod(bin, 0o700); err != nil {
		t.Fatal(err)
	}
	c := makeCert(t, launcherName)
	cert := writeFile(t, filepath.Join(dir, "staged.crt"), c.pem)
	run, own := filepath.Join(dir, "run"), filepath.Join(dir, uidA)
	for _, d := range []string{run, own} {
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	listed := []agent.TunnelInstance{{UID: uidA, Socket: filepath.Join(own, "serve.sock"), Dir: own}}
	type start struct {
		id     agent.ProcessID
		others []agent.ProcessID // the earlier starts still alive at this one
	}
	var mu sync.Mutex
	var starts []start
	all := func() []start {
		mu.Lock()
		defer mu.Unlock()
		return append([]start(nil), starts...)
	}
	logs := &logBuf{}
	f := &agent.Frpc{
		Binary: bin, FrpcDigest: digestOf(script), CertFile: cert, CertSPKISHA256: c.pin,
		Credential: hCredential, RunDir: run, Socket: filepath.Join(run, "serve.sock"),
		Server: newTestServer(41001).get, MinBackoff: 300 * time.Millisecond, MaxBackoff: 5 * time.Second,
		StopGrace: time.Second, Logger: slogTo(logs),
		OnStart: func(id agent.ProcessID) {
			mu.Lock()
			defer mu.Unlock()
			s := start{id: id}
			for _, p := range starts {
				if p.id.Alive() {
					s.others = append(s.others, p.id)
				}
			}
			starts = append(starts, s)
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			t.Error("Run did not return within 15 s of its end")
		}
		for _, s := range all() {
			if s.id.Alive() {
				_ = killID(s.id)
				t.Errorf("frpc %d outlived Run", s.id.PID)
			}
		}
		if t.Failed() {
			t.Logf("Frpc's log:\n%s", logs.String())
		}
	})
	switches := []struct {
		name string
		do   func()
	}{
		{"the list, first", func() { f.ServeInstances(listed) }},
		{"list to single", func() { f.ServeInstances(nil); f.Serve(uidA) }},
		{"single to list", func() { f.Serve(""); f.ServeInstances(listed) }},
	}
	for n, sw := range switches {
		sw.do()
		if n > 0 {
			if old := all()[n-1].id; !old.Alive() {
				t.Fatalf("%s: the old frpc %d was gone at once; the stand-in should outlive TERM", sw.name, old.PID)
			}
		}
		eventually(t, 10*time.Second, sw.name+": its frpc", func() bool { return len(all()) > n })
		if s := all()[n]; len(s.others) != 0 {
			t.Fatalf("%s: frpc %d started while %v still ran for the same Instance", sw.name, s.id.PID, s.others)
		}
	}
}
