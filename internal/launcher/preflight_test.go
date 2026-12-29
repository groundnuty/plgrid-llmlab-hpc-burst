package launcher

import (
	"context"
	"errors"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
)

// basePreflight is a preflight with no front, a free space well above the floor, and seams that
// never touch the host.
func basePreflight(t *testing.T) preflight {
	t.Helper()
	ports, err := PortsFromBase(29820)
	if err != nil {
		t.Fatal(err)
	}
	return preflight{
		ports: ports,
		free:  func(string) (int64, error) { return 100 * gb, nil },
		localAddrs: func() ([]net.IP, error) {
			return []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("10.20.30.40"), net.ParseIP("fe80::1")}, nil
		},
		lookup: func(_ context.Context, host string) ([]net.IP, error) {
			switch host {
			case "front.local.test":
				return []net.IP{net.ParseIP("203.0.113.9"), net.ParseIP("10.20.30.40")}, nil
			case "front.remote.test":
				return []net.IP{net.ParseIP("203.0.113.9")}, nil
			}
			return nil, errors.New("no such host")
		},
	}
}

// The front's client address: refused when something holds it, and when it falls inside the
// stack's block; not checked with no front.
func TestPreflightClientAddress(t *testing.T) {
	held, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	p := basePreflight(t)

	p.clientListen = held.Addr().String()
	if _, err := p.check(context.Background(), t.TempDir()); err == nil || !strings.Contains(err.Error(), "can't be bound") {
		t.Errorf("a held client address: got %v, want a refusal naming it", err)
	}
	p.clientListen = "127.0.0.1:" + strconv.Itoa(p.ports.Base()+5)
	if _, err := p.check(context.Background(), t.TempDir()); err == nil || !strings.Contains(err.Error(), "inside the stack's port block") {
		t.Errorf("a client address in the block: got %v, want a refusal", err)
	}
	free, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := free.Addr().String()
	free.Close()
	p.clientListen = addr
	if _, err := p.check(context.Background(), t.TempDir()); err != nil {
		t.Errorf("a free client address: %v", err)
	}
	p.clientListen = "" // no front runs: a held address elsewhere is no concern
	if _, err := p.check(context.Background(), t.TempDir()); err != nil {
		t.Errorf("no front: %v", err)
	}
}

// The front address is checked in direct mode only, and --front-addr-external accepts one this
// host can't see.
func TestPreflightFrontAddress(t *testing.T) {
	cases := []struct {
		name     string
		front    Front
		external bool
		refused  bool
	}{
		{"direct, a documentation address", Front{Mode: "direct", Addr: "192.0.2.1:8443"}, false, true},
		{"direct, the same, external", Front{Mode: "direct", Addr: "192.0.2.1:8443"}, true, false},
		{"direct, a local address", Front{Mode: "direct", Addr: "10.20.30.40:8443"}, false, false},
		{"direct, loopback", Front{Mode: "direct", Addr: "127.0.0.1:8443"}, false, false},
		{"direct, a zoned IPv6 address", Front{Mode: "direct", Addr: "[fe80::1%eth0]:8443"}, false, false},
		{"direct, a name with one local address", Front{Mode: "direct", Addr: "front.local.test:8443"}, false, false},
		{"direct, a name with none", Front{Mode: "direct", Addr: "front.remote.test:8443"}, false, true},
		{"direct, a name that doesn't resolve", Front{Mode: "direct", Addr: "nowhere.test:8443"}, false, true},
		{"ssh, a documentation address", Front{Mode: "ssh", Addr: "192.0.2.1:22"}, false, false},
		{"host-dialed", Front{Mode: "host-dialed"}, false, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := basePreflight(t)
			p.front, p.external = c.front, c.external
			_, err := p.check(context.Background(), t.TempDir())
			if c.refused != (err != nil) {
				t.Fatalf("refused %v, want %v: %v", err != nil, c.refused, err)
			}
			if c.refused && !strings.Contains(err.Error(), "--front-addr-external") {
				t.Errorf("the refusal doesn't name --front-addr-external: %v", err)
			}
		})
	}
}

// The free space warns below the event log's default floor without the log, and refuses only
// below --min-free. A stack with the log keeps up's own gate warning, so no second one.
func TestPreflightFreeSpace(t *testing.T) {
	cases := []struct {
		name     string
		free     int64
		minFree  int64
		eventLog bool
		refused  bool
		warned   bool
	}{
		{"10 GB, no log", 10 * gb, 0, false, false, true},
		{"10 GB, --min-free 20GB", 10 * gb, 20 * gb, false, true, false},
		{"10 GB, --min-free 5GB", 10 * gb, 5 * gb, false, false, true},
		{"25 GB, no log", 25 * gb, 0, false, false, false},
		{"exactly 15 GB, no log", 15 * gb, 0, false, false, false},
		{"10 GB, with the log", 10 * gb, 0, true, false, false},
		{"10 GB, with the log, --min-free 20GB", 10 * gb, 20 * gb, true, true, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := basePreflight(t)
			p.free = func(string) (int64, error) { return c.free, nil }
			p.minFree, p.eventLog = c.minFree, c.eventLog
			ws, err := p.check(context.Background(), t.TempDir())
			if c.refused != (err != nil) {
				t.Fatalf("refused %v, want %v: %v", err != nil, c.refused, err)
			}
			if c.warned != (len(ws) > 0) {
				t.Fatalf("warned %v, want %v: %v", len(ws) > 0, c.warned, ws)
			}
			if c.warned && (!strings.Contains(ws[0], FormatByteSize(c.free)) || !strings.Contains(ws[0], FormatByteSize(15*gb)) || !strings.Contains(ws[0], "--min-free")) {
				t.Errorf("the warning names the free space, the floor and --min-free: %s", ws[0])
			}
		})
	}
}

// Up runs the checks after the check of a recorded host and before anything is written: a refusal
// leaves no store version and no record, and needs no k3s binary.
func TestUpPreflightRefusesBeforeAnythingIsWritten(t *testing.T) {
	held, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	dir := shortDir(t)
	_, err = Up(context.Background(), UpOptions{
		StateDir: dir, BinDir: t.TempDir(), PortBase: 29840, Preflight: true, ClientListen: held.Addr().String(),
		preflightFree: func(string) (int64, error) { return 100 * gb, nil },
	})
	if err == nil || !strings.Contains(err.Error(), "refusing to start: the front's client address") {
		t.Fatalf("got %v, want the client-address refusal", err)
	}
	l, _ := newLayout(dir)
	for _, f := range []string{l.stateFile(), l.lastUpFile(), l.storeVersionFile(), l.stackIDFile()} {
		if _, err := os.Stat(f); !os.IsNotExist(err) {
			t.Errorf("%s exists after a refused up: %v", f, err)
		}
	}
	// Without Preflight, as library callers start, the same options pass the check and fail later,
	// on the missing k3s binary.
	_, err = Up(context.Background(), UpOptions{
		StateDir: shortDir(t), BinDir: t.TempDir(), PortBase: 29840, ClientListen: held.Addr().String(),
	})
	if err == nil || strings.Contains(err.Error(), "client address") {
		t.Fatalf("without Preflight: got %v, want a later error", err)
	}
}

// With the controllers and a front mode, a missing frps is refused, naming the fix, in every mode;
// with no front mode, no Allocation is submitted, so it is not refused (up keeps its warning); with
// frps found, nothing is refused.
func TestCheckFrpsRefusesAMissingFrps(t *testing.T) {
	for _, f := range []Front{{Mode: "host-dialed"}, {Mode: "ssh", Addr: "192.0.2.1:22"}, {Mode: "direct", Addr: "127.0.0.1:8443"}} {
		err := checkFrps(f, true, false)
		if err == nil || !strings.Contains(err.Error(), "--frps-bin, or frp-"+DefaultFrpVersion+"/frps in --bin-dir") {
			t.Errorf("%s with no frps: got %v, want a refusal naming the fix", f.Mode, err)
		}
		if err := checkFrps(f, false, false); err != nil {
			t.Errorf("%s with frps: %v", f.Mode, err)
		}
	}
	if err := checkFrps(Front{}, true, false); err != nil {
		t.Errorf("no front mode, no frps: %v, want no refusal", err)
	}
	// A resume whose last start ran no frps says to run up with all its options: --resume takes no
	// --frps-bin and doesn't look under the binary directory.
	err := checkFrps(Front{Mode: "host-dialed"}, true, true)
	if err == nil || !strings.Contains(err.Error(), "the last start ran no frps") || !strings.Contains(err.Error(), "run up with all its options") {
		t.Errorf("a resume with no frps: got %v, want the refusal that says to run up with all its options", err)
	}
}
