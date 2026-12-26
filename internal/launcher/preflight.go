package launcher

// The checks before a start that the command's up adds to the launcher's own (HBEP-11,
// Single-user host, the launcher: "refuses an up that can't work, and warns about the disk"; open
// question 9; #834). Up runs them, when UpOptions.Preflight is set, after the check of a recorded
// host (so a running stack still says that it runs) and before the store's version is written or
// the k3s binary resolved, so a refusal leaves nothing behind.
//
//   - the front's client address, when a front is to run: it must be bindable, and outside the
//     stack's port block;
//   - in direct mode, the front address's host must be an address of this host, unless
//     --front-addr-external says it is a NAT or floating address. Ssh mode is not checked, since
//     its address may be a gateway the operator routes to this host's sshd (front.go); host-dialed
//     mode has no front address;
//   - with the controllers and a front mode, a missing frps is refused, naming the fix (checkFrps):
//     frpc runs in every mode (cmd/hb-agent/transport.go) and reaches frps through the front's
//     /~!frp passthrough in every mode (internal/front/dialhome.go), so a stack started without it
//     serves nothing. Without a front mode no Allocation is submitted, and up keeps its warning. Up
//     runs this one after it has found the k3s binary, so a binary directory with neither names k3s
//     first, still before anything starts and before the store's version or the record is written;
//   - the free space is a warning, not a refusal, since the running stack refuses nothing at a
//     floor (the event log's start gate keeps only the log back; eventlog.go). A stack with the
//     event log keeps up's existing gate warning; one without it is warned below the event log's
//     default floor. --min-free turns the free space into a refusal, for either.

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/eventlog"
)

// preflight is what the checks read. The three functions are seams for tests; nil means the real
// read.
type preflight struct {
	clientListen string // the front's client address, "" when no front runs
	front        Front  // normalized
	external     bool   // --front-addr-external
	minFree      int64  // --min-free in bytes, 0 when not given
	eventLog     bool   // the stack runs the event log
	ports        Ports

	free       func(path string) (int64, error)
	localAddrs func() ([]net.IP, error)
	lookup     func(ctx context.Context, host string) ([]net.IP, error)
}

// check runs the checks in order. It returns the warnings to give, or the refusal.
func (p preflight) check(ctx context.Context, stateDir string) ([]string, error) {
	if err := p.checkClient(); err != nil {
		return nil, err
	}
	if err := p.checkFrontAddr(ctx); err != nil {
		return nil, err
	}
	return p.checkFree(stateDir)
}

// checkFrps refuses a start whose controllers run in a front mode with no frps found.
// On a resume whose last start ran no frps (resumeWithoutFrps), the fixes a plain up takes don't
// apply, since --resume takes no --frps-bin and doesn't look under the binary directory: the refusal
// says to run up with all its options instead.
func checkFrps(front Front, noFrps, resumeWithoutFrps bool) error {
	if !noFrps || !front.Set() {
		return nil
	}
	if resumeWithoutFrps {
		return fmt.Errorf("the last start ran no frps, and front mode %s needs it: up --resume starts only what the last start ran, so run up with all its options and --frps-bin (or frp-%s/frps in --bin-dir)", front.Mode, DefaultFrpVersion)
	}
	return fmt.Errorf("no frps found (--frps-bin, or frp-%s/frps in --bin-dir), and front mode %s needs it: every mode's Instances serve through frpc to frps", DefaultFrpVersion, front.Mode)
}

// checkClient refuses a client address inside the stack's port block, or one that can't be bound.
func (p preflight) checkClient() error {
	if p.clientListen == "" {
		return nil
	}
	_, port, err := net.SplitHostPort(p.clientListen)
	if err != nil {
		return fmt.Errorf("the front's client address %q: %w", p.clientListen, err)
	}
	n, err := strconv.Atoi(port)
	if err != nil {
		return fmt.Errorf("the front's client address %q: port %q", p.clientListen, port)
	}
	if slices.Contains(p.ports.All(), n) {
		return fmt.Errorf("the front's client address %s is inside the stack's port block (%d to %d); move clientListen or the port base", p.clientListen, p.ports.Base(), slices.Max(p.ports.All()))
	}
	l, err := net.Listen("tcp", p.clientListen)
	if err != nil {
		return fmt.Errorf("the front's client address %s can't be bound: %w", p.clientListen, err)
	}
	return l.Close()
}

// checkFrontAddr refuses, in direct mode, a front address whose host is not one of this host's
// addresses: an IP literal (any IPv6 zone dropped), or a name of whose addresses any one counts.
func (p preflight) checkFrontAddr(ctx context.Context) error {
	if p.front.Mode != "direct" || p.external {
		return nil
	}
	host := p.front.Addr
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")
	if i := strings.IndexByte(host, '%'); i >= 0 {
		host = host[:i]
	}
	var ips []net.IP
	if ip := net.ParseIP(host); ip != nil {
		ips = []net.IP{ip}
	} else {
		lookup := p.lookup
		if lookup == nil {
			lookup = lookupHost
		}
		var err error
		if ips, err = lookup(ctx, host); err != nil {
			return fmt.Errorf("the front address %s: its host %q could not be resolved (%v); pass --front-addr-external if it is a NAT or floating address", p.front.Addr, host, err)
		}
	}
	addrs := p.localAddrs
	if addrs == nil {
		addrs = interfaceAddrs
	}
	local, err := addrs()
	if err != nil {
		return fmt.Errorf("this host's addresses could not be read, so the front address %s could not be checked: %w", p.front.Addr, err)
	}
	for _, ip := range ips {
		for _, l := range local {
			if ip.Equal(l) {
				return nil
			}
		}
	}
	return fmt.Errorf("the front address %s is not on this host: %s is none of its addresses; jobs dial it in direct mode, so pass --front-addr-external if it is a NAT or floating address that reaches this host", p.front.Addr, ipList(ips))
}

// checkFree warns, or with --min-free refuses, on the free space of the state directory's file
// system.
func (p preflight) checkFree(stateDir string) ([]string, error) {
	free := p.free
	if free == nil {
		free = statfsFree
	}
	n, err := free(stateDir)
	if err != nil {
		if p.minFree > 0 {
			return nil, fmt.Errorf("the free space of %s could not be read, so --min-free %s could not be checked: %w", stateDir, FormatByteSize(p.minFree), err)
		}
		return []string{fmt.Sprintf("warning: the free space of %s could not be read: %v", stateDir, err)}, nil
	}
	if p.minFree > 0 && n < p.minFree {
		return nil, fmt.Errorf("%s free on the state directory's file system, below --min-free %s", FormatByteSize(n), FormatByteSize(p.minFree))
	}
	// A stack with the event log keeps up's own warning, given when the log's start gate holds it
	// back (eventLogStartWarning); this one is for a stack without the log.
	if !p.eventLog && n < eventlog.DefaultFloor {
		return []string{fmt.Sprintf("warning: %s free on the state directory's file system, below %s, the event log's default floor; up --min-free makes this a refusal",
			FormatByteSize(n), FormatByteSize(eventlog.DefaultFloor))}, nil
	}
	return nil, nil
}

func statfsFree(path string) (int64, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return 0, err
	}
	return int64(st.Bavail) * st.Bsize, nil
}

func interfaceAddrs() ([]net.IP, error) {
	as, err := net.InterfaceAddrs()
	if err != nil {
		return nil, err
	}
	var out []net.IP
	for _, a := range as {
		if n, ok := a.(*net.IPNet); ok {
			out = append(out, n.IP)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("no interface address")
	}
	return out, nil
}

func lookupHost(ctx context.Context, host string) ([]net.IP, error) {
	as, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, err
	}
	out := make([]net.IP, 0, len(as))
	for _, a := range as {
		out = append(out, a.IP)
	}
	return out, nil
}

func ipList(ips []net.IP) string {
	s := make([]string, 0, len(ips))
	for _, ip := range ips {
		s = append(s, ip.String())
	}
	return strings.Join(s, ", ")
}
