package quickstart

// The example systemd user unit (beta; #834; docs/operations.md, Starting at boot): it starts the host with
// `hpcburst up --resume` and stops it with `hpcburst down`, waits for the direct-mode front address before the start,
// and systemd itself accepts it.

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

const exampleUnit = "config/systemd/hpcburst.service"

// unitLines returns the unit's directive lines, key to values in order, comments and blanks left out.
func unitLines(text string) map[string][]string {
	out := map[string][]string{}
	for _, l := range strings.Split(text, "\n") {
		l = strings.TrimSpace(l)
		if l == "" || strings.HasPrefix(l, "#") || strings.HasPrefix(l, "[") {
			continue
		}
		if k, v, ok := strings.Cut(l, "="); ok {
			out[k] = append(out[k], v)
		}
	}
	return out
}

// The unit's shape: a oneshot that stays active, whose start is `hpcburst up --resume` and whose stop is
// `hpcburst down`, both on the state directory, with flags the binary has; a wait for the front address before the
// start; and timeouts.
func TestTheExampleUnitStartsWithResumeAndStopsWithDown(t *testing.T) {
	d := unitLines(readRepoFile(t, exampleUnit))
	for k, want := range map[string]string{
		"Type": "oneshot", "RemainAfterExit": "yes", "TimeoutStartSec": "15min", "TimeoutStopSec": "5min", "WantedBy": "default.target",
		// up exits 4 with the host up (an agent build failed): a success, or systemd kills the host without down.
		"SuccessExitStatus": "4",
	} {
		if got := d[k]; len(got) != 1 || got[0] != want {
			t.Errorf("%s = %v, want %s", k, got, want)
		}
	}
	_, home := testDirs(t)
	for k, wantArgs := range map[string]string{"ExecStart": "up --resume --state-dir", "ExecStop": "down --state-dir"} {
		v := d[k]
		if len(v) != 1 {
			t.Fatalf("%s = %v, want one", k, v)
		}
		f := strings.Fields(v[0])
		if len(f) < 2 || filepath.Base(f[0]) != "hpcburst" || strings.Join(f[1:len(f)-1], " ") != wantArgs {
			t.Errorf("%s = %q, want hpcburst %s <state>", k, v[0], wantArgs)
			continue
		}
		checkHpcburst(t, home, f[1:]) // the binary takes these flags
	}
	pre := d["ExecStartPre"]
	if len(pre) != 1 || !strings.Contains(pre[0], "ip -o addr show") || !strings.Contains(pre[0], "${HPCBURST_FRONT_HOST}") {
		t.Errorf("ExecStartPre = %v, want the wait for the front address", pre)
	}
	// No real address: the example's is from the documentation range (RFC 5737), for the operator to replace.
	if env := strings.Join(d["Environment"], "\n"); !strings.Contains(env, "HPCBURST_FRONT_HOST=192.0.2.") {
		t.Errorf("Environment = %q, want a documentation address for HPCBURST_FRONT_HOST", env)
	}
	// The quickstart's default state directory, written out: %S is ~/.config in a user unit on some older systemd.
	if env := strings.Join(d["Environment"], "\n"); !strings.Contains(env, "HPCBURST_STATE=%h/.local/state/hpcburst") {
		t.Errorf("Environment = %q, want HPCBURST_STATE=%%h/.local/state/hpcburst", env)
	}
	if ips := regexp.MustCompile(`\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b`).FindAllString(readRepoFile(t, exampleUnit), -1); len(ips) != 1 || !strings.HasPrefix(ips[0], "192.0.2.") {
		t.Errorf("the unit names the addresses %v, want only its documentation one", ips)
	}
}

// systemd accepts the unit: systemd-analyze verify on a copy whose hpcburst is a stub executable (verify checks that
// each command exists) reports nothing about it. A misspelled directive only warns, with exit 0, so any line naming
// the unit fails the test. Skipped where systemd-analyze is not installed.
func TestTheExampleUnitVerifies(t *testing.T) {
	sa, err := exec.LookPath("systemd-analyze")
	if err != nil {
		t.Skip("systemd-analyze is not installed")
	}
	dir := t.TempDir()
	stub := filepath.Join(dir, "hpcburst")
	if err := os.WriteFile(stub, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	unit := filepath.Join(dir, "hpcburst.service")
	text := strings.ReplaceAll(readRepoFile(t, exampleUnit), "%h/.local/bin/hpcburst", stub)
	if err := os.WriteFile(unit, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command(sa, "verify", unit).CombinedOutput()
	var about []string
	for _, l := range strings.Split(string(out), "\n") {
		if strings.Contains(l, "hpcburst.service") || strings.Contains(l, dir) {
			about = append(about, l)
		}
	}
	if err != nil || len(about) > 0 {
		t.Errorf("systemd-analyze verify: %v\n%s", err, out)
	}
}
