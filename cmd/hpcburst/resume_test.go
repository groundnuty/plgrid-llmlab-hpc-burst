package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher"
)

// up --resume takes only --state-dir, --ready-timeout, --json and --min-free beside it, refuses
// every other flag whatever its value (one set to its default included), and refuses a state
// directory with no successful start to resume (HBEP-11, Test plan, Resuming a stopped stack).
func TestUpResumeRefusesOtherFlagsAndAMissingRecord(t *testing.T) {
	dir := filepath.Join(shortTmp(t, false), "st")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"up", "--resume", "--state-dir", dir, "--port-base", "29999"},
		{"up", "--resume", "--state-dir", dir, "--port-base", "29220"}, // the default, still set
		{"up", "--resume", "--state-dir", dir, "--front-addr-external"},
	} {
		r := cli(t, args...)
		if r.code == 0 || !strings.Contains(r.err, "up --resume takes only --state-dir, --ready-timeout, --json and --min-free") {
			t.Errorf("%v: exit %d, %q; want the refusal of the extra flag", args, r.code, r.err)
		}
	}
	r := cli(t, "up", "--resume", "--state-dir", dir)
	if r.code == 0 || !strings.Contains(r.err, launcher.LastUpFileName) {
		t.Errorf("no record: exit %d, %q; want a refusal naming %s", r.code, r.err, launcher.LastUpFileName)
	}
	if ents, _ := os.ReadDir(dir); len(ents) != 0 {
		t.Errorf("a refused resume wrote into the state directory: %v", ents)
	}
}

// The allowed flags pass the check: with a kept record whose binary directory is empty, the
// resume gets past the flags and fails later, on the k3s binary, not on the flags.
func TestUpResumeAcceptsItsFlags(t *testing.T) {
	dir := filepath.Join(shortTmp(t, false), "st")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	lu := map[string]any{"schema": 1, "written_by": "up", "written_at": "2026-12-26T21:00:00Z", "bin_dir": t.TempDir(), "port_base": 29960, "front": map[string]any{"mode": "", "addr": ""}}
	b, err := json.Marshal(lu)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, launcher.LastUpFileName), b, 0o600); err != nil {
		t.Fatal(err)
	}
	r := cli(t, "up", "--resume", "--state-dir", dir, "--ready-timeout", "5s", "--min-free", "1GB", "--json")
	if r.code == 0 {
		t.Fatalf("a resume with no k3s binary succeeded: %q", r.out)
	}
	if strings.Contains(r.err, "takes only") || strings.Contains(r.err, "no "+launcher.LastUpFileName) || strings.Contains(r.err, "state directory path") {
		t.Errorf("the resume did not get past its flags and the record: %q", r.err)
	}
	if !strings.Contains(r.err, "k3s") {
		t.Errorf("the resume failed, but not on the k3s binary: %q", r.err)
	}
}
