package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestLogsCommand: the command's own part of hpcburst logs prune; internal/logprune holds the rules and
// their rows. -h lists every flag and exits 0 (the operator's guide is checked against it); a missing,
// short or malformed --older-than, an extra argument and a subcommand other than prune are usage errors
// (2); a run removes an old rotated log from the state directory given; and --audit with no API to read
// (no kubeconfig) lists nothing and exits 3, with the old audit file left.
func TestLogsCommand(t *testing.T) {
	ctx := context.Background()
	var o, e bytes.Buffer
	if code := run(ctx, []string{"logs", "-h"}, &o, &e); code != exitOK {
		t.Fatalf("logs -h: exit %d\n%s%s", code, o.String(), e.String())
	}
	for _, f := range []string{"-older-than", "-audit", "-state-dir", "-json"} {
		if !strings.Contains(o.String(), "  "+f) {
			t.Errorf("logs -h lists no %s:\n%s", f, o.String())
		}
	}
	for _, args := range [][]string{{"logs"}, {"logs", "list"}, {"logs", "prune"}, {"logs", "prune", "--older-than", "30m"},
		{"logs", "prune", "--older-than", "1.5d"}, {"logs", "prune", "--older-than", "30d", "extra"}} {
		o.Reset()
		e.Reset()
		if code := run(ctx, args, &o, &e); code != exitUsage {
			t.Errorf("%v: exit %d, want 2\n%s%s", args, code, o.String(), e.String())
		}
	}
	state := t.TempDir()
	logs := filepath.Join(state, "logs")
	if err := os.MkdirAll(logs, 0o700); err != nil {
		t.Fatal(err)
	}
	long := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, n := range []string{"k3s.log.20200101T000000Z.gz", "audit-2020-01-01T00-00-00.000.log.gz", "k3s.log"} {
		p := filepath.Join(logs, n)
		if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, long, long); err != nil {
			t.Fatal(err)
		}
	}
	o.Reset()
	e.Reset()
	if code := run(ctx, []string{"logs", "prune", "--older-than", "30d", "--state-dir", state}, &o, &e); code != exitOK ||
		!strings.Contains(o.String(), "removed k3s.log.20200101T000000Z.gz (1 bytes)") {
		t.Errorf("prune: exit %d\n%s%s", code, o.String(), e.String())
	}
	o.Reset()
	e.Reset()
	if code := run(ctx, []string{"logs", "prune", "--older-than", "30d", "--audit", "--state-dir", state}, &o, &e); code != 3 ||
		!strings.Contains(o.String(), "the grant's end is not known") {
		t.Errorf("prune --audit with no API: exit %d, want 3\n%s%s", code, o.String(), e.String())
	}
	ents, _ := os.ReadDir(logs)
	var leftNames []string
	for _, d := range ents {
		leftNames = append(leftNames, d.Name())
	}
	if strings.Join(leftNames, ",") != "audit-2020-01-01T00-00-00.000.log.gz,k3s.log" {
		t.Errorf("left %v", leftNames)
	}
}
