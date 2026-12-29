package main

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/front"
)

// TestRunCatchesSIGHUPBeforeTheFirstRead: run subscribes SIGHUP before it reads anything, on a channel of
// capacity 1 that it hands the server, so a SIGHUP before the front's first read of its keys is caught, not
// fatal, and waits to be folded into that read (HBEP-5, Request path step 1, amended 2026-12-29). The server is
// a stub that sends this process a real SIGHUP where front.Run would first read the keys: without the
// subscription the signal's default action ends the test binary, which fails the test.
func TestRunCatchesSIGHUPBeforeTheFirstRead(t *testing.T) {
	state := t.TempDir()
	kubeconfig := filepath.Join(state, "kubeconfig")
	cfg := filepath.Join(state, "front.json")
	for path, body := range map[string]string{
		kubeconfig: "apiVersion: v1\nkind: Config\nclusters:\n- name: c\n  cluster: {server: \"http://127.0.0.1:1\"}\ncontexts:\n- name: x\n  context: {cluster: c, user: u}\ncurrent-context: x\nusers:\n- name: u\n  user: {}\n",
		cfg:        `{"clientKeysFile": "` + filepath.Join(state, "keys") + `", "usageDir": "` + filepath.Join(state, "usage") + `"}`,
	} {
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	saved := frontRun
	t.Cleanup(func() { frontRun = saved })
	var got string
	frontRun = func(_ context.Context, o front.Options) error {
		switch {
		case o.KeysReload == nil:
			got = "run handed the server no SIGHUP channel"
		case cap(o.KeysReload) != 1:
			got = "the SIGHUP channel has capacity " + strconv.Itoa(cap(o.KeysReload)) + ", want 1"
		default:
			if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
				got = err.Error()
				return nil
			}
			select {
			case <-o.KeysReload:
			case <-time.After(10 * time.Second):
				got = "a SIGHUP sent before the first read did not reach the channel within 10 s"
			}
		}
		return nil
	}
	if err := run([]string{"--config", cfg, "--state-dir", state, "--port-base", "29336", "--kubeconfig", kubeconfig}); err != nil {
		t.Fatalf("run: %v", err)
	}
	if got != "" {
		t.Fatal(got)
	}
}
