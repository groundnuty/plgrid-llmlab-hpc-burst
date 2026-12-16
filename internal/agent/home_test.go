package agent_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// A cache that ignores its variable writes under HOME. Until 16 Dec 2026 the
// worker ran with --no-home, so such a cache could not write and the start
// failed (on v0.35.0, the humming kernels and vLLM's usage statistics did,
// #735). Now the engine's HOME is a directory of its own in the Allocation's
// directory, beside the cache (the science agent's ruling of 16 Dec 2026;
// #828's review): the write lands there, the worker runs, and the agent's HOME
// stays empty.
func TestACacheThatIgnoresItsVariableWritesInTheEnginesOwnHome(t *testing.T) {
	home := t.TempDir()
	h := newHarness(t, harnessOptions{home: home})
	h.set(h.runState("write-home", 1, 1, nil))
	r := h.waitReport("worker running", 20*time.Second, running)
	if lt := worker0(r).LogTail; lt != "" {
		t.Errorf("a running worker carries LogTail %q", lt)
	}
	engineHome := h.homeDir
	if _, err := os.Stat(filepath.Join(engineHome, ".hb-double-ignores-variables")); err != nil {
		t.Errorf("the write under HOME is not in the engine's home in the Allocation's directory: %v", err)
	}
	if fi, err := os.Stat(engineHome); err != nil || fi.Mode().Perm() != 0o700 {
		t.Errorf("the engine's home %v (%v), want a directory of mode 0700", fi, err)
	}
	entries, err := os.ReadDir(home)
	if err != nil || len(entries) != 0 {
		t.Errorf("the agent's HOME holds %v (%v), want nothing", entries, err)
	}
}

// The worker's exec keeps the engine out of the home directory and puts its
// caches in the Allocation's own directory (science-agent rulings, 1 Nov 2026,
// issue #125; #94, finding 5: FlashInfer, the CUDA compute cache and other JIT
// caches wrote under the home directory). The engine double's write-caches
// mode writes into every cache a real engine fills at start, one of them,
// like the CUDA compute cache, always under HOME. The fake Apptainer binds the
// caller's home and sets HOME to it, as Apptainer does, unless --no-home is
// given, and it maps each bound container path in the arguments and the
// variables to its host path, so the files land where the binds put them.
//
// Not proof on its own: the argument list. The test also requires that the
// agent's HOME, an empty directory, is still empty once the engine has written
// its caches, and that the caches are in the Allocation's cache directory.
func TestWorkerExecLeavesHomeUntouched(t *testing.T) {
	home := t.TempDir()
	h := newHarness(t, harnessOptions{home: home})
	h.set(h.runState("write-caches", 1, 1, nil))
	r := h.waitReport("worker running", 20*time.Second, running)
	if lt := worker0(r).LogTail; lt != "" {
		t.Errorf("a running worker carries LogTail %q", lt)
	}

	execs := h.execs()
	if len(execs) != 1 {
		t.Fatalf("%d execs, want 1", len(execs))
	}
	ex := execs[0]
	homeBind := h.homeDir + ":/hpcburst/home"
	if i := slices.Index(ex.Argv, homeBind); i < 1 || ex.Argv[i-1] != "--home" {
		t.Errorf("the exec does not give the engine its own home as --home %s: %q", homeBind, ex.Argv)
	}
	if slices.Contains(ex.Env, "HOME="+home) || !slices.Contains(ex.Env, "HOME=/hpcburst/home") {
		t.Errorf("the engine's HOME is not /hpcburst/home: %q", ex.Env)
	}
	bind := h.cacheDir + ":" + agentapi.ContainerCacheDir
	if i := slices.Index(ex.Argv, bind); i < 1 || ex.Argv[i-1] != "--bind" {
		t.Errorf("the exec does not bind the cache directory as --bind %s: %q", bind, ex.Argv)
	}
	for _, a := range ex.Argv {
		if a == home || filepath.Dir(a) == home {
			t.Errorf("the exec names the home directory: %q", a)
		}
	}
	for _, want := range []string{
		"XDG_CACHE_HOME=/hpcburst/cache/xdg",
		"VLLM_CACHE_ROOT=/hpcburst/cache/vllm",
		"TORCHINDUCTOR_CACHE_DIR=/hpcburst/cache/torchinductor",
		"TRITON_CACHE_DIR=/hpcburst/cache/triton",
		"FLASHINFER_WORKSPACE_BASE=/hpcburst/cache/flashinfer",
		"CUDA_CACHE_PATH=/hpcburst/cache/cuda",
		"HUMMING_CACHE_DIR=/hpcburst/cache/humming",
		"HUMMING_TMP_DIR=/hpcburst/cache/humming-tmp",
		"VLLM_NO_USAGE_STATS=1",
		"DO_NOT_TRACK=1",
		"VLLM_DO_NOT_TRACK=1",
	} {
		if !slices.Contains(ex.Env, want) {
			t.Errorf("the engine's environment lacks %s: %q", want, ex.Env)
		}
	}

	var inHome []string
	filepath.WalkDir(home, func(p string, d fs.DirEntry, err error) error {
		if err == nil && p != home {
			inHome = append(inHome, p)
		}
		return nil
	})
	if len(inHome) != 0 {
		t.Errorf("the engine wrote under the agent's HOME: %q", inHome)
	}
	for _, rel := range []string{
		"xdg/hb-double-jit/entry",
		"vllm/torch_compile_cache/entry",
		"torchinductor/entry",
		"triton/entry",
		"flashinfer/.cache/flashinfer/entry",
		"cuda/entry",
	} {
		if _, err := os.Stat(filepath.Join(h.cacheDir, rel)); err != nil {
			t.Errorf("cache entry %s is not in the Allocation's cache directory: %v", rel, err)
		}
	}
}

// A symlink planted at the engine's home path refuses the launch (#828's
// review): before every launch the agent checks that the home is its own real
// directory, so it never binds a planted target as the engine's read-write
// HOME. The worker exits with the refusal in its log tail, Apptainer is never
// run, and the target stays as it was.
func TestAPlantedSymlinkAtTheEngineHomeRefusesTheLaunch(t *testing.T) {
	home := t.TempDir()
	h := newHarness(t, harnessOptions{home: home})
	target := t.TempDir()
	if err := os.Symlink(target, h.homeDir); err != nil {
		t.Fatal(err)
	}
	h.set(h.runState("write-home", 1, 1, nil))
	r := h.waitReport("worker refused", 20*time.Second, func(r agentapi.Report) bool {
		w := worker0(r)
		return w != nil && w.Phase == agentapi.PartExited
	})
	if lt := worker0(r).LogTail; !strings.Contains(lt, "engine home directory") || !strings.Contains(lt, "symlink") {
		t.Errorf("LogTail %q does not say the engine home was refused as a symlink", lt)
	}
	if execs := h.execs(); len(execs) != 0 {
		t.Errorf("Apptainer ran %d time(s) with a planted home: %q", len(execs), execs[0].Argv)
	}
	if entries, err := os.ReadDir(target); err != nil || len(entries) != 0 {
		t.Errorf("the symlink's target holds %v (%v), want nothing", entries, err)
	}
}
