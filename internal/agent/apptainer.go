package agent

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"syscall"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// apptainerEnvPrefixes are the prefixes Apptainer (and its Singularity
// compatibility) reads to set a variable inside the container. The agent
// drops every such variable it inherited, so the engine's environment is
// exactly the launch's (HBEP-7: a clean environment plus the launch's
// variables).
var apptainerEnvPrefixes = []string{"APPTAINERENV_", "SINGULARITYENV_"}

// WorkerExec is one engine worker's Apptainer invocation.
type WorkerExec struct {
	// Apptainer is the apptainer binary.
	Apptainer string
	// Image is the staged image's absolute path (a .sif file or a .sandbox
	// directory, agentapi.StagedImagePath).
	Image string
	// CheckpointDir is bound read-only at agentapi.ContainerModelDir.
	CheckpointDir string
	// RunDir is the job's private run directory, bound at
	// agentapi.ContainerRunDir; the engine's socket is in it.
	RunDir string
	// CacheDir is the Allocation's cache directory, bound read-write at
	// agentapi.ContainerCacheDir; the engine's cache variables point there.
	CacheDir string
	// HomeDir is the engine's home, a directory in the Allocation's directory
	// (agentapi.AllocationEngineHomeDirName) beside CacheDir, bound at
	// containerHomeDir and set as HOME. Empty, the worker runs with --no-home,
	// for a caller that has no such directory; the agent always sets it, and
	// refuses to launch without it (ensureEngineHome).
	HomeDir string
	// Launch is the Instance's launch; its Command runs as it is.
	Launch agentapi.Launch
	// Key is the Instance's key, passed in Launch.KeyEnv.
	Key string
	// BaseEnv is the agent's own environment, os.Environ() in production.
	BaseEnv []string
	// Devices is the worker's slice of the job's CUDA_VISIBLE_DEVICES when the Instance runs several
	// workers (workerDevices): set as the container's CUDA_VISIBLE_DEVICES, replacing any value the
	// launch sets, so two workers never share a device. Nil with one worker, whose precedence is
	// alpha's: the launch's value, else the job's (the science agent's ruling on #439, Q1).
	Devices []string
	// RouterKeepAlive says the worker runs behind a router: it gets vLLM's keep-alive at 120 s, above
	// the router's 50 s idle, set by the framework outside the serving spec, as the listen address is,
	// so it replaces any value the launch gives (HBEP-5, Inside an Instance; router.go).
	RouterKeepAlive bool
}

// Args returns the apptainer argument vector, without the program: exec with
// GPU support, a clean environment and the engine's own home (HomeDir), the checkpoint bound
// read-only, the run directory and the Allocation's cache directory bound
// read-write, then the image and the launch's Command (HBEP-7, What it runs:
// the worker). No secret is on it: the key reaches the engine only through the
// environment (Env).
//
// The home is never the user's: Apptainer would bind the user's home
// directory, where FlashInfer, the CUDA compute cache and other JIT caches
// wrote in #94's run although the cache variables pointed elsewhere
// (science-agent ruling, 1 Nov 2026, issue #125). Until 16 Dec 2026 the worker
// ran with --no-home, so a cache that ignored its variable could not write and
// failed the start: on v0.35.0 the humming kernels (Inkling-2-Mini's NVFP4 and
// MXFP8 experts) did, under ~/.humming, and vLLM's usage statistics did under
// ~/.config (#735). Now --home gives the engine a home of its own, a
// directory in the Allocation's directory beside the cache directory
// (HomeDir), bound at containerHomeDir and set as HOME, so such a cache writes
// there, and nothing reaches the user's home (the science agent's ruling of
// 16 Dec 2026). It is never inside a directory bound into the container, so the
// engine cannot replace it with a symlink that a later launch would bind
// (#828's review). It is a path the framework sets, not a deployment-ID input,
// as the cache variables.
func (w WorkerExec) Args() []string {
	home := []string{"--no-home"}
	if w.HomeDir != "" {
		home = []string{"--home", w.HomeDir + ":" + containerHomeDir}
	}
	args := []string{
		"exec",
		"--nv",
		"--cleanenv",
	}
	args = append(args, home...)
	args = append(args,
		"--bind", w.CheckpointDir+":"+agentapi.ContainerModelDir+":ro",
		"--bind", w.RunDir+":"+agentapi.ContainerRunDir,
		"--bind", w.CacheDir+":"+agentapi.ContainerCacheDir,
		w.Image,
	)
	return append(args, w.Launch.Command...)
}

// containerHomeDir is the engine's HOME inside the container, where --home
// binds WorkerExec.HomeDir.
const containerHomeDir = "/hpcburst/home"

// engineCacheVars are the cache variables the agent points into
// agentapi.ContainerCacheDir, each at its own subdirectory (science-agent
// rulings, 1 Nov 2026, issue #125). A launch that sets one of them keeps its
// own value: the launch's variables are a deployment-ID input (HBEP-3), so the
// spec, not the agent, has the last word on them.
var engineCacheVars = []struct{ name, sub string }{
	{"XDG_CACHE_HOME", "xdg"},
	{"VLLM_CACHE_ROOT", "vllm"},
	{"TORCHINDUCTOR_CACHE_DIR", "torchinductor"},
	{"TRITON_CACHE_DIR", "triton"},
	{"FLASHINFER_WORKSPACE_BASE", "flashinfer"},
	{"CUDA_CACHE_PATH", "cuda"},
	// The humming kernels' JIT cache and scratch (vLLM v0.35.0 ships humming-kernels 0.1.20, which
	// compiles Inkling-2-Mini's NVFP4 and MXFP8 expert kernels at load): HUMMING_CACHE_DIR and
	// HUMMING_TMP_DIR, else ~/.humming/cache and ~/.humming/tmp (humming/utils/jit.py, lines 178-192 of
	// 0.1.20). Humming creates the directories itself (humming/jit/compiler.py, line 75).
	{"HUMMING_CACHE_DIR", "humming"},
	{"HUMMING_TMP_DIR", "humming-tmp"},
}

// engineTelemetryVars turn vLLM's usage statistics off in every engine (the
// science agent's ruling, 16 Dec 2026, issue #735: framework constants, not
// spec env). vLLM reports usage unless VLLM_NO_USAGE_STATS, DO_NOT_TRACK or
// VLLM_DO_NOT_TRACK is set (vllm/usage/usage_lib.py, is_usage_stats_enabled,
// lines 50-68 in v0.32.0 and v0.35.0; vllm/envs.py line 859 reads
// VLLM_DO_NOT_TRACK, else DO_NOT_TRACK, in v0.35.0). They are platform policy,
// not cache paths: the agent sets all three last, replacing any value the
// launch gives, as it does the router's keep-alive (#828's review), so no
// serving spec can turn usage statistics back on. Set outside the spec, they
// are not deployment-ID inputs (HBEP-7, What it runs).
var engineTelemetryVars = []struct{ name, value string }{
	{"VLLM_NO_USAGE_STATS", "1"},
	{"DO_NOT_TRACK", "1"},
	{"VLLM_DO_NOT_TRACK", "1"},
}

// Env returns the environment apptainer runs with: the agent's own, without
// any variable Apptainer would carry into the container, plus
// APPTAINERENV_<name> for each of the launch's variables, for each cache
// variable the launch does not set (engineCacheVars) and for the key
// variable, then, last, the usage-statistics constants (engineTelemetryVars),
// which replace any value the launch gives. With --cleanenv the container sees
// only those (and Apptainer's own defaults). It refuses a launch variable whose name could not be
// carried, and a key variable that the launch's Env also sets.
func (w WorkerExec) Env() ([]string, error) {
	env := make([]string, 0, len(w.BaseEnv)+len(w.Launch.Env)+1)
	for _, kv := range w.BaseEnv {
		if hasAnyPrefix(kv, apptainerEnvPrefixes) {
			continue
		}
		env = append(env, kv)
	}
	seen := map[string]bool{}
	cudaVisible := ""
	for _, kv := range w.BaseEnv {
		if v, ok := strings.CutPrefix(kv, "CUDA_VISIBLE_DEVICES="); ok {
			cudaVisible = v
		}
	}
	for _, v := range w.Launch.Env {
		if !validEnvName(v.Name) {
			return nil, fmt.Errorf("launch variable %q is not a variable name", v.Name)
		}
		seen[v.Name] = true
		if w.Devices != nil && v.Name == "CUDA_VISIBLE_DEVICES" {
			continue // replaced by the worker's slice, below
		}
		env = append(env, apptainerEnvPrefixes[0]+v.Name+"="+v.Value)
	}
	// Several workers: each sees exactly its own slice of the job's devices (HBEP-7, Several workers).
	if w.Devices != nil {
		env = append(env, apptainerEnvPrefixes[0]+"CUDA_VISIBLE_DEVICES="+strings.Join(w.Devices, ","))
	}
	// --cleanenv drops the job's CUDA_VISIBLE_DEVICES, which Slurm sets to
	// the GPUs it gave the job: forward it, unless the launch sets it, so the
	// engine sees exactly those GPUs (Apptainer's GPU documentation; L-3.4).
	// It is not a deployment-ID input (HBEP-3's table). With several workers
	// the worker's slice, above, replaces it: forwarding the job's whole list
	// after it would let every worker see every device (#495's review).
	if cudaVisible != "" && !seen["CUDA_VISIBLE_DEVICES"] && w.Devices == nil {
		env = append(env, apptainerEnvPrefixes[0]+"CUDA_VISIBLE_DEVICES="+cudaVisible)
	}
	for _, c := range engineCacheVars {
		if !seen[c.name] {
			env = append(env, apptainerEnvPrefixes[0]+c.name+"="+agentapi.ContainerCacheDir+"/"+c.sub)
		}
	}

	if w.Launch.KeyEnv != "" {
		if !validEnvName(w.Launch.KeyEnv) {
			return nil, fmt.Errorf("key variable %q is not a variable name", w.Launch.KeyEnv)
		}
		if seen[w.Launch.KeyEnv] {
			return nil, fmt.Errorf("the launch's env sets %s, which carries the Instance's key", w.Launch.KeyEnv)
		}
		env = append(env, apptainerEnvPrefixes[0]+w.Launch.KeyEnv+"="+w.Key)
	}
	if w.RouterKeepAlive {
		keep := env[:0:0]
		for _, kv := range env {
			if !strings.HasPrefix(kv, apptainerEnvPrefixes[0]+routerKeepAliveVar+"=") {
				keep = append(keep, kv)
			}
		}
		env = append(keep, apptainerEnvPrefixes[0]+routerKeepAliveVar+"="+routerKeepAlive)
	}
	// Usage statistics off, always: the framework's values replace any the launch gives (engineTelemetryVars).
	for _, t := range engineTelemetryVars {
		keep := env[:0:0]
		for _, kv := range env {
			if !strings.HasPrefix(kv, apptainerEnvPrefixes[0]+t.name+"=") {
				keep = append(keep, kv)
			}
		}
		env = append(keep, apptainerEnvPrefixes[0]+t.name+"="+t.value)
	}
	return env, nil
}

func hasAnyPrefix(s string, prefixes []string) bool {
	for _, p := range prefixes {
		if strings.HasPrefix(s, p) {
			return true
		}
	}
	return false
}

// validEnvName accepts the names a launch can carry: a letter or underscore,
// then letters, digits and underscores.
func validEnvName(s string) bool {
	if s == "" {
		return false
	}
	for i, c := range s {
		switch {
		case c == '_', c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z':
		case c >= '0' && c <= '9' && i > 0:
		default:
			return false
		}
	}
	return true
}

// writeChatTemplate writes the launch's chat template into the run directory,
// where the engine finds it at agentapi.ContainerChatTemplate.
//
// The run directory is bound read-write into the engine's container (WorkerExec
// RunDir), so the engine can leave anything at the template's path before the
// next launch, and the agent, which owns files the engine's container cannot
// see, must not write through it (#828's lesson, as ensureEngineHome). An entry
// there that is not a regular file is refused. The template goes to a new file
// of the directory (os.CreateTemp creates it exclusively, so it never opens a
// link), which is renamed over the path: a rename replaces the entry itself and
// follows no link, so a link, or a hard link to another file, put there between
// the check and the rename costs nothing either, and the file it pointed at is
// left as it was.
func writeChatTemplate(runDir string, l agentapi.Launch) error {
	if l.ChatTemplate == nil {
		return nil
	}
	name := strings.TrimPrefix(agentapi.ContainerChatTemplate, agentapi.ContainerRunDir+"/")
	path := runDir + "/" + name
	if fi, err := os.Lstat(path); err == nil && !fi.Mode().IsRegular() {
		return fmt.Errorf("%s is %s, not a regular file: refused", path, fileKind(fi.Mode()))
	} else if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	tmp, err := os.CreateTemp(runDir, "."+name+".*")
	if err != nil {
		return err
	}
	_, err = tmp.WriteString(*l.ChatTemplate)
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp.Name(), path)
	}
	if err != nil {
		_ = os.Remove(tmp.Name())
	}
	return err
}

// fileKind names what an entry that is not a regular file is, for a refusal.
func fileKind(m fs.FileMode) string {
	switch {
	case m&fs.ModeSymlink != 0:
		return "a symlink"
	case m.IsDir():
		return "a directory"
	}
	return "a special file (" + m.Type().String() + ")"
}

// ensureEngineHome makes the engine's home and checks it before every launch
// (#828's review): it must be a real directory, not a symlink, owned by this
// process's user, with no access for group or others, so that no launch ever
// binds a target someone planted at the path as the engine's read-write HOME.
// It is created with mode 0700 when absent; its parent, the Allocation's
// directory, must exist. The home's own contents are the engine's to write.
func ensureEngineHome(dir string) error {
	if dir == "" {
		return errors.New("no engine home directory is configured")
	}
	fi, err := os.Lstat(dir)
	if errors.Is(err, fs.ErrNotExist) {
		if err := os.Mkdir(dir, 0o700); err != nil {
			return err
		}
		fi, err = os.Lstat(dir)
	}
	if err != nil {
		return err
	}
	switch {
	case fi.Mode()&fs.ModeSymlink != 0:
		return fmt.Errorf("%s is a symlink, not the engine's own directory: refused", dir)
	case !fi.IsDir():
		return fmt.Errorf("%s is not a directory: refused", dir)
	case fi.Mode().Perm()&0o077 != 0:
		return fmt.Errorf("%s has mode %v, open to group or others: refused", dir, fi.Mode().Perm())
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok || int(st.Uid) != os.Getuid() {
		return fmt.Errorf("%s is not owned by this user: refused", dir)
	}
	return nil
}
