// Command hb-agent is the allocation agent (HBEP-7, The allocation agent): the
// only process an Allocation's job runs. The batch script's bootstrap checks
// its digest and runs it with the Allocation's directory as the one argument
// (HBEP-4, Submission):
//
//	hb-agent <allocation directory>
//	hb-agent relay <channel> --dir <dir> --allocation <UID> --epoch <E> --seq <N>
//	hb-agent -version
//
// It reads agent.json and the credential from that directory and the job's ID
// and restart count from Slurm's environment (SLURM_JOB_ID,
// SLURM_RESTART_COUNT), and runs until it is told to stop or the job ends.
//
// The environment may name the tools it runs: HPCBURST_APPTAINER (default
// "apptainer" on PATH), HPCBURST_SSH (default "ssh"), HPCBURST_NVIDIA_SMI
// (default "nvidia-smi"), and HF_ENDPOINT, the Hugging Face Hub (default
// https://huggingface.co). frpc is the staged one, <stagingDir>/frpc/
// <frpcDigest>/frpc, checked against agent.json's frpcDigest, with the
// launcher's certificate dial-home.crt from the Allocation's directory.
//
// It is built statically, with CGO_ENABLED=0, for amd64 and arm64.
//
// In host-dialed mode (HBEP-6, Dial-home modes, host-dialed mode) the same
// binary is also each relay's program, in an srun step that the batch
// Provider's controller starts from the login node: "hb-agent relay
// <channel> ..." reads the agent's socket from the Allocation directory's
// relay-socket, which the agent wrote, and hands the step's standard input
// and output over. It writes nothing else to standard output, which carries
// the preamble and then the channel's multiplexed session.
//
// Exit codes: 0 when it stopped on instruction or on a signal (a relay: when
// its session ended), 1 when it could not start, 2 on a usage error; a relay
// also exits 4 when the agent is not ready (hostdial.ExitNotReady) and 5 when
// the agent keeps a newer relay (hostdial.ExitSuperseded).
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/agent"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/agent/engine"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/agent/stage"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/hostdial"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// version is set at build time with -ldflags "-X main.version=<version>".
var version = "dev"

func main() {
	if len(os.Args) > 1 && os.Args[1] == agentapi.RelaySubcommand {
		os.Exit(relay(os.Args[2:], os.Stdin, os.Stdout, os.Stderr))
	}
	os.Exit(run(os.Args[1:], os.Getenv, os.Stderr))
}

// relay is "hb-agent relay <channel> --dir <dir> --allocation <UID> --epoch
// <E> --seq <N>" (HBEP-6, Dial-home modes, host-dialed mode): it reads the
// agent's socket from <dir>/relay-socket, checks the agent's greeting, says
// its channel and fence, and on acceptance writes the preamble and pipes the
// step's standard streams to the socket. Everything it says goes to stderr,
// its first line hostdial.RelayMessage's, which names no path; its exit code
// says superseded or agent not ready (hostdial.ExitCode). stdout is the
// session.
func relay(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	a, err := agentapi.ParseRelayArgs(args)
	if err != nil {
		fmt.Fprintln(stderr, "usage: hb-agent relay control|serving --dir <Allocation directory> --allocation <UID> --epoch <E> --seq <N>:", err)
		return 2
	}
	if err := hostdial.Relay(a, stdin, stdout); err != nil {
		fmt.Fprintln(stderr, hostdial.RelayMessage(a, err))
		fmt.Fprintln(stderr, "hb-agent relay "+string(a.Channel)+":", err)
		return hostdial.ExitCode(err)
	}
	return 0
}

func run(args []string, getenv func(string) string, stderr io.Writer) int {
	fs := flag.NewFlagSet("hb-agent", flag.ContinueOnError)
	fs.SetOutput(stderr)
	showVersion := fs.Bool("version", false, "print the version and exit")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *showVersion {
		fmt.Fprintf(stderr, "hb-agent %s, protocol %s\n", version, agentapi.ProtocolVersion)
		return 0
	}
	if fs.NArg() != 1 {
		fmt.Fprintln(stderr, "usage: hb-agent <allocation directory>")
		return 2
	}
	log := newLogger(stderr)
	if err := agent.CloseInheritedFDs(); err != nil {
		log.Warn("cannot mark inherited file descriptors close-on-exec", "err", err)
	}
	job, err := agent.LoadJob(fs.Arg(0), getenv)
	if err != nil {
		log.Error("cannot start", "err", err)
		return 1
	}
	aid, err := agentapi.NewAgentInstanceID()
	if err != nil {
		log.Error("cannot draw an agent instance ID", "err", err)
		return 1
	}
	log = log.With("tag", job.Config.Tag, "job", job.JobID, "agentInstanceID", aid)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	runDir, err := agent.MakeRunDir(job.TmpDir)
	if err != nil {
		log.Error("cannot start", "err", err)
		return 1
	}
	defer os.RemoveAll(runDir)

	apptainer, err := lookTool(getenv("HPCBURST_APPTAINER"), "apptainer")
	if err != nil {
		log.Error("no apptainer on this node (HBEP-4, open question 15)", "err", err)
		return 1
	}
	reg := agentapi.RegisterRequest{
		RestartCount: job.RestartCount,
		AgentVersion: version,
		Node:         agent.Hostname(),
		// This build runs several Instances and shares a device safely (HBEP-259, phase 1, The agent: Shareable, and
		// mixed versions): each listed Instance on its named device, each engine with a share capped at it, the
		// images built one at a time before any engine, and the engines of one device started one at a time.
		Instances: true,
	}
	if reg.CPUArch, err = agent.CPUArch(); err != nil {
		log.Error("cannot read the CPU architecture", "err", err)
		return 1
	}
	if reg.GPUs, err = agent.ListGPUs(ctx, getenv("HPCBURST_NVIDIA_SMI")); err != nil {
		log.Warn("no GPU list: registering without one", "err", err)
	}

	tr, err := startTransport(job, runDir, aid, getenv, stderr, log)
	// The transport outlives the agent's loop, which sends its last report
	// through it, and is stopped on every path out of run: os.Exit would
	// otherwise leave ssh or frpc behind, an orphan holding the job's output
	// open (HBEP-6, teardown).
	defer tr.stop()
	if err != nil {
		log.Error("cannot start the dial-home transport", "err", err)
		return 1
	}

	stager, err := stage.New(stage.Config{
		StagingDir:  job.Config.StagingDir,
		Apptainer:   apptainer,
		TmpDir:      runDir,
		HubEndpoint: hubEndpoint(job.Config, getenv),
		BaseEnv:     os.Environ(),
		Log:         stderr,
	})
	if err != nil {
		log.Error("cannot start", "err", err)
		return 1
	}
	a, err := agent.New(agent.Options{
		API:    tr.client,
		Tunnel: tr.tunnel(),
		// Envoy, for an Instance with a router (beta, opt-in; #429), by its pin's digest.
		EnvoyBinary: agent.StagedEnvoyPath(job.Config.StagingDir),
		Engines: func(socket, key string, l agentapi.Launch) agent.Engine {
			return engine.New(socket, key, engine.WithReasoning(agent.DeclaresReasoningParser(l.Command)), engine.WithLogger(log))
		},
		Stager:       stager,
		Apptainer:    apptainer,
		RunDir:       runDir,
		LogDir:       job.AllocDir,
		CacheDir:     filepath.Join(job.AllocDir, agentapi.AllocationCacheDirName),
		HomeDir:      filepath.Join(job.AllocDir, agentapi.AllocationEngineHomeDirName),
		Registration: reg,
		BaseEnv:      os.Environ(),
		Logger:       log,
	})
	if err != nil {
		log.Error("cannot start", "err", err)
		return 1
	}
	log.Info("allocation agent starting", "version", version, "mode", job.Config.Mode, "cpuArch", reg.CPUArch, "gpus", len(reg.GPUs), "restartCount", job.RestartCount)
	if err := a.Run(ctx); err != nil && ctx.Err() == nil {
		log.Error("agent failed", "err", err)
		return 1
	}
	log.Info("allocation agent exiting")
	return 0
}

// newLogger is the agent's log, whose output the job keeps as agent.log: slog's
// text form with every time in UTC. The job's TZ is the node's local zone (+01:00
// on the clusters), and a log of local times misorders against the reports and
// the controller's records, which are all in UTC (HBEP-7: the agent's times are
// formatted in UTC; science-agent ruling, 1 Nov 2026, issue #94).
func newLogger(w io.Writer) *slog.Logger {
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{ReplaceAttr: utcTime}))
}

// utcTime moves every time in a log line to UTC: the record's own time and
// any time a caller logs as an attribute.
func utcTime(_ []string, a slog.Attr) slog.Attr {
	if a.Value.Kind() == slog.KindTime {
		a.Value = slog.TimeValue(a.Value.Time().UTC())
	}
	return a
}

// lookTool returns the tool's path: the configured one, else name on PATH.
func lookTool(configured, name string) (string, error) {
	if configured != "" {
		return configured, nil
	}
	return exec.LookPath(name)
}

// hubEndpoint is the Hub origin the agent stages from: agent.json's, which the
// controller writes from its own HF_ENDPOINT, or, when agent.json names none,
// this job's HF_ENDPOINT (ruling of 1 Nov 2026 on #156: a job does not inherit
// the control-plane host's environment). Empty means the public Hub.
func hubEndpoint(cfg agentapi.AgentConfig, getenv func(string) string) string {
	if cfg.HubEndpoint != "" {
		return cfg.HubEndpoint
	}
	return getenv("HF_ENDPOINT")
}
