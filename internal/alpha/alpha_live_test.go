package alpha

// The live rows of the alpha runbook (issue #194). Each test is the gate of its
// rows: it skips unless hack/live-checks.sh (or a dry run) names one of them in
// HPCBURST_ALPHA_ROW, and the script counts a skip as a failure. The scenario
// that drives the stack comes from stepsFor: the stand-in steps of a dry run, or
// the live steps (steps_live_test.go).

import (
	"context"
	"os"
	"strings"
	"testing"
)

// gate is the variable that asks for a row, as hack/live-checks.sh's table names it.
const gate = "HPCBURST_ALPHA_ROW"

// runRow runs one row, live or dry, and reports its verdict.
func runRow(t *testing.T, family string, rows ...string) {
	t.Helper()
	if gate != envRow {
		t.Fatalf("the table's gate %s is not the one the config reads, %s", gate, envRow)
	}
	cfg, skip, err := ConfigFromEnv(os.Getenv, rows...)
	if skip != "" {
		t.Skip(skip + " (this test needs a real cluster)")
	}
	if err != nil {
		t.Fatalf("the settings cannot run %s: %v", cfg.Row.Name, err)
	}
	t.Logf("%s: %s", cfg.Row.Name, cfg.Mode())
	rec, err := NewRecorder(cfg.Out)
	if err != nil {
		t.Fatal(err)
	}
	var st Steps
	if cfg.Dry {
		st = newDrySteps(t, cfg, family)
	} else {
		st = liveSteps(t, cfg)
	}
	ctx, cancel := context.WithTimeout(context.Background(), cfg.Row.RunDeadline(cfg.PendingMax))
	defer cancel()
	failures, err := Run(ctx, cfg, st, rec, t.Logf)
	if NotRun(cfg.Row, err) {
		// The protocol of #210: the marker, then the test's one top-level skip. The scenario has cancelled
		// the run's jobs by their tags; no record and no text to post were written.
		note := NotRunNote(cfg.Row, cfg.PendingMax, err)
		if merr := rec.SaveText(NotRunFile, note); merr != nil {
			t.Fatalf("%s: a job did not start in time, but the not-run marker could not be written: %v", cfg.Row.Name, merr)
		}
		t.Skipf("NOT RUN: %s", strings.TrimSpace(note))
	}
	if Invalid(cfg.Row, err) {
		// The bulk row's INVALID (ErrInvalid) by the same protocol, its own words in the marker: the run was judged, recorded and posted, nothing
		// failed, and it has no saturation witness. hack/live-checks.sh reads it as INVALID on that row alone.
		if merr := rec.SaveText(NotRunFile, InvalidNote(cfg.Row)); merr != nil {
			t.Fatalf("%s: the run has no saturation witness, but the marker could not be written: %v", cfg.Row.Name, merr)
		}
		t.Skipf("INVALID: %v", err)
	}
	if BaselineInvalidRun(cfg.Row, err) {
		// The baseline row's INVALID (ErrBaselineInvalid) by the same protocol, its own words in the marker: the run was judged, recorded and posted,
		// nothing failed, and its reading measures nothing. hack/live-checks.sh reads it as INVALID on that row alone.
		invalidNote := BaselineInvalidNote(cfg.Row)
		if BaselineInvalidNoJob(err) {
			invalidNote = BaselineInvalidNoJobNote(cfg.Row) // a failed LLMLab P0: no job was submitted, and the marker says so
		}
		if merr := rec.SaveText(NotRunFile, invalidNote); merr != nil {
			t.Fatalf("%s: the reading measures nothing, but the marker could not be written: %v", cfg.Row.Name, merr)
		}
		t.Skipf("INVALID: %v", err)
	}
	if Finding(cfg.Row, err) {
		// The bulk row's FINDING (ErrFinding): the run was judged, recorded and posted, nothing failed, the witness held, and the bulk path was
		// 30 ms or less below the control. The test passes beside its marker, which hack/live-checks.sh reads as FINDING, exit 5, on that row alone.
		if merr := rec.SaveText(FindingFile, FindingNote(cfg.Row)); merr != nil {
			t.Fatalf("%s: the layout did not protect the streams, but the marker could not be written: %v", cfg.Row.Name, merr)
		}
		t.Logf("FINDING: %s; the text to post is in %s", strings.TrimSpace(FindingNote(cfg.Row)), PostsFile)
		return
	}
	if err != nil {
		t.Fatalf("%s did not finish: %v", cfg.Row.Name, err)
	}
	if len(failures) > 0 {
		t.Fatalf("%s failed: %s", cfg.Row.Name, Summary(failures))
	}
	t.Logf("%s passed; the text to post is in %s", cfg.Row.Name, PostsFile)
}

// TestAlphaAthenaHandover is HBEP-7's and HBEP-5's alpha criterion on Athena
// plgrid-gpu-a100: a handover with a stream in flight cuts nothing, with one
// restart at the worker rung.
//
//livecheck:alpha-athena-handover
func TestAlphaAthenaHandover(t *testing.T) {
	runRow(t, "handover", "alpha-athena-handover")
}

// TestAlphaHeliosNoOverlap is HBEP-7's alpha criterion on Helios
// plgrid-gpu-gh200 under QOS now: no-overlap mode with the replacement queued
// ahead, no request cut, and the gap measured.
//
//livecheck:alpha-helios-nooverlap
func TestAlphaHeliosNoOverlap(t *testing.T) {
	runRow(t, "nooverlap", "alpha-helios-nooverlap")
}

// TestTunnelHour is HBEP-6's alpha criterion: S1's one-hour run over this
// wiring, on the cluster of the row, with the path rate measured.
//
//livecheck:tunnel-hour-helios,tunnel-hour-athena
func TestTunnelHour(t *testing.T) {
	runRow(t, "tunnel", "tunnel-hour-helios", "tunnel-hour-athena")
}

// TestAlphaAthenaNowServe is row A of issue #376 on Athena plgrid-now under profiles/athena-now.yaml: the long stream
// with attribution, the deployment ID under its tag, HBEP-8's events and engine gauges, one worker-rung restart, and
// the deployment's end with its job seen ended (no requeue: #503).
//
//livecheck:alpha-athena-now-serve
func TestAlphaAthenaNowServe(t *testing.T) {
	runRow(t, "nowserve", "alpha-athena-now-serve")
}

// TestBetaAthenaNowBulk is the bulk row of issue #521 (beta's tracker, #522) on Athena plgrid-now under profiles/athena-now.yaml, in host-dialed mode
// with the bulk path, on the engine double: eight token streams beside a 64 MiB reply, once down the token transport as a streamed reply (the
// control) and once as a non-streamed reply down the bulk path, and the streams' gap p99 read for each. It fails on a broken path alone; a run with no
// saturation witness is INVALID; a bulk path 30 ms or less below the control is a FINDING, and more than 30 ms below a PASS, with 85 ms named
// as S17's buffer prediction alone (#584).
// The engine double reaches the job as the test shim in hb-agent's place, which execs the shipped agent the harness staged (issue #521, option (A)).
//
//livecheck:beta-athena-now-bulk
func TestBetaAthenaNowBulk(t *testing.T) {
	runRow(t, "betabulk", BetaBulkName)
}

// TestBetaAthenaNowKeeper is the keeper row of issue #521 (beta's tracker, #522) on Athena plgrid-now under profiles/athena-now.yaml, in host-dialed
// mode with the relay keeper: the controller is killed through a pinned pidfd while a stream is served, and the stream finishes whole, the relays
// the same processes, the agent undisturbed. A context that cannot hold a stream for the window is NOT RUN.
//
//livecheck:beta-athena-now-keeper
func TestBetaAthenaNowKeeper(t *testing.T) {
	runRow(t, "betakeeper", BetaKeeperName)
}

// TestBetaAthenaNowRouter is the router row of issue #521 (beta's tracker, #522) on Athena plgrid-now under profiles/athena-now.yaml: Envoy's
// first run on a compute node, run bare from the build staged by its pinned digest, the node's glibc, one request through the front, S13's
// cases through the real path as a response-level reading on vLLM (not bytes), and one worker-rung restart with the router in front. A node
// whose glibc is under 2.30 is NOT RUN, naming the version.
//
//livecheck:beta-athena-now-router
func TestBetaAthenaNowRouter(t *testing.T) {
	runRow(t, "betarouter", BetaRouterName)
}

// TestBetaHeliosNowRouter is the router row on Helios's GH200 under profiles/helios.yaml (issue #566): the router row's steps and checks on
// the Helios shape, with the linux-arm64 builds and Envoy's arm64 build staged by its pinned digest, so that the GH200 compute node's glibc
// is read in the first minutes after Helios returns. A node whose glibc is under 2.30 is NOT RUN, naming the version, and that reading is
// posted too: Apptainer is then the route.
//
//livecheck:beta-helios-now-router
func TestBetaHeliosNowRouter(t *testing.T) {
	runRow(t, "betarouter", BetaHeliosRouterName)
}

// TestAlphaAthenaNowNoOverlap is row B of issue #376 on Athena plgrid-now under profiles/athena-now.yaml: HBEP-7's
// no-overlap mode on the one-slot path, two jobs in turn, both warm, with a stream across the drain start, the
// successor's Allocation only after the predecessor's job has left the slot, and the gap measured.
//
//livecheck:alpha-athena-now-nooverlap
func TestAlphaAthenaNowNoOverlap(t *testing.T) {
	runRow(t, "nownooverlap", "alpha-athena-now-nooverlap")
}

// TestAlphaSanoHandover is HBEP-7's and HBEP-5's handover on Sano's gpu partition (issue #735): the Athena handover row's flow, verdict and
// clock under host-dialed mode, one A100 each on two Allocations at once under gpu1 (chosen by the profile's qosByGpus), serving the 7B. A handover
// with a stream in flight cuts nothing, with one restart at the worker rung. It starts warm from the pre-staging row's staging.
//
//livecheck:alpha-sano-handover
func TestAlphaSanoHandover(t *testing.T) {
	runRow(t, "handover", SanoHandoverName)
}

// TestAlphaSanoServe is row A's flow on Sano's gpu partition (issue #735) under profiles/sano.yaml: the long stream with attribution, the
// deployment ID under its tag, HBEP-8's events and engine gauges, one worker-rung restart, and the deployment's end with its job seen ended, on
// the 7B, through the agent's own launch unchanged. It starts warm from the pre-staging row's staging, or is NOT RUN.
//
//livecheck:alpha-sano-serve
func TestAlphaSanoServe(t *testing.T) {
	runRow(t, "nowserve", SanoServeName)
}

// TestAlphaSanoModelNanbeige is the Nanbeige4.3-3B row of issue #735 (sanomodel.go) on Sano's gpu partition under profiles/sano.yaml, on vLLM v0.35.0, a
// reasoning model with tool calls, at the max-model-len of its example: its identity under its tag; an arithmetic request answered in message.content; a real
// tool call through the parser; a fingerprint; the engine's max-model-len and KV cache against the example's; one stream of exactly the tokens asked, with its
// rate posted; every response attributed. A cold start is no NOT RUN: the staging the agent logged is posted.
//
//livecheck:alpha-sano-model-nanbeige
func TestAlphaSanoModelNanbeige(t *testing.T) {
	runRow(t, "modelserve", SanoModelNanbeigeName)
}

// TestAlphaSanoModelInkling is the Inkling-2-Mini row of issue #735 on Sano's gpu partition, on vLLM v0.35.0, a reasoning model with tool calls that also takes
// images: the Nanbeige row's flow, and the colour of two images (a red one and a blue one), each answer its own colour and not the other's.
//
//livecheck:alpha-sano-model-inkling
func TestAlphaSanoModelInkling(t *testing.T) {
	runRow(t, "modelserve", SanoModelInklingName)
}

// TestAlphaSanoOperatorCommands is the operator-commands row of alpha.5's gate (opcmd.go; #834; the science agent's rulings on #145): on Sano's shared
// batch login, beside another framework stack's jobs, hpcburst check PASS; can-submit UNSAFE while serving; end --now and its end recorded, the job
// then gone; can-submit SAFE with the other stack's jobs under foreign; and a later endTime on the ended deployment creating nothing across ten passes,
// with one EndTimeIgnored and can-submit still SAFE. It starts warm from the Provider's staging, or is NOT RUN when its job does not start in time.
//
//livecheck:alpha-sano-operator-commands
func TestAlphaSanoOperatorCommands(t *testing.T) {
	runRow(t, "operatorcommands", SanoOperatorCommandsName)
}

// TestAlphaSanoServingWindow is the serving-window row (servingwindow.go; #834; the science agent's ruling of 29 Dec 2026, Q5): on Sano's gpu
// partition, a deployment with a ten-minute spec.servingWindow and no spec.endTime serves one Instance, a chat answered at ready and eight minutes in;
// its end is start + servingWindow, before the drain start, recorded with reason ServingWindow within two passes, with no second Instance or
// Allocation at any time; the job then gone and can-submit SAFE; and the reopen annotation naming that end, set with the admin kubeconfig, refused
// once, creating nothing across ten passes. It starts warm from the Provider's staging, or is NOT RUN when its job does not start in time.
//
//livecheck:alpha-sano-serving-window
func TestAlphaSanoServingWindow(t *testing.T) {
	runRow(t, "servingwindow", SanoServingWindowName)
}

// TestAlphaSanoSharedGPU is HBEP-259's live row (sharedgpu.go; HBEP-259, Test plan, "Live, Sano", and Graduation criteria, "Phase 1, beta") on Sano's
// gpu partition under profiles/sano.yaml: the two deployments of examples/modeldeployment-sano-shared-nanbeige-inkling.yaml on ONE A100 job, each
// capped at its share (the verification record's reported cap equal to the injected one), each passing the model rows' modelserve checks through the
// front, both on one shareable Allocation whose share record holds their two confirmed claims; then Nanbeige's engine killed by its PID while every
// chat to Inkling through the front is answered by Inkling's Instance, and Nanbeige back on the same Instance and Allocation after one worker-rung
// restart, its cap verified again. It starts warm from the Provider's staging, where the two model rows staged both checkpoints and the engine, or is
// NOT RUN when its job does not start in time.
//
//livecheck:alpha-sano-shared-gpu
func TestAlphaSanoSharedGPU(t *testing.T) {
	runRow(t, "sharedgpu", SanoSharedGPUName)
}

// TestBetaSanoLLMLabBaseline is HBEP-764's baseline row (issue #764, item 4; baseline.go) on Sano's gpu partition under profiles/sano.yaml: Qwen3-VL-8B on
// one A100 and on LLMLab, LLMLab attached by a managed Provider as HBEP-5's overflow, on today's code with no Workload. P0 (one request answered by LLMLab
// before the GPU job), the gate, P1 (N = the cap, none to LLMLab), P1-long (24k to 28k contexts, the engine's KV use and preemptions at the cap), P2 (N = the
// cap + 2: LLMLab gets exactly 2 first-turn requests) and P3 (the managed ModelDeployment deleted, two sessions waiting in the front's FIFO). A request
// LLMLab fails, a cap that never binds and a 503 in P3 are INVALID; LLMLab past 144 requests in a phase, or a failure of the front or an Instance, is a
// FAIL. It uses the Sano Provider's staging directory (LIVE_SANO_STAGING_DIR), where the agent's own earlier load of Qwen3-VL staged the checkpoint, so
// it starts warm; it has no stage row of its own.
//
//livecheck:beta-sano-llmlab-baseline
func TestBetaSanoLLMLabBaseline(t *testing.T) {
	runRow(t, "baseline", BetaBaselineName)
}

// TestBetaAthenaNowLLMLabBaseline is the Athena twin of that row (issue #764, the science agent's ruling of 19 Nov 2026): the same flow, phases and verdicts,
// run by the same code, on one A100 40 GB of Athena's plgrid-now under profiles/athena-now.yaml in host-dialed mode, at the Athena cap of 3 (P1 and P1-long with
// N = 3, P2 and P3 with N = 5), on the plgrid-now rows' own lease (48 minutes), start wait, slot guard and owner's go. It starts warm only from the checkpoint that
// alpha-athena-now-stage-qwen3-vl staged beforehand: the Instance's staging runs inside athena-now.yaml's start timeout of 12 minutes.
//
//livecheck:beta-athena-now-llmlab-baseline
func TestBetaAthenaNowLLMLabBaseline(t *testing.T) {
	runRow(t, "baseline", BetaAthenaBaselineName)
}
