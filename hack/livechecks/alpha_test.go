package livechecks

// The alpha rows of hack/live-checks.sh (issue #194): alpha-athena-handover,
// alpha-helios-nooverlap, tunnel-hour-helios/-athena and gpu-accounting-helios/
// -athena, with the aliases tunnel-hour and gpu-accounting, which stand for their Athena rows alone since alpha graduated
// on Athena (issue #386; beta_rows_test.go). The script's side is
// tested against the stub cluster, as the other rows are; the rows' own tests are
// run for real in dry mode (alpha_dry_test.go).

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/alpha"
)

func init() {
	// The dial-home address and key are settings that must never reach the screen.
	leakSeeds = append(leakSeeds, "gateway-seed.example", "SEEDDIALKEY")
}

// alphaShape is what a row asks of the scheduler, worked out from the issue (#194),
// HBEP-7's graduation criteria (the partitions and the QOS now), the profiles' per-GPU
// sizes (Athena A100: 16 CPUs and 125Gi; Helios GH200: 72 CPUs, 120000M as the real-engine run
// uses) and the lease: 1 h 46 min for the handover rows, the shortest longer than the lead (1 h 45 min with a
// 5-minute request deadline, profiles/athena.yaml:39), and 2 h 17 min for the tunnel rows (a start of up to an
// hour, the hour, the 15-minute drain window and a minute, by default); not read from the script's table.
type alphaShape struct {
	row, test, host, shape string
	slot                   string // the one-job slot's token, "" for none
	account                string
	needsStack             bool
}

var alphaShapes = []alphaShape{
	{"alpha-athena-handover", "TestAlphaAthenaHandover", "athena", "partition plgrid-gpu-a100, 1 GPU, 16 CPU, 125Gi, time limit 01:46:00, at most 2 jobs at once, each of this shape, no requeue", "", "SEEDACCT-a100", true},
	{"alpha-helios-nooverlap", "TestAlphaHeliosNoOverlap", "helios", "partition plgrid-gpu-gh200, qos now, 1 GPU, 72 CPU, 120000M, time limit 01:46:00, at most 2 jobs at once, each of this shape, no requeue", "now", "SEEDACCT-gh", true},
	{"tunnel-hour-helios", "TestTunnelHour", "helios", "partition plgrid-gpu-gh200, qos now, 1 GPU, 72 CPU, 120000M, time limit 02:17:00, one job, no requeue", "now", "SEEDACCT-gh", true},
	{"tunnel-hour-athena", "TestTunnelHour", "athena", "partition plgrid-gpu-a100, 1 GPU, 16 CPU, 125Gi, time limit 02:17:00, one job, no requeue", "", "SEEDACCT-a100", true},
	{"gpu-accounting-helios", "TestGPUAccounting", "helios", "partition plgrid-gpu-gh200, qos now, 1 GPU, 72 CPU, 117Gi, time limit 00:05:00, one job, no requeue, each job to start within 10 min", "now", "SEEDACCT-gh", false},
	{"gpu-accounting-athena", "TestGPUAccounting", "athena", "partition plgrid-gpu-a100, 1 GPU, 16 CPU, 125Gi, time limit 00:05:00, one job, no requeue", "", "SEEDACCT-a100", false},
	// The accounting row on plgrid-now (issue #145, the science agent's ruling of 12 Nov 2026): the same job as the Athena
	// twin, in the one-job partition with its start wait of 10 minutes. No QOS: the partition's own is the slot.
	{"gpu-accounting-athena-now", "TestGPUAccounting", "athena", "partition plgrid-now, 1 GPU, 16 CPU, 125Gi, time limit 00:05:00, one job, no requeue, each job to start within 10 min", "plgrid-now", "SEEDACCT-a100", false},
	// Row A on plgrid-now (issue #376): the A100 node type's per-GPU size, a lease of 48 minutes (the hour less its start
	// wait of 10 and 2 of cleanup, the science agent's ruling Q3), no QOS (the partition's own applies).
	{"alpha-athena-now-serve", "TestAlphaAthenaNowServe", "athena", "partition plgrid-now, 1 GPU, 16 CPU, 125Gi, time limit 00:48:00, one job, no requeue, each job to start within 10 min", "plgrid-now", "SEEDACCT-a100", true},
	// The router row on plgrid-now (issue #521): row A's shape, with Envoy in front of the one worker.
	{"beta-athena-now-router", "TestBetaAthenaNowRouter", "athena", "partition plgrid-now, 1 GPU, 16 CPU, 125Gi, time limit 00:48:00, one job, no requeue, each job to start within 10 min", "plgrid-now", "SEEDACCT-a100", true},
	// The keeper row on plgrid-now (issue #521): row A's shape, in host-dialed mode with the relay keeper.
	{"beta-athena-now-keeper", "TestBetaAthenaNowKeeper", "athena", "partition plgrid-now, 1 GPU, 16 CPU, 125Gi, time limit 00:48:00, one job, no requeue, each job to start within 10 min", "plgrid-now", "SEEDACCT-a100", true},
	// The bulk row on plgrid-now (issue #521): row A's shape, in host-dialed mode with the bulk path, through the test shim.
	{"beta-athena-now-bulk", "TestBetaAthenaNowBulk", "athena", "partition plgrid-now, 1 GPU, 16 CPU, 125Gi, time limit 00:48:00, one job, no requeue, each job to start within 10 min", "plgrid-now", "SEEDACCT-a100", true},
	// The router row on Helios's GH200 (issue #566): tunnel-hour-helios's single job in QOS now, with the Helios rows' lease.
	{"beta-helios-now-router", "TestBetaHeliosNowRouter", "helios", "partition plgrid-gpu-gh200, qos now, 1 GPU, 72 CPU, 120000M, time limit 01:46:00, one job, no requeue", "now", "SEEDACCT-gh", true},
	// Row B on plgrid-now (issue #376): the same size, two jobs of 21 minutes in turn (athena-now.yaml's lead of 20 and a
	// minute), each with its start wait of 10.
	// The Sano rows' stack rows (issue #735): one A100 under gpu1 (chosen by the profile; the script's estimate sends it in the extra column),
	// 4 CPUs and 65536Mi (cpusPerGpu and memPerGpu since 19 Nov 2026), the shortest lease of the profile's default clock, no slot and no start wait.
	{"alpha-sano-handover", "TestAlphaSanoHandover", "sano", "partition gpu, 1 GPU, 4 CPU, 65536Mi, time limit 01:46:00, at most 2 jobs at once, each of this shape, no requeue", "", "SEEDACCT-sano", true},
	{"alpha-sano-serve", "TestAlphaSanoServe", "sano", "partition gpu, 1 GPU, 4 CPU, 65536Mi, time limit 01:46:00, one job, no requeue", "", "SEEDACCT-sano", true},
	// The model rows (issue #735; internal/alpha, sanomodel.go, over internal/modelcheck): the serve row's shape, serving a model of our own through the agent path.
	{"alpha-sano-model-nanbeige", "TestAlphaSanoModelNanbeige", "sano", "partition gpu, 1 GPU, 4 CPU, 65536Mi, time limit 01:46:00, one job, no requeue", "", "SEEDACCT-sano", true},
	{"alpha-sano-model-inkling", "TestAlphaSanoModelInkling", "sano", "partition gpu, 1 GPU, 4 CPU, 65536Mi, time limit 01:46:00, one job, no requeue", "", "SEEDACCT-sano", true},
	{"alpha-sano-operator-commands", "TestAlphaSanoOperatorCommands", "sano", "partition gpu, 1 GPU, 4 CPU, 65536Mi, time limit 01:46:00, one job, no requeue", "", "SEEDACCT-sano", true},
	{"alpha-sano-serving-window", "TestAlphaSanoServingWindow", "sano", "partition gpu, 1 GPU, 4 CPU, 65536Mi, time limit 01:46:00, one job, no requeue", "", "SEEDACCT-sano", true},
	{"alpha-sano-shared-gpu", "TestAlphaSanoSharedGPU", "sano", "partition gpu, 1 GPU, 4 CPU, 65536Mi, time limit 01:46:00, one job, no requeue", "", "SEEDACCT-sano", true},
	// The baseline row (issue #764): the serve row's shape on Sano, with LLMLab attached and the generator run beside it.
	{"beta-sano-llmlab-baseline", "TestBetaSanoLLMLabBaseline", "sano", "partition gpu, 1 GPU, 4 CPU, 65536Mi, time limit 01:46:00, one job, no requeue", "", "SEEDACCT-sano", true},
	// The baseline's Athena twin (issue #764): row A's shape and slot on plgrid-now, with LLMLab attached and the generator run beside it.
	{"beta-athena-now-llmlab-baseline", "TestBetaAthenaNowLLMLabBaseline", "athena", "partition plgrid-now, 1 GPU, 16 CPU, 125Gi, time limit 00:48:00, one job, no requeue, each job to start within 10 min", "plgrid-now", "SEEDACCT-a100", true},
	{"alpha-athena-now-nooverlap", "TestAlphaAthenaNowNoOverlap", "athena", "partition plgrid-now, 1 GPU, 16 CPU, 125Gi, time limit 00:21:00, at most 2 jobs at once, each of this shape, no requeue, each job to start within 10 min", "plgrid-now", "SEEDACCT-a100", true},
}

// alphaStubGo stands in for go in an alpha row's prepare step: build into a directory, and test -c. Each call's build environment (the variables
// the release's build sets, sorted, each followed by a space) and argv are written down in go-env, "<env>| <argv>", as go-argv holds no environment.
const alphaStubGo = `#!/bin/bash
printf '%s\n' "$*" >> "$STUB_STATE/go-argv"
printf '%s| %s\n' "$(env | grep -E '^(CGO_ENABLED|GOOS|GOARCH|GOAMD64|GOWORK|GOFLAGS)=' | sort | tr '\n' ' ')" "$*" >> "$STUB_STATE/go-env"
echo "go $1" >> "$STUB_STATE/events"
out=""; prev=""
for a in "$@"; do [ "$prev" = -o ] && out=$a; prev=$a; done
case "$1" in
  build) case " $* " in
           # The bulk row's test shim (build_test_shims): one file at -o, the digest it is built with in its argv (go-argv).
           *enginedouble/shim*) mkdir -p "$(dirname "$out")" && echo shim > "$out" ;;
           # The host binaries: hpcburst records a down (the run's own stack stopped before its jobs are cancelled, stackstop_test.go).
           *) mkdir -p "$out" && for b in hpcburst hpcburst-controller hpcburst-front; do cat > "$out/$b" <<'STUB'
#!/bin/bash
[ "$1" = down ] || exit 0
echo "hpcburst down" >> "$STUB_STATE/events"
printf '%s\n' "$*" >> "$STUB_STATE/down-argv"
[ -z "${STUB_DOWN_FAIL:-}" ] || exit 1
STUB
chmod +x "$out/$b"; done ;;
         esac
         [ -z "${STUB_ROLL_AT_BUILD:-}" ] || echo "$STUB_NEXT_DATE" > "$LIVE_FAKE_DATE_FILE" ;;
  test) mkdir -p "$(dirname "$out")"; cp "$STUB_STATE/testbin.sh" "$out"; chmod +x "$out"
        # A conformance row's only build is the test binary's, so these hooks are its "during the builds": another job
        # takes the one-job slot, or the date rolls over, after the first look and before the second.
        [ -z "${STUB_SEED_AT_TESTC:-}" ] || echo "$STUB_SEED_AT_TESTC" >> "$STUB_STATE/queue"
        [ -z "${STUB_ROLL_AT_TESTC:-}" ] || echo "$STUB_NEXT_DATE" > "$LIVE_FAKE_DATE_FILE" ;;
esac
`

// alphaStubTest stands for the compiled test of an alpha row: it records its environment, skips unless the
// row named in HPCBURST_ALPHA_ROW is one of its own (as the real tests do), and ends as STUB_ALPHA_MODE says:
// pass; fail; skip; leave-late (writes its job tag only after the job is queued, as a scenario that records
// a tag late would); sleep (the same, then waits to be signalled).
const alphaStubTest = `#!/bin/bash
run=""; prev=""
for a in "$@"; do [ "$prev" = -test.run ] && run=$a; prev=$a; done
t=${run#^}; t=${t%\$}
echo "testbin $t" >> "$STUB_STATE/events"
printf '%s\n' "$*" > "$STUB_STATE/test-args-$t"
env | grep -E '^(HPCBURST|HB_)' | sort > "$STUB_STATE/test-env-$t.$$"
cp "$STUB_STATE/test-env-$t.$$" "$STUB_STATE/test-env-$t"
echo "log line: host seedhost01 job 424242 key SEEDKEY dialhome gateway-seed.example probe ${HPCBURST_CONF_PROBE_HOST:-} ${HPCBURST_CONF_PROBE_PORT:-}"
mode=${STUB_ALPHA_MODE:-pass}
[ -n "${HPCBURST_ALPHA_ROW:-}${HPCBURST_CONFORMANCE:-}" ] || mode=skip
leave() {
  tag="hb-alphaleft-aaaaaaaaaaaa"
  echo "9001|$tag|${HPCBURST_ALPHA_QOS:-normal}|${HPCBURST_ALPHA_PARTITION:-plgrid}|PENDING" >> "$STUB_STATE/queue"
  echo "$tag" >> "${HPCBURST_ALPHA_OUT:-${HPCBURST_CONF_OUT:-/dev/null}}/job-tags.txt"
  [ -z "${STUB_FOREIGN:-}" ] || echo "9002|hb-controller-xxxxxxxxxxxx|${HPCBURST_ALPHA_QOS:-normal}|${HPCBURST_ALPHA_PARTITION:-plgrid}|RUNNING" >> "$STUB_STATE/queue"
}
case $mode in
  pass) echo "=== RUN   $t"; echo "--- PASS: $t (0.01s)"; echo PASS ;;
  skip) echo "--- SKIP: $t (0.00s)"; echo PASS ;;
  fail) echo "--- FAIL: $t (0.01s)"; echo FAIL; exit 1 ;;
  leave-late) leave; echo "--- PASS: $t (0.01s)"; echo PASS ;;
  midnight) echo "--- PASS: $t (0.01s)"; echo PASS; echo "$STUB_NEXT_DATE" > "$LIVE_FAKE_DATE_FILE" ;;
  late-hidden) echo "hb-late-bbbbbbbbbbbb" >> "${HPCBURST_ALPHA_OUT:-${HPCBURST_CONF_OUT:-/dev/null}}/job-tags.txt"; echo "9003|hb-late-bbbbbbbbbbbb|normal|plgrid|PENDING" >> "$STUB_STATE/queue"; echo "--- PASS: $t (0.01s)"; echo PASS ;;
  not-run) echo "step: a job did not start within the start-wait bound of 10m0s; this run's jobs were cancelled by tag" > "${HPCBURST_ALPHA_OUT:-${HPCBURST_CONF_OUT:-/dev/null}}/not-run.txt"; echo "--- SKIP: $t (0.00s)"; echo PASS ;;
  # The marker of row A's warm start not shown (internal/alpha, NotRunNote), on whatever row runs it.
  not-run-row-a) echo "$HPCBURST_ALPHA_ROW: the agent's own log did not show the warm start (the image already staged and verified: false; checkpoint files present and matching: 3 of 3); the run's other checks passed; this run's jobs were cancelled by tag" > "${HPCBURST_ALPHA_OUT:-${HPCBURST_CONF_OUT:-/dev/null}}/not-run.txt"; echo "--- SKIP: $t (0.00s)"; echo PASS ;;
  # The markers of row B's NOT RUNs (internal/alpha, NotRunNote), on whatever row runs them: the slot taken between its jobs, and a
  # job's warm start not shown.
  not-run-row-b-slot) echo "$HPCBURST_ALPHA_ROW: a job that is not the run's held the one-job slot between the row's two jobs: the owner's own work, left untouched; the run ended its deployment; the run's other checks passed; this run's jobs were cancelled by tag" > "${HPCBURST_ALPHA_OUT:-${HPCBURST_CONF_OUT:-/dev/null}}/not-run.txt"; echo "--- SKIP: $t (0.00s)"; echo PASS ;;
  not-run-row-b-warm) echo "$HPCBURST_ALPHA_ROW: the agent's own log did not show the warm start (the successor's job: the agent's log of the job could not be read); the run's other checks passed; this run's jobs were cancelled by tag" > "${HPCBURST_ALPHA_OUT:-${HPCBURST_CONF_OUT:-/dev/null}}/not-run.txt"; echo "--- SKIP: $t (0.00s)"; echo PASS ;;
  # The marker of the router row's NOT RUN (internal/alpha, NotRunNote, issue #521): a node whose glibc is under 2.30, on whatever row runs
  # it; the same with words where the version goes, which the script must not print.
  # The marker of the keeper row's NOT RUN (internal/alpha, NotRunNote, issue #521): a stream the context cannot hold for the restart's window, on whatever
  # row runs it; the same with words where the numbers go, which the script must not print.
  not-run-keeper) echo "$HPCBURST_ALPHA_ROW: the deployment's max-model-len does not hold a stream long enough to span a controller restart at the engine's measured rate (at 40 tokens/s with max-model-len 2912 the stream that fits is 1m0s, under the window of 2m40s); the controller was not killed; this run's jobs were cancelled by tag" > "${HPCBURST_ALPHA_OUT:-${HPCBURST_CONF_OUT:-/dev/null}}/not-run.txt"; echo "--- SKIP: $t (0.00s)"; echo PASS ;;
  not-run-keeper-words) echo "$HPCBURST_ALPHA_ROW: the deployment's max-model-len does not hold a stream long enough to span a controller restart at the engine's measured rate (at 40 tokens/s on host-x.example.org with max-model-len 2912); the controller was not killed; this run's jobs were cancelled by tag" > "${HPCBURST_ALPHA_OUT:-${HPCBURST_CONF_OUT:-/dev/null}}/not-run.txt"; echo "--- SKIP: $t (0.00s)"; echo PASS ;;
  # The marker of the keeper row's second NOT RUN (internal/alpha, NotRunNote, the ruling (b) on #543): the stream ended before the keeper's outcome
  # and its margin, on whatever row runs it; the same with words where the times go, which the script must not print.
  not-run-keeper-ended) echo "$HPCBURST_ALPHA_ROW: the stream ended before the keeper's outcome and its margin (the outcome at 1m40s after the stream opened, the stream's end at 1m40s, the margin 30s); the controller was killed and the run's other checks passed; this run's jobs were ended with its deployment" > "${HPCBURST_ALPHA_OUT:-${HPCBURST_CONF_OUT:-/dev/null}}/not-run.txt"; echo "--- SKIP: $t (0.00s)"; echo PASS ;;
  not-run-keeper-ended-words) echo "$HPCBURST_ALPHA_ROW: the stream ended before the keeper's outcome and its margin (the outcome at 1m40s on host-x.example.org, the stream's end at 1m40s, the margin 30s); the controller was killed and the run's other checks passed; this run's jobs were ended with its deployment" > "${HPCBURST_ALPHA_OUT:-${HPCBURST_CONF_OUT:-/dev/null}}/not-run.txt"; echo "--- SKIP: $t (0.00s)"; echo PASS ;;
  not-run-glibc) echo "$HPCBURST_ALPHA_ROW: the compute node's glibc is older than the 2.30 Envoy needs (glibc 2.28); the run sent no request through the front; this run's jobs were cancelled by tag" > "${HPCBURST_ALPHA_OUT:-${HPCBURST_CONF_OUT:-/dev/null}}/not-run.txt"; echo "--- SKIP: $t (0.00s)"; echo PASS ;;
  not-run-glibc-words) echo "$HPCBURST_ALPHA_ROW: the compute node's glibc is older than the 2.30 Envoy needs (glibc 2.28 on host-x.example.org); the run sent no request through the front; this run's jobs were cancelled by tag" > "${HPCBURST_ALPHA_OUT:-${HPCBURST_CONF_OUT:-/dev/null}}/not-run.txt"; echo "--- SKIP: $t (0.00s)"; echo PASS ;;
  # A marker of the test's own words, STUB_MARKER, on whatever row runs it: the bulk row's INVALID (internal/alpha, InvalidNote), say.
  marker) printf '%s' "$STUB_MARKER" > "${HPCBURST_ALPHA_OUT:-${HPCBURST_CONF_OUT:-/dev/null}}/not-run.txt"; echo "--- SKIP: $t (0.00s)"; echo PASS ;;
  # The bulk row's FINDING marker (internal/alpha, FindingNote; #584) in the test's own words, STUB_MARKER, beside a pass, on whatever row runs it;
  # and the same marker beside a skip with STUB_NOTRUN as the NOT RUN marker.
  finding-marker) printf '%s' "$STUB_MARKER" > "${HPCBURST_ALPHA_OUT:-${HPCBURST_CONF_OUT:-/dev/null}}/finding.txt"; echo "=== RUN   $t"; echo "--- PASS: $t (0.01s)"; echo PASS ;;
  finding-and-not-run) printf '%s' "$STUB_MARKER" > "${HPCBURST_ALPHA_OUT:-${HPCBURST_CONF_OUT:-/dev/null}}/finding.txt"; printf '%s' "$STUB_NOTRUN" > "${HPCBURST_ALPHA_OUT:-${HPCBURST_CONF_OUT:-/dev/null}}/not-run.txt"; echo "--- SKIP: $t (0.00s)"; echo PASS ;;
  # The marker of a first job that ran and a second that never started (internal/alpha, NotRunNote).
  not-run-second) echo "$HPCBURST_ALPHA_ROW: the first job ran and the second never started; this run's jobs were cancelled by tag" > "${HPCBURST_ALPHA_OUT:-${HPCBURST_CONF_OUT:-/dev/null}}/not-run.txt"; echo "--- SKIP: $t (0.00s)"; echo PASS ;;
  # The marker of a handover row whose streams' lead does not fit the deployment's max-model-len (internal/alpha, NotRunNote, issue
  # #447), on whatever row runs it; and the same with words where the numbers go, which the script must not print.
  not-run-lead) echo "$HPCBURST_ALPHA_ROW: no stream across the drain start that is long enough to tell a cut from an end fits the deployment's max-model-len at the engine's measured rate (at 600 tokens/s with max-model-len 32768 the lead that fits is 26s, under the floor of 30s); the run opened no stream across the drain start; this run's jobs were cancelled by tag" > "${HPCBURST_ALPHA_OUT:-${HPCBURST_CONF_OUT:-/dev/null}}/not-run.txt"; echo "--- SKIP: $t (0.00s)"; echo PASS ;;
  not-run-lead-words) echo "$HPCBURST_ALPHA_ROW: no stream across the drain start that is long enough to tell a cut from an end fits the deployment's max-model-len at the engine's measured rate (at owner-private-host tokens/s with max-model-len 32768 the lead that fits is 26s, under the floor of 30s); the run opened no stream across the drain start; this run's jobs were cancelled by tag" > "${HPCBURST_ALPHA_OUT:-${HPCBURST_CONF_OUT:-/dev/null}}/not-run.txt"; echo "--- SKIP: $t (0.00s)"; echo PASS ;;
  # The marker of a tunnel row whose long stream does not fit the deployment's max-model-len (internal/alpha, NotRunNote, issue #451),
  # on whatever row runs it; and the same with words where the numbers go, which the script must not print.
  not-run-long) echo "$HPCBURST_ALPHA_ROW: the deployment's max-model-len does not hold a long stream of the length the hour needs at the engine's measured rate (at 300 tokens/s with max-model-len 32768 the stream that fits is 1m47s, under the floor of 2m15s); the hour was not started; this run's jobs were cancelled by tag" > "${HPCBURST_ALPHA_OUT:-${HPCBURST_CONF_OUT:-/dev/null}}/not-run.txt"; echo "--- SKIP: $t (0.00s)"; echo PASS ;;
  not-run-long-words) echo "$HPCBURST_ALPHA_ROW: the deployment's max-model-len does not hold a long stream of the length the hour needs at the engine's measured rate (at owner-private-host tokens/s with max-model-len 32768 the stream that fits is 1m47s, under the floor of 2m15s); the hour was not started; this run's jobs were cancelled by tag" > "${HPCBURST_ALPHA_OUT:-${HPCBURST_CONF_OUT:-/dev/null}}/not-run.txt"; echo "--- SKIP: $t (0.00s)"; echo PASS ;;
  not-run-long-fit-words) echo "$HPCBURST_ALPHA_ROW: the deployment's max-model-len does not hold a long stream of the length the hour needs at the engine's measured rate (at 300 tokens/s with max-model-len 32768 the stream that fits is owner-private-host, under the floor of 2m15s); the hour was not started; this run's jobs were cancelled by tag" > "${HPCBURST_ALPHA_OUT:-${HPCBURST_CONF_OUT:-/dev/null}}/not-run.txt"; echo "--- SKIP: $t (0.00s)"; echo PASS ;;
  sleep) leave; touch "$STUB_STATE/started"; exec sleep 3600 ;;
  # A stopped run whose stack is up (internal/alpha, StackStateFile): the run's own stack named in the record directory as the test writes it, before anything else,
  # a job left, and then a hang (to be signalled), a panic or a timeout. STUB_STACK_STATE names another line than the stub's own directory.
  stack-sleep|stack-die|stack-timeout)
    st=${STUB_STACK_STATE:-state=$STUB_STATE/stack/st}
    mkdir -p "$STUB_STATE/stack/st"
    # The stack's kubeconfig, which the cleanup's release of the run's Allocations reads (STUB_NO_KUBECONFIG: a stack that has none).
    [ -n "${STUB_NO_KUBECONFIG:-}" ] || : > "$STUB_STATE/stack/st/kubeconfig"
    printf '%s\n' "$st" > "$HPCBURST_ALPHA_OUT/stack-state-dir"; chmod 600 "$HPCBURST_ALPHA_OUT/stack-state-dir"
    leave
    case $mode in
      stack-sleep) touch "$STUB_STATE/started"; exec sleep 3600 ;;
      stack-die) echo "=== RUN   $t"; echo "panic: the step died"; exit 2 ;;
      stack-timeout) echo "=== RUN   $t"; exit 124 ;;
    esac ;;
  # A job of the run's own tag that the queue shows only after STUB_HIDE_READS reads, in a run that then dies: a submission that lands after the cleanup's first looks.
  late-hidden-die) touch "$STUB_STATE/ran"; echo "hb-late-bbbbbbbbbbbb" >> "${HPCBURST_ALPHA_OUT:-${HPCBURST_CONF_OUT:-/dev/null}}/job-tags.txt"; echo "9003|hb-late-bbbbbbbbbbbb|normal|plgrid|PENDING" >> "$STUB_STATE/queue"; echo "=== RUN   $t"; echo "panic: the step died"; exit 2 ;;
  # The bulk row's staging of its shipped agent, then a stop before its own removal (internal/alpha, TestAgentDirFile): the directory, and the file
  # naming its exact path (STUB_TEST_AGENT_PATH, or the stub's own staging), as the test writes it; then it waits to be signalled.
  stage-and-sleep)
    d=${STUB_TEST_AGENT_DIR:-$STUB_STATE/staging/test-agent/abababababababababababababababababababababababababababababababab}
    mkdir -p "$d" && echo agent > "$d/hb-agent"
    printf 'staging=%s\ndir=%s\n' "${STUB_TEST_AGENT_STAGING:-$STUB_STATE/staging}" "${STUB_TEST_AGENT_PATH:-$d}" > "$HPCBURST_ALPHA_OUT/test-agent-dir"; chmod 600 "$HPCBURST_ALPHA_OUT/test-agent-dir"
    [ -z "${STUB_TEST_AGENT_LOCK:-}" ] || chmod 555 "$d"
    leave; touch "$STUB_STATE/started"; exec sleep 3600 ;;
  # A job of the run's own prefix whose tag was never written down (a watch that never delivered, a write that
  # failed), beside a job of another run's prefix; with untagged-not-run, the run ended NOT RUN with it pending.
  # The step dies mid-wait (the science agent's requirement on PR 255): the run's predecessor running and its successor
  # pending, neither written down, and the test binary gone as a panic leaves it.
  die-mid-wait)
    echo "9007|hb-alpha-${HPCBURST_ALPHA_RUN_ID:-none}-p1abc-0123456789ab|${HPCBURST_ALPHA_QOS:-normal}|${HPCBURST_ALPHA_PARTITION:-plgrid}|RUNNING" >> "$STUB_STATE/queue"
    echo "9008|hb-alpha-${HPCBURST_ALPHA_RUN_ID:-none}-s2def-0123456789ab|${HPCBURST_ALPHA_QOS:-normal}|${HPCBURST_ALPHA_PARTITION:-plgrid}|PENDING" >> "$STUB_STATE/queue"
    echo "=== RUN   $t"; echo "panic: the step died mid-wait"; exit 2 ;;
  untagged|untagged-not-run)
    echo "9005|hb-alpha-${HPCBURST_ALPHA_RUN_ID:-none}-x7k2p-0123456789ab|${HPCBURST_ALPHA_QOS:-normal}|${HPCBURST_ALPHA_PARTITION:-plgrid}|PENDING" >> "$STUB_STATE/queue"
    echo "9006|hb-alpha-ffffffffff-x7k2p-0123456789ab|${HPCBURST_ALPHA_QOS:-normal}|${HPCBURST_ALPHA_PARTITION:-plgrid}|PENDING" >> "$STUB_STATE/queue"
    if [ "$mode" = untagged ]; then echo "--- PASS: $t (0.01s)"; echo PASS; else
      echo "$HPCBURST_ALPHA_ROW: a job was still pending after 2h1m0s, a minute before the deployment's first end; this run's jobs were cancelled by tag" > "$HPCBURST_ALPHA_OUT/not-run.txt"
      echo "--- SKIP: $t (0.00s)"; echo PASS
    fi ;;
esac
`

// useAlphaStubs installs the stubs of an alpha row, over the ones newWorld and useStubGo made.
func (w *world) useAlphaStubs(rows ...string) {
	w.t.Helper()
	w.useStubGo()
	write(w.t, filepath.Join(w.bin, "go"), alphaStubGo, 0o755)
	write(w.t, filepath.Join(w.state, "testbin.sh"), alphaStubTest, 0o755)
	_ = rows
}

// pinnedBinaries lays out dir as hack/fetch-k3s.sh and hack/fetch-frp.sh do: k3s under k3s-1.36.5/, and frps and frpc at the top,
// each an executable file.
func pinnedBinaries(t *testing.T, dir string) {
	t.Helper()
	for _, f := range []string{"k3s-1.36.5/k3s", "frps", "frpc"} {
		write(t, filepath.Join(dir, f), "#!/bin/bash\n", 0o755)
	}
}

// alphaSettings adds what the alpha rows need to the world's settings file.
func (w *world) alphaSettings(mutate func(m map[string]string)) {
	w.t.Helper()
	bin := filepath.Join(w.dir, "bindir")
	key := filepath.Join(w.dir, "dialhome-key")
	// The directory is laid out as hack/fetch-k3s.sh and hack/fetch-frp.sh lay it out: every row that starts the stack checks it
	// before the slot is read (issue #444).
	pinnedBinaries(w.t, bin)
	write(w.t, key, "SEEDDIALKEY\n", 0o600)
	w.writeSettings(func(m map[string]string) {
		m["LIVE_DIALHOME_MODE"] = "direct"
		m["LIVE_DIALHOME_ADDR"] = "gateway-seed.example:29999"
		m["LIVE_BIN_DIR"] = bin
		m["LIVE_OWNER_GO_HELIOS_NOW"] = w.day
		m["LIVE_OWNER_GO_ATHENA_NOW"] = w.day
		m["LIVE_FRONT_HOST_LABEL"] = exampleFrontLabel
		if mutate != nil {
			mutate(m)
		}
		w.settingsMode = m["LIVE_DIALHOME_MODE"]
	})
}

// newAlphaWorld is a world with the alpha settings, the alpha stubs and the stub build scripts executable.
func newAlphaWorld(t *testing.T) *world { return newAlphaWorldAt(t, time.Now) }

// newAlphaWorldAt is newAlphaWorld with the clock that gives the world its day (newWorldAt).
func newAlphaWorldAt(t *testing.T, clock func() time.Time) *world {
	t.Helper()
	w := newWorldAt(t, clock)
	w.alphaSettings(nil)
	w.useAlphaStubs()
	for _, s := range []string{"hack/build-agents.sh", "hack/fetch-frp.sh", "hack/fetch-envoy.sh", "hack/build-stage-helper.sh"} {
		if err := os.Chmod(filepath.Join(w.repo, s), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	// The bulk row's shim build (build_test_shims) maps a cpuArch to its GOARCH through the one table, and every row builds its host binaries
	// with the release's build (alpha_build): the fixture takes both files as they are.
	for _, f := range []string{"cpu-arch.sh", "host-binaries.sh"} {
		b, err := os.ReadFile(filepath.Join(repoRoot(t), "hack", f))
		if err != nil {
			t.Fatal(err)
		}
		write(t, filepath.Join(w.repo, "hack", f), string(b), 0o644)
	}
	return w
}

func TestListNamesTheAlphaRowsAndTheAliases(t *testing.T) {
	w := newWorld(t)
	res := w.run(nil, "--list")
	if res.code != 0 {
		t.Fatalf("exit %d", res.code)
	}
	for _, s := range alphaShapes {
		w.contains(res, s.row+"  cluster  ready")
	}
	w.contains(res, "tunnel-hour  alias  runs tunnel-hour-athena in turn", "gpu-accounting  alias  runs gpu-accounting-athena-now in turn")
}

// The script's cluster shapes and the package's rows are one fact each: a partition, a QOS and a GPU count
// that differ would run a job the test then judges against another.
func TestTheScriptsShapesAreThePackagesRows(t *testing.T) {
	b, err := os.ReadFile(scriptPath(t))
	if err != nil {
		t.Fatal(err)
	}
	shapes := map[string][]string{}
	for _, l := range block(t, string(b), "CLUSTER SHAPES") {
		f := strings.Split(l, "|")
		shapes[f[0]] = f
	}
	all := append(builtRows(), alpha.AccountingRows()...)
	if len(all) != len(alphaShapes) {
		t.Fatalf("the package has %d alpha rows, the test table %d", len(all), len(alphaShapes))
	}
	for _, r := range all {
		f, ok := shapes[r.Name]
		if !ok {
			t.Errorf("%s: no cluster shape in the script", r.Name)
			continue
		}
		qos := r.QOS
		if qos == "" {
			qos = "-"
		}
		// name | host | profile | partition | qos | slot | account key | GPUs | CPUs | memory | time limit | timeout | extra
		if f[1] != r.Cluster || f[2] != r.ProfileName() || f[3] != r.Partition || f[4] != qos || f[7] != "1" {
			t.Errorf("%s: shape %v differs from the package's row %+v", r.Name, f, r)
		}
		// A row on Athena's one-job partition holds the owner's shared slot, which the slot guard reads by this column
		// (check_slot): the partition is the slot's token there (issue #376).
		if r.Partition == "plgrid-now" && f[5] != "plgrid-now" {
			t.Errorf("%s runs on plgrid-now and the shape names the slot %q: the slot guard would not read it", r.Name, f[5])
		}
		var h, m, s int
		if _, err := fmt.Sscanf(f[10], "%d:%d:%d", &h, &m, &s); err != nil {
			t.Errorf("%s: time limit %q: %v", r.Name, f[10], err)
			continue
		}
		if tl := time.Duration(h)*time.Hour + time.Duration(m)*time.Minute + time.Duration(s)*time.Second; tl != r.Lease {
			t.Errorf("%s: the shape's time limit %s is not the lease %s the run plans (the controller's Allocation time limit is the leaseLimit)", r.Name, tl, r.Lease)
		}
		// The optional 14th column is the start wait in minutes: the package's StartWait, and none where it has none.
		wantWait := ""
		if r.StartWait > 0 {
			wantWait = fmt.Sprint(int(r.StartWait / time.Minute))
		}
		if gotWait := func() string {
			if len(f) > 13 && f[13] != "-" {
				return f[13]
			}
			return ""
		}(); gotWait != wantWait {
			t.Errorf("%s: the shape's start wait is %q minutes, the package's row has %q", r.Name, gotWait, wantWait)
		}
		if tm := fmt.Sprint(int(r.Budget / time.Minute)); r.StartWait > 0 && f[11] != tm {
			t.Errorf("%s: the shape's timeout is %s minutes, the package's budget %s", r.Name, f[11], tm)
		}
	}
}

func TestEveryAlphaRowRunsOnlyWithYesAndPrintsItsShapeAndEstimate(t *testing.T) {
	for _, s := range alphaShapes {
		t.Run(s.row, func(t *testing.T) {
			w := newAlphaWorld(t)
			res := w.run(nil, "--run", s.row)
			if res.code != 4 {
				t.Fatalf("exit %d, want 4:\n%s", res.code, res.out)
			}
			w.contains(res, s.row+": shape: "+s.shape, "queue estimate: a start in about", "not run: pass --yes")
			if g := w.stateFile("go-argv"); g != "" {
				t.Errorf("something was built before --yes: %s", g)
			}
			argv := lines(w.stateFile("sbatch-argv"))
			if len(argv) != 1 || !strings.Contains(argv[0], "--test-only") || !strings.Contains(argv[0], "-A "+s.account) {
				t.Errorf("want exactly the estimate, for the row's account; got %v", argv)
			}
			if _, err := os.Stat(filepath.Join(w.state, "test-env-"+s.test)); err == nil {
				t.Error("the test binary ran without --yes")
			}
		})
	}
}

func TestAlphaRowsRefuseWithoutTheirSettings(t *testing.T) {
	cases := []struct {
		name   string
		row    string
		mutate func(map[string]string)
		want   []string
	}{
		{"no dial-home route at all", "alpha-athena-handover", func(m map[string]string) {
			delete(m, "LIVE_DIALHOME_MODE")
			delete(m, "LIVE_DIALHOME_ADDR")
			delete(m, "LIVE_BIN_DIR")
		}, []string{"setting LIVE_DIALHOME_MODE is missing", "setting LIVE_DIALHOME_ADDR is missing", "setting LIVE_BIN_DIR is missing"}},
		{"ssh mode without a key", "tunnel-hour-athena", func(m map[string]string) { m["LIVE_DIALHOME_MODE"] = "ssh" }, []string{"setting LIVE_DIALHOME_KEY is missing"}},
		{"a key that others can read", "tunnel-hour-helios", func(m map[string]string) {
			m["LIVE_DIALHOME_MODE"] = "ssh"
			m["LIVE_DIALHOME_KEY"] = "/etc/hostname"
		}, []string{"LIVE_DIALHOME_KEY names a file that is not mode 600"}},
		{"a mode that is none of the three", "alpha-athena-handover", func(m map[string]string) { m["LIVE_DIALHOME_MODE"] = "tcp" }, []string{"LIVE_DIALHOME_MODE must be direct, ssh or host-dialed"}},
		{"an address with no port", "alpha-athena-handover", func(m map[string]string) { m["LIVE_DIALHOME_ADDR"] = "gateway-seed.example" }, []string{"LIVE_DIALHOME_ADDR must be host:port"}},
		{"a binary directory that is not one", "tunnel-hour-athena", func(m map[string]string) { m["LIVE_BIN_DIR"] = "/no/such/dir" }, []string{"LIVE_BIN_DIR is not a directory"}},
		{"a relative binary directory", "tunnel-hour-athena", func(m map[string]string) { m["LIVE_BIN_DIR"] = "bin" }, []string{"LIVE_BIN_DIR must be an absolute path"}},
		{"an account the shape needs", "alpha-athena-handover", func(m map[string]string) { delete(m, "ACCOUNT_ATHENA_A100") }, []string{"setting ACCOUNT_ATHENA_A100 is missing"}},
		{"the provider's credentials", "alpha-helios-nooverlap", func(m map[string]string) { delete(m, "LIVE_CONF_CREDENTIALS_HELIOS") }, []string{"setting LIVE_CONF_CREDENTIALS_HELIOS is missing"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			w := newAlphaWorld(t)
			w.alphaSettings(c.mutate)
			res := w.run(nil, "--run", c.row, "--yes")
			if res.code != 3 {
				t.Fatalf("exit %d, want 3:\n%s", res.code, res.out)
			}
			w.contains(res, c.want...)
			if g := w.stateFile("go-argv"); g != "" || w.stateFile("sbatch-argv") != "" {
				t.Errorf("a refused run built or called the cluster: %s %s", g, w.stateFile("sbatch-argv"))
			}
		})
	}
}

// What an alpha row needs is its own: the dial-home route for none of the accounting rows.
func TestSettingsAreAskedOnlyOfTheRowsThatNeedThem(t *testing.T) {
	w := newAlphaWorld(t)
	w.alphaSettings(func(m map[string]string) {
		delete(m, "LIVE_DIALHOME_MODE")
		delete(m, "LIVE_DIALHOME_ADDR")
		delete(m, "LIVE_BIN_DIR")
	})
	for _, row := range []string{"gpu-accounting-helios", "gpu-accounting-athena", "gpu-accounting-athena-now"} {
		if res := w.run(nil, "--run", row); res.code != 4 {
			t.Errorf("%s with no dial-home route: exit %d, want 4:\n%s", row, res.code, res.out)
		}
	}
}

func TestTheNoOverlapRowDoesNotQueueBehindTheSlot(t *testing.T) {
	w := newAlphaWorld(t)
	w.seedQueue("5000|someone-elses-job|now|plgrid-gpu-gh200|RUNNING")
	res := w.run(nil, "--run", "alpha-helios-nooverlap", "--yes")
	if res.code != 3 {
		t.Fatalf("exit %d, want 3:\n%s", res.code, res.out)
	}
	w.contains(res, "already holds 1 job(s) of yours; not queuing behind it")
	if w.stateFile("go-argv") != "" || w.stateFile("cancelled") != "" {
		t.Errorf("a run that was refused built something or cancelled a job: %s %s", w.stateFile("go-argv"), w.stateFile("cancelled"))
	}
	// The same busy slot does not stop a row that has none.
	w2 := newAlphaWorld(t)
	w2.seedQueue("5000|someone-elses-job|now|plgrid-gpu-gh200|RUNNING")
	if res := w2.run(nil, "--run", "alpha-athena-handover", "--yes"); res.code != 0 {
		t.Errorf("a row with no slot, exit %d:\n%s", res.code, res.out)
	}
}

func TestAnAlphaRunBuildsBeforeTheSlotAndGivesTheTestItsEnvironment(t *testing.T) {
	for _, s := range alphaShapes {
		if !s.needsStack {
			continue
		}
		t.Run(s.row, func(t *testing.T) {
			w := newAlphaWorld(t)
			// A caller's dry switch must not reach a live run, whoever set it.
			res := w.run([]string{"HPCBURST_ALPHA_DRY=1", "HPCBURST_ALPHA_DRY_FAULT=cut"}, "--run", s.row, "--yes")
			if res.code != 0 {
				t.Fatalf("exit %d:\n%s", res.code, res.out)
			}
			w.contains(res, s.row+": tests: 1 passed, 0 failed, 0 skipped", s.row+": PASS", "cleanup: left behind 0 (cancelled 0)")
			// Every build step comes before the test binary runs, which is when the slot is in use.
			ev := lines(w.stateFile("events"))
			first := -1
			for i, e := range ev {
				if strings.HasPrefix(e, "testbin") {
					first = i
					break
				}
			}
			if first < 0 {
				t.Fatalf("the test never ran:\n%v", ev)
			}
			joined := strings.Join(ev[:first], "\n")
			for _, want := range []string{"go test", "go build", "build-agents ", "fetch-frp --agent-builds "} {
				if !strings.Contains(joined, want) {
					t.Errorf("%q did not run before the test binary:\n%s", want, joined)
				}
			}
			// Envoy's build is fetched for the router row, whose Instances run behind it, and for no other row (issue #521): a row that
			// does not start the router must not stage an Envoy it never runs.
			router := s.row == "beta-athena-now-router" || s.row == "beta-helios-now-router"
			if has := strings.Contains(joined, "fetch-envoy --agent-builds "); has != router {
				t.Errorf("%s: Envoy's build fetched before the test binary: %t, want %t:\n%s", s.row, has, router, joined)
			}
			// The test shim is built for the bulk row alone (issue #521, option (A)), one for each agent build, each with the digest of the
			// shipped agent beside it built in.
			argv := w.stateFile("go-argv")
			if has := strings.Contains(argv, "enginedouble/shim"); has != (s.row == "beta-athena-now-bulk") {
				t.Errorf("%s: the test shim built: %t, want %t:\n%s", s.row, has, s.row == "beta-athena-now-bulk", argv)
			}
			if s.row == "beta-athena-now-bulk" {
				for _, want := range []string{"-X main.wantAgentDigest=" + sha256Hex("agent\n"), "test-shim/hb-agent-x86_64", "test-shim/hb-agent-aarch64"} {
					if !strings.Contains(argv, want) {
						t.Errorf("the shim's builds lack %q:\n%s", want, argv)
					}
				}
			}
			env := w.stateFile("test-env-" + s.test)
			for _, bad := range []string{"HPCBURST_ALPHA_DRY"} {
				if strings.Contains(env, bad) {
					t.Errorf("%s reached a live run's test:\n%s", bad, env)
				}
			}
			want := []string{"HPCBURST_ALPHA_ROW=" + s.row, "HPCBURST_ALPHA_GPUS=1", "HPCBURST_ALPHA_ACCOUNT=" + s.account,
				"HPCBURST_ALPHA_DIALHOME_MODE=direct", "HPCBURST_ALPHA_DIALHOME_ADDR=gateway-seed.example:29999",
				"HPCBURST_ALPHA_HOST_LOCK=" + filepath.Join(w.dir, "locks", s.host+".lock"),
				"HPCBURST_ALPHA_CREDENTIALS=" + filepath.Join(w.dir, s.host+".ssh"), "HPCBURST_ALPHA_BIN_DIR=" + filepath.Join(w.dir, "bindir")}
			if s.hasQOS() {
				want = append(want, "HPCBURST_ALPHA_QOS="+s.slot)
			}
			// The keeper and bulk rows run in host-dialed mode alone, which has no address: the harness gives them that mode (world.command).
			if hostDialedOnly(s.row) {
				want = slices.DeleteFunc(want, func(x string) bool {
					return strings.HasPrefix(x, "HPCBURST_ALPHA_DIALHOME_MODE=") || strings.HasPrefix(x, "HPCBURST_ALPHA_DIALHOME_ADDR=")
				})
				want = append(want, "HPCBURST_ALPHA_DIALHOME_MODE=host-dialed")
				if strings.Contains(env, "HPCBURST_ALPHA_DIALHOME_ADDR") {
					t.Errorf("an address reached %s's test, which runs in host-dialed mode:\n%s", s.row, env)
				}
			}
			// The Sano rows' Provider gives its own staging directory (issue #735), from the settings; no other row is given one.
			if strings.HasPrefix(s.row, "alpha-sano-") || strings.HasPrefix(s.row, "beta-sano-") {
				want = append(want, "HPCBURST_ALPHA_STAGING_DIR=/SEEDSTAGE/hb-stage")
			} else if strings.Contains(env, "HPCBURST_ALPHA_STAGING_DIR") {
				t.Errorf("a staging directory reached %s's test, whose profile gives its own:\n%s", s.row, env)
			}
			for _, x := range want {
				if !strings.Contains(env, x) {
					t.Errorf("the test did not get %s:\n%s", x, env)
				}
			}
			if !s.hasQOS() && strings.Contains(env, "HPCBURST_ALPHA_QOS") {
				t.Errorf("a QOS reached a row that has none:\n%s", env)
			}
			if s.slot != "" {
				if m := slotUse.FindStringSubmatch(res.out); m == nil || m[1] != s.slot {
					t.Errorf("no slot-use line for %s:\n%s", s.slot, res.out)
				}
			} else {
				w.contains(res, "cluster run (no one-job slot): start ")
			}
			// The build directory the test is told of exists and holds what prepare made.
			for _, line := range strings.Split(env, "\n") {
				if d, ok := strings.CutPrefix(line, "HPCBURST_ALPHA_BUILD_DIR="); ok {
					for _, f := range []string{"bin/hpcburst", "agent-builds/hb-agent-x86_64", "agent-builds/frpc-aarch64"} {
						if _, err := os.Stat(filepath.Join(d, f)); err != nil {
							t.Errorf("the build directory lacks %s: %v", f, err)
						}
					}
				}
			}
			if strings.Contains(w.stateFile("ssh-argv"), "SEEDACCT") || strings.Contains(w.stateFile("ssh-argv"), "gateway-seed") {
				t.Errorf("a setting went into the ssh arguments, where ps shows it")
			}
		})
	}
}

// hasQOS says the row runs under a QOS of its own: the slot is a QOS (Helios's now). On Athena's plgrid-now the slot is the
// partition, whose own QOS applies, and no --qos is sent (issue #376).
func (s alphaShape) hasQOS() bool { return s.slot != "" && s.slot != "plgrid-now" }

// Each alias stands for its Athena row alone (issue #386: alpha graduates on Athena, and the Helios rows are beta's, run by
// their own names), so one test binary runs, its PASS is the row's, and no Helios row is run or named. The helios row
// still runs by its name (beta_rows_test.go and the rows' own tests).
func TestTheAliasesRunTheirAthenaRowAlone(t *testing.T) {
	for alias, row := range map[string]string{
		"tunnel-hour": "tunnel-hour-athena",
		// Since 12 Nov 2026 (issue #145) gpu-accounting stands for the row on plgrid-now, the A100 queue being days out.
		"gpu-accounting": "gpu-accounting-athena-now",
	} {
		t.Run(alias, func(t *testing.T) {
			w := newAlphaWorld(t)
			res := w.run(nil, "--run", alias, "--yes")
			if res.code != 0 {
				t.Fatalf("exit %d:\n%s", res.code, res.out)
			}
			if !strings.Contains(res.out, row+": PASS") {
				t.Fatalf("%s: PASS is missing:\n%s", row, res.out)
			}
			if strings.Contains(res.out, "helios") {
				t.Errorf("a Helios row ran, or was named, in an alias run:\n%s", res.out)
			}
			if n := strings.Count(w.stateFile("events"), "testbin "); n != 1 {
				t.Errorf("%d test runs, want 1", n)
			}
			// The row's own name is a prefix of its plgrid-now twin's: only the one the alias names ran.
			if other := "gpu-accounting-athena"; alias == "gpu-accounting" && strings.Contains(res.out, other+": ") {
				t.Errorf("the alias %s also ran %s:\n%s", alias, other, res.out)
			}
		})
	}
	// A bare name that is no row or alias is still an error.
	w := newAlphaWorld(t)
	if res := w.run(nil, "--run", "tunnel", "--yes"); res.code != 2 {
		t.Errorf("an unknown name: exit %d, want 2:\n%s", res.code, res.out)
	}
}

func TestASkippedOrFailedAlphaTestIsAFailure(t *testing.T) {
	for _, mode := range []string{"skip", "fail"} {
		for _, row := range []string{"alpha-athena-handover", "gpu-accounting-athena", "gpu-accounting-athena-now"} {
			t.Run(mode+"/"+row, func(t *testing.T) {
				w := newAlphaWorld(t)
				res := w.run([]string{"STUB_ALPHA_MODE=" + mode}, "--run", row, "--yes")
				if res.code != 1 {
					t.Fatalf("exit %d, want 1:\n%s", res.code, res.out)
				}
				w.contains(res, row+": FAIL")
				if mode == "skip" {
					w.contains(res, "skipped: its gate was not met")
				}
			})
		}
	}
}

// A tag the test writes down only after its job is queued is still the run's: the cleanup reads the file when
// the run ends, and cancels that job and only that.
func TestAJobWhoseTagWasWrittenLateIsStillCancelled(t *testing.T) {
	for _, row := range []string{"alpha-helios-nooverlap", "alpha-athena-handover", "gpu-accounting-helios"} {
		t.Run(row, func(t *testing.T) {
			w := newAlphaWorld(t)
			res := w.run([]string{"STUB_ALPHA_MODE=leave-late", "STUB_FOREIGN=1"}, "--run", row, "--yes")
			// As for the conformance rows: the leftover is cancelled and gone, so the pass stands.
			if res.code != 0 {
				t.Fatalf("exit %d, want 0 (the job it left was cancelled):\n%s", res.code, res.out)
			}
			w.contains(res, "cleanup: left behind 0 (cancelled 1)")
			if got := strings.TrimSpace(w.stateFile("cancelled")); got != "9001" {
				t.Errorf("cancelled %q, want exactly the tagged job 9001 and not the controller's 9002", got)
			}
			if !strings.Contains(w.stateFile("queue"), "9002|hb-controller") {
				t.Errorf("the foreign job left the queue: %s", w.stateFile("queue"))
			}
		})
	}
}

// A job of the run's own prefix is the run's, whether or not its tag was written down (review of PR 255, B3): the
// script draws the run's ID, passes it to the test, and its cleanup cancels every job whose name begins with
// "hb-alpha-<ID>-", and no job of another run's prefix. Each stack row draws its own ID, 10 hex digits.
func TestTheCleanupFindsTheRunsJobsByItsPrefix(t *testing.T) {
	for _, row := range []string{"alpha-helios-nooverlap", "alpha-athena-handover", "tunnel-hour-helios", "tunnel-hour-athena"} {
		t.Run(row, func(t *testing.T) {
			w := newAlphaWorld(t)
			res := w.run([]string{"STUB_ALPHA_MODE=untagged"}, "--run", row, "--yes")
			if res.code != 0 {
				t.Fatalf("exit %d, want 0 (the run's job was cancelled by its prefix):\n%s", res.code, res.out)
			}
			w.contains(res, "cleanup: left behind 0 (cancelled 1)")
			if got := strings.TrimSpace(w.stateFile("cancelled")); got != "9005" {
				t.Errorf("cancelled %q, want exactly 9005, the job of the run's prefix", got)
			}
			if q := w.stateFile("queue"); !strings.Contains(q, "9006|hb-alpha-ffffffffff-") || strings.Contains(q, "9005|") {
				t.Errorf("the queue after the cleanup:\n%s", q)
			}
			env := w.stateFile("test-env-" + map[bool]string{true: "TestTunnelHour", false: map[bool]string{true: "TestAlphaHeliosNoOverlap", false: "TestAlphaAthenaHandover"}[strings.Contains(row, "nooverlap")]}[strings.HasPrefix(row, "tunnel-hour-")])
			if !regexp.MustCompile(`(?m)^HPCBURST_ALPHA_RUN_ID=[0-9a-f]{10}$`).MatchString(env) {
				t.Errorf("the test was not given a run ID of 10 hex digits:\n%s", env)
			}
		})
	}
}

// A step that dies mid-wait leaves a definite outcome (the science agent's requirement on PR 255): the row is a
// failure, never a pass nor a NOT RUN, and the cleanup cancels both of the run's jobs by its prefix, though neither was
// written down. internal/lifecycle shows the deployment then ends at the guard's last end with no third Allocation.
func TestAStepThatDiesMidWaitFailsAndItsJobsAreCancelled(t *testing.T) {
	for _, row := range []string{"alpha-helios-nooverlap", "alpha-athena-handover"} {
		t.Run(row, func(t *testing.T) {
			w := newAlphaWorld(t)
			res := w.run([]string{"STUB_ALPHA_MODE=die-mid-wait"}, "--run", row, "--yes")
			if res.code != 1 {
				t.Fatalf("exit %d, want 1:\n%s", res.code, res.out)
			}
			w.contains(res, row+": FAIL", "cleanup: left behind 0 (cancelled 2)")
			if strings.Contains(res.out, row+": PASS") || strings.Contains(res.out, row+": NOT RUN") {
				t.Errorf("a step that died was reported as a pass or a NOT RUN:\n%s", res.out)
			}
			if got := strings.Fields(w.stateFile("cancelled")); !slices.Equal(got, []string{"9007", "9008"}) {
				t.Errorf("cancelled %v, want both of the run's jobs, 9007 and 9008", got)
			}
		})
	}
}

// A tunnel row whose job was still pending a minute before its deployment's first end is NOT RUN, exit 3, on
// either cluster (the science agent's ruling on PR 255), with the script's line for it, and the cleanup cancels
// a job of the run's prefix still pending then, whether or not its tag was written down.
func TestATunnelRowNotRunAtItsFirstEndIsCleanedUpByItsPrefix(t *testing.T) {
	// The Sano serve row (issue #735) is a row of one job with no start wait, so its first clock is cut at its deployment's first end too: a queue
	// wait of 90 minutes is NOT RUN there, not a FAIL (internal/alpha, FirstClock).
	for _, row := range []string{"tunnel-hour-helios", "tunnel-hour-athena", "alpha-sano-serve", "alpha-sano-model-nanbeige", "alpha-sano-model-inkling", "alpha-sano-operator-commands", "alpha-sano-serving-window", "alpha-sano-shared-gpu", "beta-sano-llmlab-baseline"} {
		t.Run(row, func(t *testing.T) {
			w := newAlphaWorld(t)
			res := w.run([]string{"STUB_ALPHA_MODE=untagged-not-run"}, "--run", row, "--yes")
			if res.code != 3 {
				t.Fatalf("exit %d, want 3:\n%s", res.code, res.out)
			}
			w.contains(res, row+": NOT RUN (a job was still pending a minute before its deployment's first end and was cancelled by its tag; not a failure)", "cleanup: left behind 0 (cancelled 1)")
			if got := strings.TrimSpace(w.stateFile("cancelled")); got != "9005" {
				t.Errorf("cancelled %q, want exactly 9005", got)
			}
		})
	}
	// The handover row has no first end: a marker that names one is no NOT RUN there (its other bound, the wait in the
	// queue, is NOT RUN with a marker that names that: TestEveryRowCanBeNotRunWhateverItsBound).
	for _, row := range []string{"alpha-athena-handover", "alpha-sano-handover"} {
		w := newAlphaWorld(t)
		if res := w.run([]string{"STUB_ALPHA_MODE=untagged-not-run"}, "--run", row, "--yes"); res.code != 1 || strings.Contains(res.out, "NOT RUN") {
			t.Errorf("%s with a not-run marker: exit %d, want 1 and no NOT RUN:\n%s", row, res.code, res.out)
		}
	}
}

func TestASignalDuringAnAlphaRunRunsTheCleanup(t *testing.T) {
	w := newAlphaWorld(t)
	cmd, out := w.start([]string{"STUB_ALPHA_MODE=sleep"}, "--run", "alpha-helios-nooverlap", "--yes")
	w.waitFor("started")
	if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case <-done:
	case <-time.After(60 * time.Second):
		t.Fatalf("the script did not stop after SIGTERM:\n%s", out.String())
	}
	w.noLeftoverProcess(cmd)
	if !strings.Contains(out.String(), "cleanup: left behind 0 (cancelled 1)") || strings.TrimSpace(w.stateFile("cancelled")) != "9001" {
		t.Errorf("the signalled run did not cancel its tagged job (cancelled %q):\n%s", w.stateFile("cancelled"), out.String())
	}
}

func TestPlanNamesTheAlphaRowsWhenTheStackChanges(t *testing.T) {
	alphaRows := []string{"alpha-athena-handover", "alpha-helios-nooverlap", "tunnel-hour-athena", "tunnel-hour-helios", "alpha-athena-now-serve", "alpha-athena-now-nooverlap", "beta-athena-now-router", "beta-athena-now-keeper", "beta-athena-now-bulk", "beta-helios-now-router", "alpha-sano-serve", "alpha-sano-model-nanbeige", "alpha-sano-model-inkling", "alpha-sano-operator-commands", "alpha-sano-serving-window", "alpha-sano-shared-gpu", "alpha-sano-handover", "beta-sano-llmlab-baseline", "beta-athena-now-llmlab-baseline"}
	// The rehearsal row (issue #193) builds and runs the same stack, on this host: it is a local row.
	stackRows := append(append([]string{}, alphaRows...), "rehearsal-part3")
	cases := []struct {
		name, path, content string
		want                []string
	}{
		{"a package only the stack imports", "internal/stack/stack.go", "package stack\n\nvar X = 1\n", stackRows},
		// The attach row (issue #735) is a local row whose test is in the rows' package, so a change to the package selects it with them; it runs none of
		// the stack, so a change to a stack package or binary does not (the next two cases).
		{"the rows' own package", "internal/alpha/alpha.go", "package alpha\n\nvar X = 1\n", append(append([]string{}, alphaRows...), "alpha-sano-model-attach")},
		{"a stack binary", "cmd/hpcburst-front/main.go", "package main\n\nimport _ \"example.test/fx/internal/stack\"\n\nfunc main() { _ = 1 }\n", stackRows},
		{"the example the rows apply", "examples/provider-athena-a100.yaml", "kind: Provider\nx: 1\n", []string{"alpha-athena-handover"}},
		{"the Sano example the Sano rows apply", "examples/provider-sano-a100.yaml", "kind: Provider\nx: 1\n", []string{"alpha-sano-handover", "alpha-sano-model-inkling", "alpha-sano-operator-commands", "alpha-sano-model-nanbeige", "alpha-sano-serve", "alpha-sano-serving-window", "alpha-sano-shared-gpu", "alpha-sano-stage", "beta-sano-llmlab-baseline"}},
		{"a package the accounting rows and conformance run, not the stack", "internal/providerctl/providerctl.go", "package providerctl\n\nimport _ \"example.test/fx/internal/slurm\"\n\nvar X = 1\n",
			[]string{"conformance-athena", "conformance-helios", "conformance-helios-gh200", "gpu-accounting-athena", "gpu-accounting-athena-now", "gpu-accounting-helios", "reach-athena", "reach-helios", "reach-host-dialed-athena", "reach-host-dialed-helios", "alpha-athena-now-stage", "alpha-athena-now-stage-qwen3-vl", "alpha-sano-stage"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			w := newWorld(t)
			res := w.run(nil, "--plan", w.commit(c.path, c.content))
			if res.code != 0 {
				t.Fatalf("exit %d:\n%s", res.code, res.out)
			}
			got := runSet(t, res.out)
			sort.Strings(c.want)
			if strings.Join(got, ",") != strings.Join(c.want, ",") {
				t.Errorf("run set %v, want %v\n%s", got, c.want, res.out)
			}
			// The plan names what changed for each row it covers: that is its map from a row to code.
			for _, r := range c.want {
				kind := "cluster"
				if r == "rehearsal-part3" || r == "alpha-sano-model-attach" {
					kind = "local"
				}
				w.contains(res, "covered: "+r+" ("+kind+"; gate ")
			}
		})
	}
}

// The script's timeout for a queued row is the row's run time plus the wait in the queue the operator allows, once for each of
// its jobs, so a long wait does not eat the run's time (the real-engine row has the same two clocks). The expected
// values are the shape's timeout column, 152 minutes for the handover and 25 for the accounting rows, plus the waits.
func TestTheTimeoutIsTheRunTimePlusTheWaitInTheQueue(t *testing.T) {
	for _, c := range []struct{ row, test, want string }{
		{"alpha-athena-handover", "TestAlphaAthenaHandover", "-test.timeout 173m"}, // 152 + 2 * 600/60 + 1
		{"gpu-accounting-athena", "TestGPUAccounting", "-test.timeout 36m"},        // 25 + 600/60 + 1
		// Under a start-wait bound the bound is the first clock: 32 + 0 + 1, whatever the wait the operator allows.
		{"gpu-accounting-helios", "TestGPUAccounting", "-test.timeout 33m"},
		// The row on plgrid-now has a start wait too: the same 32 + 0 + 1.
		{"gpu-accounting-athena-now", "TestGPUAccounting", "-test.timeout 33m"},
	} {
		t.Run(c.row, func(t *testing.T) {
			w := newAlphaWorld(t)
			if res := w.run([]string{"LIVE_PENDING_MAX_SECONDS=600"}, "--run", c.row, "--yes"); res.code != 0 {
				t.Fatalf("exit %d:\n%s", res.code, res.out)
			}
			if args := w.stateFile("test-args-" + c.test); !strings.Contains(args, c.want) {
				t.Errorf("the test binary ran with %q, want %q", args, c.want)
			}
			env := w.stateFile("test-env-" + c.test)
			if c.row == "gpu-accounting-helios" || c.row == "gpu-accounting-athena-now" {
				// The bound is its first clock; the operator's wait is not passed on, and does not lengthen the timeout.
				if !strings.Contains(env, "HPCBURST_CONF_START_WAIT=10m") || strings.Contains(env, "PENDING_MAX_SECONDS") {
					t.Errorf("the test did not get the start-wait bound alone as its first clock:\n%s", env)
				}
			} else if !strings.Contains(env, "PENDING_MAX_SECONDS=600") {
				t.Errorf("the test did not get the wait as its first clock:\n%s", env)
			}
		})
	}
}

// The wait in the queue, the first clock of a queued run, is 30 minutes on the rows that hold QOS now's GPU for
// hours and 2 hours on the others (issue #222: a job of ours that pends for two hours stands in the owner's one-job
// slot); an explicit LIVE_PENDING_MAX_SECONDS overrides either, longer or shorter. The bound reaches the test as its
// first clock and the script's timeout is the row's run time (the shape's timeout column) plus the bound for each of the
// row's jobs (review of PR 284, B5), plus one. The values are worked out by hand from the issue and the shapes:
// 222 + 2 * 30 + 1 = 283, 175 + 30 + 1 = 206, 152 + 2 * 120 + 1 = 393, 175 + 120 + 1 = 296, 222 + 2 * 10 + 1 = 243,
// 175 + 90 + 1 = 266, 175 + 10 + 1 = 186. They are not read from the script's table or its constants.
func TestThePendingBoundDefaultsAndOverrides(t *testing.T) {
	for _, c := range []struct {
		name, row, test, setting, wantEnv, wantTimeout string
	}{
		{"no-overlap, default", "alpha-helios-nooverlap", "TestAlphaHeliosNoOverlap", "", "HPCBURST_ALPHA_PENDING_MAX_SECONDS=1800", "283m"},
		{"the hour on Helios, default", "tunnel-hour-helios", "TestTunnelHour", "", "HPCBURST_ALPHA_PENDING_MAX_SECONDS=1800", "206m"},
		{"the handover, default", "alpha-athena-handover", "TestAlphaAthenaHandover", "", "HPCBURST_ALPHA_PENDING_MAX_SECONDS=7200", "393m"},
		{"the hour on Athena, default", "tunnel-hour-athena", "TestTunnelHour", "", "HPCBURST_ALPHA_PENDING_MAX_SECONDS=7200", "296m"},
		{"no-overlap, a shorter wait asked for", "alpha-helios-nooverlap", "TestAlphaHeliosNoOverlap", "600", "HPCBURST_ALPHA_PENDING_MAX_SECONDS=600", "243m"},
		{"the hour on Helios, a longer wait asked for", "tunnel-hour-helios", "TestTunnelHour", "5400", "HPCBURST_ALPHA_PENDING_MAX_SECONDS=5400", "266m"},
		{"the hour on Athena, a shorter wait asked for", "tunnel-hour-athena", "TestTunnelHour", "600", "HPCBURST_ALPHA_PENDING_MAX_SECONDS=600", "186m"},
		// A part of a minute rounds each wait up, so a wait never eats the run's time: 222 + 2 * 1 + 1 = 225, 222 + 2 * 2 + 1 = 227.
		{"no-overlap, 59 seconds asked for", "alpha-helios-nooverlap", "TestAlphaHeliosNoOverlap", "59", "HPCBURST_ALPHA_PENDING_MAX_SECONDS=59", "225m"},
		{"no-overlap, 90 seconds asked for", "alpha-helios-nooverlap", "TestAlphaHeliosNoOverlap", "90", "HPCBURST_ALPHA_PENDING_MAX_SECONDS=90", "227m"},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newAlphaWorld(t)
			var env []string
			if c.setting != "" {
				env = []string{"LIVE_PENDING_MAX_SECONDS=" + c.setting}
			}
			if res := w.run(env, "--run", c.row, "--yes"); res.code != 0 {
				t.Fatalf("exit %d:\n%s", res.code, res.out)
			}
			if got := lines(w.stateFile("test-env-" + c.test)); !containsString(got, c.wantEnv) {
				t.Errorf("the test did not get %s as a line of its environment:\n%s", c.wantEnv, strings.Join(got, "\n"))
			}
			if args := w.stateFile("test-args-" + c.test); !strings.Contains(args, "-test.timeout "+c.wantTimeout) {
				t.Errorf("the test binary ran with %q, want -test.timeout %s", args, c.wantTimeout)
			}
		})
	}
}

// Every environment that reaches a gpu-accounting row is the script's own: the caller's dry switch and record
// directory are removed, and the row's QOS and its first clock are set.
func TestTheAccountingRowsGetTheirQOSAndNoDryEnvironment(t *testing.T) {
	w := newAlphaWorld(t)
	res := w.run([]string{"HPCBURST_ALPHA_DRY=1", "HPCBURST_ALPHA_DRY_FAULT=node-two", "HPCBURST_ALPHA_ROW=gpu-accounting-helios", "HPCBURST_ALPHA_OUT=/caller/out"},
		"--run", "gpu-accounting-helios", "--yes")
	if res.code != 0 {
		t.Fatalf("exit %d:\n%s", res.code, res.out)
	}
	env := w.stateFile("test-env-TestGPUAccounting")
	for _, bad := range []string{"HPCBURST_ALPHA_DRY", "HPCBURST_ALPHA_ROW", "HPCBURST_ALPHA_OUT"} {
		if strings.Contains(env, bad) {
			t.Errorf("%s reached a live accounting run:\n%s", bad, env)
		}
	}
	for _, want := range []string{"HPCBURST_CONF_QOS=now", "HPCBURST_CONF_START_WAIT=10m", "HPCBURST_CONF_PARTITION=plgrid-gpu-gh200", "HPCBURST_CONF_GPUS=1"} {
		if !strings.Contains(env, want) {
			t.Errorf("the test did not get %s:\n%s", want, env)
		}
	}
	// The bound is its one clock: the wait in the queue the operator allows is the Athena row's.
	if strings.Contains(env, "HPCBURST_CONF_PENDING_MAX_SECONDS") {
		t.Errorf("a row with a start wait got a second clock:\n%s", env)
	}
	// A row with no QOS gets none.
	w2 := newAlphaWorld(t)
	if res := w2.run(nil, "--run", "gpu-accounting-athena", "--yes"); res.code != 0 {
		t.Fatalf("exit %d:\n%s", res.code, res.out)
	}
	env2 := w2.stateFile("test-env-TestGPUAccounting")
	if strings.Contains(env2, "HPCBURST_CONF_QOS") || strings.Contains(env2, "HPCBURST_CONF_START_WAIT") {
		t.Errorf("a QOS or a start wait reached a row that has none:\n%s", env2)
	}
	if !strings.Contains(env2, "HPCBURST_CONF_PENDING_MAX_SECONDS=7200") {
		t.Errorf("the row with no start wait did not get the wait in the queue:\n%s", env2)
	}
}

// In ssh mode the dial-home key's path reaches the test; in direct mode no key does.
func TestTheDialHomeKeyReachesTheTestInSSHModeOnly(t *testing.T) {
	w := newAlphaWorld(t)
	key := filepath.Join(w.dir, "dialhome-key")
	w.alphaSettings(func(m map[string]string) {
		m["LIVE_DIALHOME_MODE"] = "ssh"
		m["LIVE_DIALHOME_KEY"] = key
	})
	if res := w.run(nil, "--run", "tunnel-hour-athena", "--yes"); res.code != 0 {
		t.Fatalf("exit %d:\n%s", res.code, res.out)
	}
	env := w.stateFile("test-env-TestTunnelHour")
	for _, want := range []string{"HPCBURST_ALPHA_DIALHOME_MODE=ssh", "HPCBURST_ALPHA_DIALHOME_KEY=" + key} {
		if !strings.Contains(env, want) {
			t.Errorf("the test did not get %s:\n%s", want, env)
		}
	}
	w2 := newAlphaWorld(t)
	if res := w2.run(nil, "--run", "tunnel-hour-athena", "--yes"); res.code != 0 {
		t.Fatalf("exit %d:\n%s", res.code, res.out)
	}
	if env := w2.stateFile("test-env-TestTunnelHour"); strings.Contains(env, "DIALHOME_KEY") {
		t.Errorf("a key reached a direct-mode run:\n%s", env)
	}
}

// Host-dialed mode (HBEP-6, Dial-home modes; HBEP-11, open question 8, amended 9 Nov 2026) has no address and
// no key: the host dials the jobs through the login node. The row runs with neither setting, and the test gets
// the mode and no address, whatever the caller's environment holds. Direct and ssh still pass their address
// (and ssh its key), as they did.
func TestHostDialedModeNeedsNoAddressAndPassesNone(t *testing.T) {
	const staleAddr = "stale-callers-env.example:1"
	staleEnv := []string{"HPCBURST_ALPHA_DIALHOME_ADDR=" + staleAddr, "HPCBURST_ALPHA_DIALHOME_KEY=/stale/key"}
	w := newAlphaWorld(t)
	w.alphaSettings(func(m map[string]string) {
		m["LIVE_DIALHOME_MODE"] = "host-dialed"
		delete(m, "LIVE_DIALHOME_ADDR")
		// A key left in the settings from an ssh run is not needed and is not passed.
		m["LIVE_DIALHOME_KEY"] = filepath.Join(w.dir, "dialhome-key")
	})
	if res := w.run(staleEnv, "--run", "tunnel-hour-athena", "--yes"); res.code != 0 {
		t.Fatalf("host-dialed with no address: exit %d, want 0:\n%s", res.code, res.out)
	}
	got := lines(w.stateFile("test-env-TestTunnelHour"))
	if !containsString(got, "HPCBURST_ALPHA_DIALHOME_MODE=host-dialed") {
		t.Errorf("the test did not get the mode host-dialed:\n%s", strings.Join(got, "\n"))
	}
	for _, banned := range []string{"DIALHOME_ADDR", "DIALHOME_KEY", staleAddr} {
		for _, l := range got {
			if strings.Contains(l, banned) {
				t.Errorf("host-dialed mode passed %q to the test:\n%s", l, strings.Join(got, "\n"))
			}
		}
	}
	// The others are unchanged: direct passes its address and no key; ssh its address and its key.
	for _, mode := range []string{"direct", "ssh"} {
		w2 := newAlphaWorld(t)
		key := filepath.Join(w2.dir, "dialhome-key")
		w2.alphaSettings(func(m map[string]string) {
			m["LIVE_DIALHOME_MODE"] = mode
			m["LIVE_DIALHOME_KEY"] = key
		})
		if res := w2.run(nil, "--run", "tunnel-hour-athena", "--yes"); res.code != 0 {
			t.Fatalf("%s: exit %d, want 0:\n%s", mode, res.code, res.out)
		}
		got := lines(w2.stateFile("test-env-TestTunnelHour"))
		want := []string{"HPCBURST_ALPHA_DIALHOME_MODE=" + mode, "HPCBURST_ALPHA_DIALHOME_ADDR=gateway-seed.example:29999"}
		if mode == "ssh" {
			want = append(want, "HPCBURST_ALPHA_DIALHOME_KEY="+key)
		}
		for _, l := range want {
			if !containsString(got, l) {
				t.Errorf("%s mode: the test did not get %s:\n%s", mode, l, strings.Join(got, "\n"))
			}
		}
		if hasKey := slices.ContainsFunc(got, func(l string) bool { return strings.Contains(l, "DIALHOME_KEY") }); hasKey != (mode == "ssh") {
			t.Errorf("%s mode: a key reached the test: %v, want %v", mode, hasKey, mode == "ssh")
		}
	}
}

// What host-dialed mode refuses, and what direct mode still needs (HBEP-6, Dial-home modes): an address set
// with host-dialed is refused, so a row cannot read as if it had one; a mode that is none of the three is
// refused with the three named; and direct still needs its address, host:port. Each is refused before anything
// is built or called (exit 3).
func TestHostDialedModeSettingsAreRefusedWhenWrong(t *testing.T) {
	for _, c := range []struct {
		name   string
		mutate func(map[string]string)
		want   string
	}{
		{"host-dialed with an address", func(m map[string]string) { m["LIVE_DIALHOME_MODE"] = "host-dialed" }, "LIVE_DIALHOME_ADDR must not be set in host-dialed mode"},
		{"a mode that is none of the three", func(m map[string]string) { m["LIVE_DIALHOME_MODE"] = "tcp" }, "LIVE_DIALHOME_MODE must be direct, ssh or host-dialed"},
		{"direct with no address", func(m map[string]string) { delete(m, "LIVE_DIALHOME_ADDR") }, "setting LIVE_DIALHOME_ADDR is missing"},
		{"direct with an address with no port", func(m map[string]string) { m["LIVE_DIALHOME_ADDR"] = "gateway-seed.example" }, "LIVE_DIALHOME_ADDR must be host:port"},
		{"ssh with no address", func(m map[string]string) {
			m["LIVE_DIALHOME_MODE"] = "ssh"
			m["LIVE_DIALHOME_KEY"] = filepath.Join(filepath.Dir(m["LIVE_BIN_DIR"]), "dialhome-key")
			delete(m, "LIVE_DIALHOME_ADDR")
		}, "setting LIVE_DIALHOME_ADDR is missing"},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newAlphaWorld(t)
			w.alphaSettings(c.mutate)
			res := w.run(nil, "--run", "tunnel-hour-athena", "--yes")
			if res.code != 3 {
				t.Fatalf("exit %d, want 3:\n%s", res.code, res.out)
			}
			w.contains(res, c.want)
			if g := w.stateFile("go-argv"); g != "" || w.stateFile("sbatch-argv") != "" {
				t.Errorf("a refused run built or called the cluster: %s %s", g, w.stateFile("sbatch-argv"))
			}
		})
	}
}

// The rows that hold QOS now's GPU, the owner's shared slot, for hours need the owner's go on top of --yes
// (the development rule on #145). The expected hold is worked out by hand: the shortest lease, 1 h 46 min, and
// for the no-overlap row 45 minutes more for the successor to start and become ready, 2 h 31 min, which the
// script rounds up to ten minutes, 2 h 40 min; the hour's row holds its lease, by default 2 h 17 min (the GH200 measurement of 23 min 39 s is over the 20 minutes
// under which the short lease would be kept), rounded to 2 h 20 min.
func TestTheRowsThatHoldTheOwnersSlotForHoursNeedTheOwnersGo(t *testing.T) {
	rows := []struct{ row, setting, hold string }{
		// The note states the pend and the hold (issue #222): the owner reads both before saying yes.
		{"alpha-helios-nooverlap", "LIVE_OWNER_GO_HELIOS_NOW", "may pend up to 30 min in the queue (then it is cancelled by its tag and the run is NOT RUN), then holds QOS now's GPU for about 2 h 40 min; the owner's go is needed (the development rule on #145)"},
		{"tunnel-hour-helios", "LIVE_OWNER_GO_HELIOS_NOW", "may pend up to 30 min in the queue (then it is cancelled by its tag and the run is NOT RUN), then holds QOS now's GPU for about 2 h 20 min; the owner's go is needed (the development rule on #145)"},
		// Row A on plgrid-now (issue #376, Q6): its start wait of 10 minutes, then the hour it holds the slot: 10 + 48 + 2.
		{"alpha-athena-now-serve", "LIVE_OWNER_GO_ATHENA_NOW", "may wait up to 10 min to start (then it is cancelled by its tag and the run is NOT RUN), then holds the plgrid-now slot for about 1 h 00 min; the owner's go is needed (the development rule on #145)"},
		// The router row on plgrid-now (issue #521) holds the slot as row A does: 10 + 48 + 2.
		{"beta-athena-now-router", "LIVE_OWNER_GO_ATHENA_NOW", "may wait up to 10 min to start (then it is cancelled by its tag and the run is NOT RUN), then holds the plgrid-now slot for about 1 h 00 min; the owner's go is needed (the development rule on #145)"},
		// The keeper row on plgrid-now (issue #521) holds the slot as row A does: 10 + 48 + 2.
		{"beta-athena-now-keeper", "LIVE_OWNER_GO_ATHENA_NOW", "may wait up to 10 min to start (then it is cancelled by its tag and the run is NOT RUN), then holds the plgrid-now slot for about 1 h 00 min; the owner's go is needed (the development rule on #145)"},
		// The bulk row on plgrid-now (issue #521) holds the slot as row A does: 10 + 48 + 2.
		{"beta-athena-now-bulk", "LIVE_OWNER_GO_ATHENA_NOW", "may wait up to 10 min to start (then it is cancelled by its tag and the run is NOT RUN), then holds the plgrid-now slot for about 1 h 00 min; the owner's go is needed (the development rule on #145)"},
		// The router row on Helios (issue #566) holds QOS now's GPU for its lease, MinLease's 106 minutes, rounded up to ten.
		{"beta-helios-now-router", "LIVE_OWNER_GO_HELIOS_NOW", "may pend up to 30 min in the queue (then it is cancelled by its tag and the run is NOT RUN), then holds QOS now's GPU for about 1 h 50 min; the owner's go is needed (the development rule on #145)"},
		// Row B on plgrid-now (issue #376): its first start wait, then 10 + 21 + 3 + 10 + 12 + 3 = 59 minutes, rounded up to ten.
		{"alpha-athena-now-nooverlap", "LIVE_OWNER_GO_ATHENA_NOW", "may wait up to 10 min to start (then it is cancelled by its tag and the run is NOT RUN), then holds the plgrid-now slot for about 1 h 00 min; the owner's go is needed (the development rule on #145)"},
		// The pre-staging row (issue #376): its start wait, then 10 + 30 + 2 = 42 minutes, rounded up to ten.
		{"alpha-athena-now-stage", "LIVE_OWNER_GO_ATHENA_NOW", "may wait up to 10 min to start (then it is cancelled by its tag and the run is NOT RUN), then holds the plgrid-now slot for about 0 h 50 min; the owner's go is needed (the development rule on #145)"},
		// The baseline's pre-staging row (issue #764) is the stage row's shape: 10 + 30 + 2 = 42 minutes, rounded up to ten.
		{"alpha-athena-now-stage-qwen3-vl", "LIVE_OWNER_GO_ATHENA_NOW", "may wait up to 10 min to start (then it is cancelled by its tag and the run is NOT RUN), then holds the plgrid-now slot for about 0 h 50 min; the owner's go is needed (the development rule on #145)"},
		// The baseline's Athena twin (issue #764) holds the slot as row A does: 10 + 48 + 2.
		{"beta-athena-now-llmlab-baseline", "LIVE_OWNER_GO_ATHENA_NOW", "may wait up to 10 min to start (then it is cancelled by its tag and the run is NOT RUN), then holds the plgrid-now slot for about 1 h 00 min; the owner's go is needed (the development rule on #145)"},
		// The accounting row on plgrid-now (issue #145): its start wait of 10, a job of 5 minutes and a minute for the end, 16
		// minutes, rounded up to ten: 20.
		{"gpu-accounting-athena-now", "LIVE_OWNER_GO_ATHENA_NOW", "may wait up to 10 min to start (then it is cancelled by its tag and the run is NOT RUN), then holds the plgrid-now slot for about 0 h 20 min; the owner's go is needed (the development rule on #145)"},
	}
	for _, c := range rows {
		for _, stale := range []struct{ name, value string }{{"missing", ""}, {"yesterday's", "(the world's yesterday)"}, {"1", "1"}, {"yes", "yes"}} {
			t.Run(c.row+"/"+stale.name, func(t *testing.T) {
				w := newAlphaWorld(t)
				today, yesterday := w.day, w.dayPlus(-1)
				stale := stale
				if stale.name == "yesterday's" {
					stale.value = yesterday
				}
				w.alphaSettings(func(m map[string]string) {
					if stale.value == "" {
						delete(m, c.setting)
					} else {
						m[c.setting] = stale.value
					}
				})
				res := w.run(nil, "--run", c.row, "--yes")
				if res.code != 3 {
					t.Fatalf("exit %d, want 3:\n%s", res.code, res.out)
				}
				w.contains(res, c.row+": "+c.hold, "setting "+c.setting+" must hold today's UTC date ("+today+")")
				if w.stateFile("go-argv") != "" || w.stateFile("sbatch-argv") != "" || w.stateFile("cancelled") != "" {
					t.Errorf("a refused run built, estimated or cancelled something: %s %s", w.stateFile("go-argv"), w.stateFile("sbatch-argv"))
				}
			})
		}
		t.Run(c.row+"/today's date", func(t *testing.T) {
			w := newAlphaWorld(t)
			// Without --yes it prints the hold before the estimate, and runs nothing.
			res := w.run(nil, "--run", c.row)
			if res.code != 4 {
				t.Fatalf("exit %d, want 4:\n%s", res.code, res.out)
			}
			w.contains(res, c.row+": "+c.hold, "queue estimate")
			if strings.Index(res.out, "the owner's go is needed") > strings.Index(res.out, "queue estimate") {
				t.Errorf("the hold is stated after the estimate:\n%s", res.out)
			}
			w.noSubmit()
		})
	}
	// The pend the note states is the one the run will apply: with a wait asked for, the note says that wait, exactly
	// (PR 230, N2): a part of a minute is not rounded down to none.
	for _, c := range []struct{ setting, wantWait string }{
		{"600", "10 min"}, {"3600", "60 min"}, {"59", "59 s"}, {"90", "1 min 30 s"}, {"119", "1 min 59 s"},
	} {
		t.Run("the note follows the wait asked for/"+c.setting, func(t *testing.T) {
			w := newAlphaWorld(t)
			res := w.run([]string{"LIVE_PENDING_MAX_SECONDS=" + c.setting}, "--run", "alpha-helios-nooverlap")
			if res.code != 4 {
				t.Fatalf("exit %d, want 4:\n%s", res.code, res.out)
			}
			w.contains(res, "alpha-helios-nooverlap: may pend up to "+c.wantWait+" in the queue (then it is cancelled by its tag and the run is NOT RUN), then holds QOS now's GPU for about 2 h 40 min")
		})
	}
	// The other rows hold no slot for hours: no go, and no note.
	for _, row := range []string{"alpha-athena-handover", "tunnel-hour-athena", "gpu-accounting-helios", "gpu-accounting-athena"} {
		t.Run(row+"/needs none", func(t *testing.T) {
			w := newAlphaWorld(t)
			w.alphaSettings(func(m map[string]string) { delete(m, "LIVE_OWNER_GO_HELIOS_NOW") })
			res := w.run(nil, "--run", row)
			if res.code != 4 {
				t.Fatalf("exit %d, want 4:\n%s", res.code, res.out)
			}
			if strings.Contains(res.out, "owner's go") {
				t.Errorf("a note about the owner's go on a row that holds no slot for hours:\n%s", res.out)
			}
		})
	}
}

// The script's hold and the package's are one fact each, and so are the owner's go each row needs and its setting
// (Row.OwnerGo): the rows that hold QOS now's GPU for hours, and the plgrid-now deployment rows (issue #376, Q6), which
// hold the slot for up to the hour, so that a length alone could not tell them from reach-athena's 13 minutes.
func TestTheScriptsSlotHoldIsThePackagesRoundedUp(t *testing.T) {
	b, err := os.ReadFile(scriptPath(t))
	if err != nil {
		t.Fatal(err)
	}
	got, key := map[string]string{}, map[string]string{}
	for _, l := range block(t, string(b), "OWNER GO") {
		f := strings.Split(l, "|")
		if len(f) != 3 {
			t.Fatalf("owner-go row %q has %d fields, want 3", l, len(f))
		}
		got[f[0]], key[f[0]] = f[2], f[1]
	}
	all := slices.Concat(builtRows(), alpha.AccountingRows(), alpha.ReachRows(), alpha.HostDialedRows(), alpha.StageRows())
	for name := range got {
		if _, ok := alpha.RowByName(name); !ok {
			t.Errorf("the owner-go table names %s, which no package row is", name)
		}
	}
	for _, r := range all {
		min, ok := got[r.Name]
		if (r.OwnerGo != "") != ok || (ok && key[r.Name] != r.OwnerGo) {
			t.Errorf("%s: the package's owner's go is %q, the table's %q (in it: %t)", r.Name, r.OwnerGo, key[r.Name], ok)
			continue
		}
		if r.OwnerGo != "" && r.SlotHold <= 0 {
			t.Errorf("%s needs the owner's go and holds no slot", r.Name)
		}
		if ok {
			rounded := int((r.SlotHold + 10*time.Minute - time.Nanosecond) / (10 * time.Minute) * 10)
			if min != fmt.Sprint(rounded) {
				t.Errorf("%s: the script holds %s minutes, the package's %s rounds up to %d", r.Name, min, r.SlotHold, rounded)
			}
		}
	}
}

// The owner's go is read again just before each protected row, not once at the start: an earlier row that runs
// past UTC midnight, or a build that does, leaves the go of another day. The date comes from a file the test
// changes (LIVE_FAKE_DATE_FILE, read each time), so the run crosses midnight between two rows.
func TestTheOwnersGoIsReadAgainBeforeEachProtectedRow(t *testing.T) {
	var tomorrow string // the world's tomorrow, set by withDate, which the subtests read after it
	withDate := func(t *testing.T, extra ...string) (*world, []string) {
		w := newAlphaWorld(t)
		tomorrow = w.dayPlus(1)
		// The date file is the world's own (LIVE_FAKE_DATE_FILE, set by w.env): the stubs change it.
		return w, append([]string{"STUB_NEXT_DATE=" + tomorrow}, extra...)
	}
	t.Run("the control: the date stays", func(t *testing.T) {
		w, env := withDate(t)
		res := w.run(env, "--run", "alpha-athena-handover", "tunnel-hour-helios", "--yes")
		if res.code != 0 || strings.Count(w.stateFile("events"), "testbin ") != 2 {
			t.Fatalf("exit %d, test runs %d, want 0 and 2:\n%s", res.code, strings.Count(w.stateFile("events"), "testbin "), res.out)
		}
	})
	t.Run("between two rows", func(t *testing.T) {
		w, env := withDate(t, "STUB_ALPHA_MODE=midnight")
		res := w.run(env, "--run", "alpha-athena-handover", "tunnel-hour-helios", "--yes")
		if res.code != 3 {
			t.Fatalf("exit %d, want 3:\n%s", res.code, res.out)
		}
		w.contains(res, "alpha-athena-handover: PASS", "setting LIVE_OWNER_GO_HELIOS_NOW must hold today's UTC date ("+tomorrow+")")
		if n := strings.Count(w.stateFile("events"), "testbin "); n != 1 {
			t.Errorf("%d test runs, want only the first row's", n)
		}
		// The refused row built nothing: only the first row's two go calls.
		if g := lines(w.stateFile("go-argv")); len(g) != 2 {
			t.Errorf("go was called %d times, want the first row's 2: %v", len(g), g)
		}
	})
	t.Run("during the row's own builds", func(t *testing.T) {
		w, env := withDate(t, "STUB_ROLL_AT_BUILD=1")
		res := w.run(env, "--run", "alpha-helios-nooverlap", "--yes")
		if res.code != 3 {
			t.Fatalf("exit %d, want 3:\n%s", res.code, res.out)
		}
		w.contains(res, "setting LIVE_OWNER_GO_HELIOS_NOW must hold today's UTC date ("+tomorrow+")")
		if strings.Contains(w.stateFile("events"), "testbin ") {
			t.Errorf("the test binary ran with yesterday's go")
		}
		// Built, estimated, but nothing submitted and nothing cancelled.
		if argv := lines(w.stateFile("sbatch-argv")); len(argv) != 1 || !strings.Contains(argv[0], "--test-only") {
			t.Errorf("sbatch calls %v, want only the estimate", argv)
		}
	})
}

// The script's most jobs and the package's are one fact each.
func TestTheScriptsMostJobsAreThePackagesRows(t *testing.T) {
	b, err := os.ReadFile(scriptPath(t))
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, l := range block(t, string(b), "MOST JOBS") {
		f := strings.Split(l, "|")
		if len(f) != 2 {
			t.Fatalf("most-jobs row %q has %d fields, want 2", l, len(f))
		}
		got[f[0]] = f[1]
	}
	for _, r := range append(builtRows(), alpha.AccountingRows()...) {
		if got[r.Name] != fmt.Sprint(r.MostJobs) {
			t.Errorf("%s: the script allows %q jobs at once, the package's row %d", r.Name, got[r.Name], r.MostJobs)
		}
	}
}

// The tunnel rows' lease is the owner's choice, given with the go: LIVE_TUNNEL_LEASE_MINUTES, 106 (the lead an
// Instance needs plus a minute) to 240. The shape, the hold note, the timeout and the test's environment follow
// it. The expected values are by hand: 106 minutes is 01:46:00, a hold of 1 h 50 min once rounded up to ten
// minutes, and a timeout of 106 + 38 + the 30 minutes of the queue wait on QOS now (issue #222) + 1 = 175; the default
// 137 minutes is 02:17:00, 2 h 20 min and 137 + 38 + 30 + 1 = 206; the longest, 240 + 38 + 30 + 1 = 309.
func TestTheTunnelLeaseIsTheOwnersChoice(t *testing.T) {
	for _, c := range []struct {
		name, setting, limit, hold, timeout, env string
	}{
		{"the default", "", "02:17:00", "2 h 20 min", "206m", "HPCBURST_ALPHA_LEASE_MINUTES=137"},
		{"the short lease", "106", "01:46:00", "1 h 50 min", "175m", "HPCBURST_ALPHA_LEASE_MINUTES=106"},
		{"the longest", "240", "04:00:00", "4 h 00 min", "309m", "HPCBURST_ALPHA_LEASE_MINUTES=240"},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newAlphaWorld(t)
			w.alphaSettings(func(m map[string]string) {
				if c.setting != "" {
					m["LIVE_TUNNEL_LEASE_MINUTES"] = c.setting
				}
			})
			res := w.run(nil, "--run", "tunnel-hour-helios")
			if res.code != 4 {
				t.Fatalf("exit %d, want 4:\n%s", res.code, res.out)
			}
			w.contains(res, "time limit "+c.limit, "holds QOS now's GPU for about "+c.hold+"; the owner's go is needed (the development rule on #145)")
			res = w.run(nil, "--run", "tunnel-hour-helios", "--yes")
			if res.code != 0 {
				t.Fatalf("exit %d:\n%s", res.code, res.out)
			}
			if env := w.stateFile("test-env-TestTunnelHour"); !strings.Contains(env, c.env) {
				t.Errorf("the test did not get %s:\n%s", c.env, env)
			}
			if args := w.stateFile("test-args-TestTunnelHour"); !strings.Contains(args, "-test.timeout "+strings.TrimSuffix(c.timeout, "m")+"m") {
				t.Errorf("the test ran with %q, want -test.timeout %s", args, c.timeout)
			}
		})
	}
	t.Run("a refusal quotes the hold the lease gives", func(t *testing.T) {
		w := newAlphaWorld(t)
		w.alphaSettings(func(m map[string]string) {
			m["LIVE_TUNNEL_LEASE_MINUTES"] = "106"
			delete(m, "LIVE_OWNER_GO_HELIOS_NOW")
		})
		res := w.run(nil, "--run", "tunnel-hour-helios", "--yes")
		if res.code != 3 {
			t.Fatalf("exit %d, want 3:\n%s", res.code, res.out)
		}
		w.contains(res, "holds QOS now's GPU for about 1 h 50 min")
	})
	for _, v := range []string{"105", "241", "abc", "1h46", "106.5", "-106"} {
		t.Run("refused: "+v, func(t *testing.T) {
			w := newAlphaWorld(t)
			w.alphaSettings(func(m map[string]string) { m["LIVE_TUNNEL_LEASE_MINUTES"] = v })
			res := w.run(nil, "--run", "tunnel-hour-athena", "--yes")
			if res.code != 3 {
				t.Fatalf("exit %d, want 3:\n%s", res.code, res.out)
			}
			w.contains(res, "LIVE_TUNNEL_LEASE_MINUTES must be whole minutes from 106 to 240")
			if w.stateFile("go-argv") != "" || w.stateFile("sbatch-argv") != "" {
				t.Errorf("a refused run built or called the cluster")
			}
		})
	}
	t.Run("the other rows ignore it", func(t *testing.T) {
		w := newAlphaWorld(t)
		w.alphaSettings(func(m map[string]string) { m["LIVE_TUNNEL_LEASE_MINUTES"] = "abc" })
		res := w.run([]string{"HPCBURST_ALPHA_LEASE_MINUTES=999"}, "--run", "alpha-athena-handover", "--yes")
		if res.code != 0 {
			t.Fatalf("exit %d:\n%s", res.code, res.out)
		}
		if env := w.stateFile("test-env-TestAlphaAthenaHandover"); strings.Contains(env, "LEASE_MINUTES") {
			t.Errorf("a lease reached a row that takes none:\n%s", env)
		}
	})
}

// The script's bounds for the lease are the package's.
func TestTheScriptsLeaseBoundsArethePackagesBounds(t *testing.T) {
	b, err := os.ReadFile(scriptPath(t))
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]time.Duration{"TUNNEL_LEASE_MIN": alpha.MinLease(), "TUNNEL_LEASE_MAX": alpha.MaxTunnelLease} {
		m := regexp.MustCompile(`(?m)^` + name + `=(\d+)$`).FindSubmatch(b)
		if m == nil {
			t.Fatalf("the script has no %s", name)
		}
		if got := string(m[1]); got != fmt.Sprint(int(want/time.Minute)) {
			t.Errorf("%s = %s minutes, the package's bound is %d", name, got, int(want/time.Minute))
		}
	}
}

// sha256Hex is the SHA-256 of s, lowercase hex.
func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}
