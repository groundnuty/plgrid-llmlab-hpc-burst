#!/usr/bin/env bash
# One entry point for the live-only tests: the tests that run against a real
# system and never in CI (issue #163; HBEP-15, Upgrading a pinned dependency,
# "Live re-run after merge").
#
#   hack/live-checks.sh --list
#   hack/live-checks.sh --plan <base>..<head>        which live tests cover what the range changed; runs nothing
#   hack/live-checks.sh --run <name>... [--yes]      runs only the named tests
#   hack/live-checks.sh --build-prebuilt <row> <dir> builds an alpha row's binaries into <dir>, for a run on another host
#                                                    (hack/build-alpha-prebuilt.sh; LIVE_ALPHA_PREBUILT below)
#
# --plan maps the range's changed files to the code each live test runs, read from
# the two ends of the range (copies of their trees, not the current checkout): the
# packages the test's package imports (go list -deps -test, in the host build and,
# for the real-engine run, the linux/arm64 build), the files they embed wherever
# those sit, and the inputs the table names. A test file counts only for its own
# package. A discovery that fails, or lists nothing, fails the plan (exit 2): it
# never reads as "no live test covers this range".
#
# --run gates each test by its environment, set from the settings file (below),
# and reads every credential from its own mode-600 file. A cluster test first
# prints what it would use and the queue estimate (sbatch --test-only), then
# runs only with --yes. A skipped test is a failure, not a pass.
#
# rehearsal-part3 (issue #193) is a local row that runs the one-host rehearsal: the real hpcburst stack over a
# fake Slurm on this host, no cluster and no --yes. It runs only through hack/rehearsal.sh, never the test binary on
# its own: that script puts everything the test starts in a systemd scope and kills the scope however the run ends,
# and a test run any other way would leave the stack's processes behind when its own clean-up is skipped (a
# timeout panic, a signal). The builds come first, under the build lock, into a directory of the row's own; the
# run itself takes no lock (REHEARSAL_PREBUILT=1). It needs LIVE_BIN_DIR, and lasts up to 35 minutes: the
# test's -test.timeout of 30 minutes, then the scope's teardown. An interrupt waits for that teardown.
#
# A prebuilt set lets an alpha row run on a host with no room for its builds (the rows that prepare_alpha builds for: alpha-*, beta-* and
# tunnel-hour-* that run the stack). --build-prebuilt, on a host of this one's kind (the same OS, architecture and C library, since the host
# binaries and the test binary run here), in a clean checkout, builds what the row's run would build here (alpha_build, the one build of both)
# with the pinned Go (go.mod's go line, pinned in hack/go-pins.txt, on linux/amd64; any other is refused), into a new directory, and writes its
# MANIFEST last: the commit, the row, the Go that built it and the sha256 of every file (the format is at check_prebuilt). Copy the directory
# here with its modes (tar, or rsync -a), onto LIVE_OUT_DIR's file system so that it is linked, not copied, and name it in LIVE_ALPHA_PREBUILT:
# the row then builds nothing, and runs from the set only if its MANIFEST names this checkout's HEAD, in a clean checkout, this row and the
# pinned Go, and the set's files are exactly the ones listed, each with its sha256. Anything else FAILs the row before the run lock, so before
# anything is submitted. The output names the set's commit.
#
# alpha-sano-model-attach (issue #735; the owner's direction of 16 Dec 2026) is a local row of a different kind: the model rows' checks, the same code
# (internal/modelcheck, which internal/alpha's sanomodel_attach.go wraps), run against a deployment that a persistent service stack already serves on Sano, read-only. It has no job of its own and
# starts nothing: no estimate, no --yes, no cluster call, no agent build, no stack, no run lock, and no job tag, so nothing of it ever reaches the cleanup or
# a cancel. The service is a live study deployment, and nothing may create, change, restart or delete anything of it: writes are impossible by the
# ServiceAccount of the kubeconfig (server-side), and the test's world holds a Reader of its API and an HTTP client for its front and can do no more
# (internal/modelcheck, TestAttachFilesCannotWrite checks the code, best-effort). It runs alone: naming it with another row is a
# usage error (exit 2). Its test gets the settings below as HPCBURST_ATTACH_* variables (paths, never the key or the kubeconfig's text), the commit this
# script ran from (HPCBURST_ATTACH_CHECK_COMMIT, with HPCBURST_ATTACH_CHECK_DIRTY=1 when a tracked file differs from it), and a record directory of its
# own, which holds posts.md and record.json; the text to post says that it is an attach-mode run, and what it did not read. Its timeout is its own
# (ATTACH_TIMEOUT_MIN below): five requests, each bounded, the read of the checkpoint's template files and the API reads, over the package's worst case.
#
# Exit codes: 0 all passed; 1 a test failed, skipped, left a job behind or
# timed out; 2 usage error, an unreadable range or a table of this script
# that loads no rows; 3 refused, NOT RUN or INVALID (a
# setting is missing, a file is not mode 600, the one-job slot is in use; or a
# job that never started within its bound was cancelled by its tag, on any row: not a failure, try again later; or
# the scheduler rejected the row's shape in the dry-run estimate, with or without --yes; or the bulk row's run had no
# saturation witness, below); 4 a cluster test was not run because --yes was not given; 5 FINDING, the bulk row's run
# that measured, failed nothing and held its saturation witness, but whose bulk path's gap p99 was 30 ms or less below
# the control's (below): not a pass, so no caller reads it as one, and not a failure.
#
# NOT RUN (one protocol for every cluster row; the science agent's ruling of 8 Nov 2026, #272): a job that never
# started within its bound ends the row as NOT RUN, exit 3, whichever bound ran out and whether the row has a
# one-job slot or not. A FAIL means the property the row tests was absent, and a queue wait tests nothing. The
# bounds, and the sentence that names each:
#   - a start wait: a row whose cluster-table line has one (its last, optional column, in minutes) tells its test the
#     bound in HPCBURST_CONF_START_WAIT; a job not started that long after its acceptance
#     ("a job did not start within N min of its acceptance");
#   - the wait in the queue (HPCBURST_ALPHA_PENDING_MAX_SECONDS, HPCBURST_CONF_PENDING_MAX_SECONDS and, for
#     real-engine, the script's own poll): 2 h on a row with no slot, 30 min on a row in a one-job slot (issue #222), or
#     LIVE_PENDING_MAX_SECONDS when set ("a job was still pending after T in the queue"). A row with a start wait
#     has the start wait as its first clock and takes no other;
#   - a tunnel row's deployment end: its deployment is created ending at the earliest drain start its one job can
#     have (the time limit less the drain window after its creation), so that the controller plans the job no
#     replacement (the science agent's ruling on PR 255). Its first clock is therefore also at most a minute before
#     that end, whatever LIVE_PENDING_MAX_SECONDS allows ("a job was still pending a minute before its deployment's
#     first end"; docs/alpha-runbook.md gives each lease's cap);
#   - a two-job row's second job, once its first has run: by the first's drain start on the handover, and within the wait in
#     the queue of the first's lease end on no-overlap ("the first job ran and the second never started ..."). A failure of
#     the part of the run that did happen still wins: that row fails.
# Row A on plgrid-now (alpha-athena-now-serve, issue #376) has one NOT RUN of a run that did start, after its test has judged the
# rest of the run, whose failure wins: a warm start its agent's own log did not show (the ruling 1(b)). Its marker names it in fixed
# words, which judge prints; its text to post is written too, saying NOT RUN with the reason. Its start wait runs from the
# deployment's creation. It sends no requeue: the plugin submits --no-requeue, so a user's requeue is refused by design, and the
# refusal that was a NOT RUN until 13 Nov 2026 is gone with the step (#503).
# The router row on plgrid-now (beta-athena-now-router, issue #521; beta's tracker is #522) has one: the compute node's glibc is older
# than the 2.30 Envoy needs, read on the node or from the agent's own log of a refused start. Its marker names the version alone, which
# judge prints; the run sent no request, and its jobs were cancelled by their tags. The router row on Helios's GH200
# (beta-helios-now-router, issue #566) has the same, and posts the version too: its text to post is written, and judge says so.
# The bulk row on plgrid-now (beta-athena-now-bulk, issue #521) has a verdict of its own by the same protocol, INVALID (the science agent's ruling on
# #521): its run was judged, recorded and posted, nothing failed, and it has no saturation witness (the control's 64 MiB counted with its time and
# rate while its token streams ran across the whole transfer), so its reading measures nothing. It is no NOT RUN: its job started, ran and spent the
# slot, and the run was put to the test, where a NOT RUN's job never started or its row was never put to the test. Its marker names it in fixed
# words, held to that row alone; judge prints "<row>: INVALID (not a NOT RUN: ...)", apart from PASS, FAIL and NOT RUN, and the row exits 3 like a
# NOT RUN: not a failure, not a pass, run it again. Its text to post says why. A failure of any other check wins: the row is a FAIL. The row runs
# through its test shim (issue #521, option (A)), which the script builds for it alone (build_test_shims), in host-dialed mode alone.
# The bulk row has a fourth verdict, FINDING (#584; the science agent's rulings of 15 Nov 2026): a run that measured, failed nothing and held its
# saturation witness, but whose bulk path's gap p99 was 30 ms or less below the control's, so the layout doesn't protect the streams on this path
# and HBEP-6's beta criterion is not met. Its test passes beside a marker of its own, finding.txt in fixed words, held to that row alone; judge
# prints "<row>: FINDING (...)", apart from PASS, FAIL, NOT RUN and INVALID, and the row exits 5: a PASS would record the criterion met. A
# failure of any other check wins, and so does INVALID. Several rows' codes combine as worse() says: 1 over 5 over 3 over 4 over 2 over 0.
# The keeper row on plgrid-now (beta-athena-now-keeper, issue #521) has one: the deployment's max-model-len does not hold a stream long enough to span
# a controller restart's outcome at the engine's measured rate. Its marker names the rate and the context, numbers only, which judge prints; the run
# killed no controller, and its jobs were cancelled by their tags. The row runs in host-dialed mode alone. It has a second, of a run that did start
# (the science agent's ruling (b) on #543): nothing failed, but the stream did not outlast the keeper's outcome by the 30 s margin, so the run cannot
# show a stream crossing the handover. Its marker names the times from when the stream was opened (its request's start), durations only, which judge prints; the controller
# was killed, the run's other checks passed, and its text to post says NOT RUN with the times.
# Row B on plgrid-now (alpha-athena-now-nooverlap, issue #376) has two of its own, judged the same way: a job that is not the
# run's held the one-job slot between its two jobs (the owner's own work, which the run never touches; Q7), and either job's
# warm start its agent's own log did not show. Its first job's start wait runs from the deployment's creation, its second's
# from its Allocation's creation, after the first has left the slot ("the first job ran and the second never started within
# its start wait ...").
# The three rows that open a stream across a drain start (alpha-athena-handover, alpha-helios-nooverlap and
# alpha-athena-now-nooverlap; #447) have one more NOT RUN, of a run that did start: after the rate stream, the lead of the stream
# (a third of the deadline, or less when the deployment's max-model-len cannot hold a stream of two leads at the measured rate) is
# under 30 s, so no stream long enough to tell a cut from an end can cross the drain start, and a row that ran on one would be a
# weaker pass. The run opens no stream and its jobs are cancelled by their tags; its marker says the rate and the context
# ("... long enough to tell a cut from an end ..."), which judge prints.
# The tunnel rows (tunnel-hour-helios and tunnel-hour-athena; #451) have one of the same kind: their long stream is as long as the
# context allows at the rate measured before the hour, capped at 4 min 30 s, and when what fits is under 2 minutes the row opens no
# hour, is NOT RUN, and its marker says the rate and the context ("... does not hold a long stream ..."), which judge prints.
# NOT RUN means the job affirmatively never started (review of PR 284): a read at the bound must show it waiting. A job
# that started, a job a read does not list, and a read that fails are failures that name what they found, exit 1. That read
# is not the last word: a job can start between it and the cancel, so every row reads the job's history once it is cancelled.
# real-engine does too (#297): after the cleanup has cancelled its job it asks sacct --json, and only the form of the real GH200
# reply for a job never started (a bare 4294967294 start, state CANCELLED, one plain record, restart count 0) is NOT RUN; a start time
# is a FAIL that names it, and a history it cannot read is a FAIL that says so. python3 decodes the reply: the host needs it, and
# prepare_real_engine fails the row before it builds or submits anything when it is missing (LIVE_PYTHON names another interpreter).
# A test that finds a job still not started at the bound cancels what it submitted by the tags it wrote down,
# writes the line it wants to report to not-run.txt in its record directory, and SKIPS at the top level (t.Skip).
# Nothing else: it fails nothing and exits 0. The script reads that, and only that, as NOT RUN (not_run_verdict):
# a cluster row, exactly one top-level skip, no failure, no subtest skipped, exit status 0, and the marker a regular
# file in this run's own record directory. It then runs the same cleanup as for any run, prints "<row>: NOT RUN (...)"
# apart from PASS and FAIL, and exits 3 (below a failure, above a pass), like a busy one-job slot: the run could not
# be done now, try again later. Every other skip stays a failure, and so does a NOT RUN whose cleanup leaves a job
# behind (exit 1). A new row opts in by having its test follow the protocol; no row-specific code is needed, and
# hack/livechecks runs every row of the cluster table through it.
#
# The rule for the one-job slots (the science agent, 2 Nov 2026, #222): a row in a one-job slot (the cluster table's
# slot column), on either cluster, must have a start wait of 10 min or less or a wait in the queue of 30 min or less
# (pending_max), and it passes the slot guard (check_slot) before it runs. real-engine, which runs no test of ours to
# skip, has the 30 min as its wait in the queue too: the cleanup cancels the job by its tag, its history is read
# (settle_real_engine_not_run), nothing is posted, and the exit is 3 if the job never started. hack/livechecks reads the table and fails, naming the row, for a slot row that has neither bound, so a
# new row cannot miss it.
#
# The settings file is named by HPCBURST_LIVE_SETTINGS: KEY=VALUE lines, mode
# 600, owned by you. Keys (none is ever printed):
#   LIVE_OUT_DIR                 absolute path of a private directory for logs and records (always)
#   LIVE_LOCK_DIR                absolute path of the directory with the hosts' lock files (cluster tests)
#   LIVE_BUILD_LOCK              optional absolute path of the shared build lock; builds, never test runs, take it
#   LIVE_ALPHA_PREBUILT          optional absolute path of a prebuilt set (--build-prebuilt) for the one alpha row run with it, which then
#                                builds nothing (above). Set, the script refuses (exit 3) a run of more than one row, or of a row that
#                                takes no set; a set that does not match this checkout and row FAILs the row before anything is submitted
#   LIVE_LLMLAB_CREDENTIALS      absolute path of the managed credentials file, mode 600 (llmlab-smoke, llmlab-min-tokens, and the
#                                baseline rows beta-sano-llmlab-baseline and beta-athena-now-llmlab-baseline, whose managed Provider reads it)
#   LIVE_STUDYLOAD_BIN           absolute path of #768's load generator binary (hack/studyload), an executable file, for the baseline row
#                                (issue #764): the row runs it with a mode-600 config and key file in its record directory and imports none of it
#   LIVE_STUDYLOAD_OMIT_MIN_TOKENS  optional, 1 or 0: the min_tokens probe's verdict (llmlab-min-tokens). 1 leaves min_tokens out of every
#                                request of the baseline row, on every route. The row's P0 is INVALID when LLMLab does not honour it and this is 0
#   LIVE_BASELINE_PHASES         optional JSON object from a phase's name (P1, P1-long, P2, P3) to the fields it replaces (sessions, turns,
#                                contextTokens, turnTokens, outputTokens, thinkTime, startStagger, bound): the baseline row's phases are config
#   LIVE_LLMLAB_MODEL            optional model override (llmlab-smoke, llmlab-min-tokens)
#   LIVE_CONF_CREDENTIALS_HELIOS, LIVE_CONF_CREDENTIALS_ATHENA, LIVE_CONF_CREDENTIALS_SANO
#                                the ssh credentials files of the conformance runs, mode 600
#   ACCOUNT_HELIOS_CPU, ACCOUNT_HELIOS_GH200, ACCOUNT_ATHENA_A100, ACCOUNT_SANO_GPU
#                                the grant account of each job kind
#   LIVE_SANO_STAGING_DIR        the Sano rows' (alpha-sano-*, beta-sano-*, issue #735) Provider's own spec.stagingDir: an absolute path on Sano's
#                                shared file system, in a directory of its own (the profile has none: a cluster path carries a user
#                                name). Account data, never printed or posted. The stage row stages into it and keeps it; the serve
#                                and handover rows read it warm
#   The attach row (alpha-sano-model-attach, issue #735) reads, and no other row does:
#   LIVE_ATTACH_FRONT            the service front's client URL: http or https, a host and a port, no path or credentials
#   LIVE_ATTACH_KEY_FILE         the front's client key, a file of mode 600 (never printed; the test sends it as the bearer of each request)
#   LIVE_ATTACH_KUBECONFIG       a kubeconfig of the service stack's API, a file of mode 600, of a ServiceAccount limited to reads (get on ModelDeployments;
#                                get and list on Instances and apps/v1 ControllerRevisions); one that runs a program for its credentials is refused
#   LIVE_ATTACH_DEPLOYMENT       <namespace>/<name> of the ModelDeployment to check
#   LIVE_ATTACH_IMAGE_CHECK      1 to run the image check (a deployment that takes images), 0 not to
#   LIVE_ATTACH_SERVICE_COMMIT   the commit the service runs from: 7 to 40 lowercase hex characters, posted as given
#   LIVE_ATTACH_HUB_TOKEN_FILE   optional: a file of mode 600 that holds the Hub token, for a gated checkpoint. The row recomputes the deployment ID from the deployment's
#                                current spec, and reads the checkpoint's chat-template files from the Hub when the spec has no template of its own (hpcburst check does the
#                                same with --hub-token-file); unset reads anonymously
#   The alpha rows (issue #194; docs/alpha-runbook.md) also read, for the rows that run the stack
#   (alpha-*, tunnel-hour-*):
#   LIVE_DIALHOME_MODE           direct, ssh or host-dialed: how the jobs and the host reach each other (HBEP-6); the reach
#                                rows read it too, and are NOT RUN (exit 3) in host-dialed mode (issue #305)
#   LIVE_DIALHOME_ADDR           host:port of the dial-home route, as the compute nodes see it; direct and ssh need it,
#                                host-dialed has none because the host dials the jobs, and refuses one that is set
#   LIVE_DIALHOME_KEY            ssh mode only: the restricted dial-home key file, mode 600
#   LIVE_DIALHOME_LISTEN         direct mode: host:port of the front's dial-home listener on this host, where the
#                                owner's route arrives; a direct run without it fails at its first step, naming it
#   LIVE_BIN_DIR                 absolute path of the directory with k3s-1.36.5/ and the pinned frp (frps, frpc at its top
#                                level, as hack/fetch-frp.sh lays them); read by the rows that run the stack and by
#                                rehearsal-part3. Every one of those rows checks its layout first (exit 3, naming the setting,
#                                never the value), before the slot is read and before anything is built (issue #444)
#   LIVE_TUNNEL_LEASE_MINUTES    optional, the tunnel rows' lease in minutes, 106 to 240 (default 137, the shape below): the owner's
#                                choice when giving the go; the shape, the hold note and the test follow it
#   LIVE_OWNER_GO_HELIOS_NOW     today's UTC date (YYYY-MM-DD), once the owner has said yes to the run: the rows that hold
#                                QOS now's GPU for hours (alpha-helios-nooverlap, tunnel-hour-helios, beta-helios-now-router) refuse without it
#   LIVE_OWNER_GO_ATHENA_NOW     the same for the deployment rows on Athena's one-job partition plgrid-now under
#                                profiles/athena-now.yaml (alpha-athena-now-serve, alpha-athena-now-stage,
#                                alpha-athena-now-stage-qwen3-vl, beta-athena-now-llmlab-baseline,
#                                alpha-athena-now-nooverlap and gpu-accounting-athena-now; issue #376, Q6, citing the
#                                owner's decision of 11 Nov 2026 on #145): today's UTC date, checked as LIVE_OWNER_GO_HELIOS_NOW is. The code
#                                agent's go posted on #145 with its UTC start and end, before each run, is the operator's to
#                                post, not this script's to check
#   LIVE_FRONT_HOST_LABEL        where the front ran, in three parts (issue #224): a ROLE from a fixed list (the FRONT ROLES
#                                table below), a comma and a space, a POSITION that is exactly inside or outside Cyfronet
#                                (or Cyfronet's network), and an optional NOTE in parentheses. The text to post of every row
#                                that writes one (the alpha rows, tunnel-hour-*, gpu-accounting-*) names it, because the host
#                                that runs the front decides the path to the login nodes, and so the timings. The note holds
#                                words of letters and numbers with a unit (3.4 ms, 40 MB/s) and , ; ' - only: no word with a
#                                digit in it, no dotted name or address, no colon. At most 120 bytes. A row that needs it
#                                refuses (exit 3) without a valid one. Example: the development host, outside Cyfronet
#                                (3.4 ms to the Helios login, behind a gateway)
#   The reach rows (issue #225) confirm that a compute node reaches the gateway's forwarded port, in direct and ssh modes only;
#   in host-dialed mode the host dials the jobs and they are NOT RUN, exit 3, before anything is built or asked of a cluster
#   (issue #305: the reach-host-dialed rows are that mode's check, and need neither these settings nor LIVE_DIALHOME_MODE):
#   LIVE_PROBE_HOST, LIVE_PROBE_PORT   the forwarded port as the compute nodes see it; private, read only by the reach rows,
#                                and never printed, shown on the screen or posted (the host a name or an address, the port 1 to 65535)
#   LIVE_PROBE_LABEL             the only name of that port in public output (the text to post); letters, digits, dots,
#                                underscores and hyphens, and it must not hold the host or the port
# Cluster calls go through the ssh aliases helios and athena, one at a time per
# host under <LIVE_LOCK_DIR>/<host>.lock. The aliases' ssh configuration is yours.
#
# What reaches the screen is statuses, counts and fixed labels: never a key, a URL, a job ID, a host, an
# account, a private path or the name of a failed subtest. A tool's own diagnostics, every remote reply and
# every test log go to files in LIVE_OUT_DIR. Those files are raw (a test's log can hold anything the test
# printed): the screen is clean, they are not, and they are mode 600 in a mode-700 tree.
#
# Development rule for the one-job slots (QOS now on Helios, plgrid-now on
# Athena; owner, 1 Nov 2026, issue #145): the script refuses to queue behind a
# job that already holds the slot, runs one live run per host at a time with
# the shortest time limit the test allows, builds before it takes the slot, and
# on any exit (a failure or a signal included) cancels what this run owns, and
# only that: the real-engine job by its ID (its name is written down before the
# submit, so a lost reply is found by it), a conformance run's jobs by the tags
# its test wrote down before submitting (job-tags.txt). A job that merely
# appeared in the same partition is never touched. It prints each slot use as a
# UTC start, end and duration, to post on the issue the run served.
#
# The table below is the one map from a live test to its package. Add a row
# when a test is added, and a //livecheck: directive on its Test function;
# hack/livechecks fails when a package holds a live test that no row names, when
# a Test function of a live file has no directive, or when a row's -run pattern
# and the functions that name the row disagree.

set -u -o pipefail

SELF=${BASH_SOURCE[0]}
ROOT=$(cd "$(dirname "$SELF")/.." && pwd -P)

# name | kind | package | test | gate variables | non-Go inputs | build contexts | status
# Inputs are files, directories or globs of the repository that the test reads without importing them.
# Build contexts are the ones whose dependency closure the test runs: host, and linux-arm64 for the binaries
# the real-engine job runs on the cluster. hack/livechecks checks this table against the tree: every test
# function of a live file carries a //livecheck: directive that names its rows (or says none and why), and
# every row's test pattern matches exactly the functions that name it.
# A pending row is planned and not built: --list names it, and --run refuses it (exit 2). rehearsal is one. The deployment
# rows on plgrid-now under profiles/athena-now.yaml are #376's: row A, alpha-athena-now-serve, its pre-staging row, and row B,
# alpha-athena-now-nooverlap, the one-slot no-overlap handover (docs/alpha-runbook.md, The plgrid-now rows). The helios rows
# are beta's since 11 Nov 2026 (#386): ready and runnable by name, in every table below, and in no alias.
live_table() {
  cat <<'TABLE'
# BEGIN LIVE TESTS
llmlab-smoke|local|internal/front|^TestLLMLabThroughTheFront$|HPCBURST_LLMLAB_CREDENTIALS|-|host|ready
llmlab-min-tokens|local|internal/front|^TestLLMLabMinTokens$|HPCBURST_LLMLAB_CREDENTIALS|-|host|ready
hub-golden|local|pkg/hubfiles|^TestGoldenHub$|HPCBURST_TEST_HUB|spikes/s7/checkpoints.env,spikes/s7/results/run1/hub,spikes/s7/results/run1/hash-*.jsonl|host|ready
rehearsal-part3|local|internal/rehearsal/scenario|^TestRehearsalPart3$|HPCBURST_REHEARSAL|hack/rehearsal.sh,config/crd|host|ready
conformance-helios|cluster|internal/providerctl/conformance|^TestConformance$|HPCBURST_CONFORMANCE|profiles/helios.yaml|host|ready
conformance-helios-gh200|cluster|internal/providerctl/conformance|^TestConformance$|HPCBURST_CONFORMANCE|profiles/helios.yaml|host|ready
conformance-athena|cluster|internal/providerctl/conformance|^TestConformance$|HPCBURST_CONFORMANCE|profiles/athena.yaml|host|ready
real-engine|cluster|cmd/hb-agent|^TestRealEngine$|HB_REAL_ENGINE_PLAN|spikes/s94/job.sh,profiles/helios.yaml|host,linux-arm64|ready
alpha-athena-handover|cluster|internal/alpha|^TestAlphaAthenaHandover$|HPCBURST_ALPHA_ROW|profiles/athena.yaml,examples/provider-athena-a100.yaml|host|ready
alpha-helios-nooverlap|cluster|internal/alpha|^TestAlphaHeliosNoOverlap$|HPCBURST_ALPHA_ROW|profiles/helios.yaml,examples/provider-helios-gh200.yaml|host,linux-arm64|ready
tunnel-hour-helios|cluster|internal/alpha|^TestTunnelHour$|HPCBURST_ALPHA_ROW|profiles/helios.yaml|host,linux-arm64|ready
tunnel-hour-athena|cluster|internal/alpha|^TestTunnelHour$|HPCBURST_ALPHA_ROW|profiles/athena.yaml|host|ready
alpha-athena-now-serve|cluster|internal/alpha|^TestAlphaAthenaNowServe$|HPCBURST_ALPHA_ROW|profiles/athena-now.yaml,examples/modeldeployment-qwen25-instruct.yaml|host|ready
alpha-athena-now-stage|cluster|internal/providerctl/conformance|^TestNowStage$|HPCBURST_CONFORMANCE|profiles/athena-now.yaml,examples/modeldeployment-qwen25-instruct.yaml,hack/build-stage-helper.sh|host|ready
alpha-athena-now-stage-qwen3-vl|cluster|internal/providerctl/conformance|^TestNowStageQwen3VL$|HPCBURST_CONFORMANCE|profiles/athena-now.yaml,examples/modeldeployment-athena-now-qwen3-vl-8b-instruct.yaml,hack/build-stage-helper.sh|host|ready
alpha-sano-stage|cluster|internal/providerctl/conformance|^TestSanoStage$|HPCBURST_CONFORMANCE|profiles/sano.yaml,examples/provider-sano-a100.yaml,examples/modeldeployment-sano-qwen25-7b-instruct.yaml,hack/build-stage-helper.sh|host|ready
alpha-sano-serve|cluster|internal/alpha|^TestAlphaSanoServe$|HPCBURST_ALPHA_ROW|profiles/sano.yaml,examples/provider-sano-a100.yaml,examples/modeldeployment-sano-qwen25-7b-instruct.yaml|host|ready
alpha-sano-model-nanbeige|cluster|internal/alpha|^TestAlphaSanoModelNanbeige$|HPCBURST_ALPHA_ROW|profiles/sano.yaml,examples/provider-sano-a100.yaml,examples/modeldeployment-sano-nanbeige43-3b.yaml|host|ready
alpha-sano-model-inkling|cluster|internal/alpha|^TestAlphaSanoModelInkling$|HPCBURST_ALPHA_ROW|profiles/sano.yaml,examples/provider-sano-a100.yaml,examples/modeldeployment-sano-inkling-2-mini.yaml|host|ready
alpha-sano-operator-commands|cluster|internal/alpha|^TestAlphaSanoOperatorCommands$|HPCBURST_ALPHA_ROW|profiles/sano.yaml,examples/provider-sano-a100.yaml,examples/modeldeployment-sano-nanbeige43-3b.yaml|host|ready
alpha-sano-serving-window|cluster|internal/alpha|^TestAlphaSanoServingWindow$|HPCBURST_ALPHA_ROW|profiles/sano.yaml,examples/provider-sano-a100.yaml,examples/modeldeployment-sano-nanbeige43-3b.yaml|host|ready
alpha-sano-shared-gpu|cluster|internal/alpha|^TestAlphaSanoSharedGPU$|HPCBURST_ALPHA_ROW|profiles/sano.yaml,examples/provider-sano-a100.yaml,examples/modeldeployment-sano-shared-nanbeige-inkling.yaml|host|ready
alpha-sano-model-attach|local|internal/alpha|^TestAlphaSanoModelAttach$|HPCBURST_ATTACH_ROW|-|host|ready
alpha-sano-handover|cluster|internal/alpha|^TestAlphaSanoHandover$|HPCBURST_ALPHA_ROW|profiles/sano.yaml,examples/provider-sano-a100.yaml,examples/modeldeployment-sano-qwen25-7b-instruct.yaml|host|ready
beta-sano-llmlab-baseline|cluster|internal/alpha|^TestBetaSanoLLMLabBaseline$|HPCBURST_ALPHA_ROW|profiles/sano.yaml,profiles/llmlab.yaml,examples/provider-sano-a100.yaml,examples/modeldeployment-sano-qwen3-vl-8b-instruct.yaml,examples/provider-llmlab.yaml,examples/modeldeployment-llmlab.yaml|host|ready
beta-athena-now-llmlab-baseline|cluster|internal/alpha|^TestBetaAthenaNowLLMLabBaseline$|HPCBURST_ALPHA_ROW|profiles/athena-now.yaml,profiles/llmlab.yaml,examples/modeldeployment-athena-now-qwen3-vl-8b-instruct.yaml,examples/provider-llmlab.yaml,examples/modeldeployment-llmlab.yaml|host|ready
gpu-accounting-helios|cluster|internal/providerctl/conformance|^TestGPUAccounting$|HPCBURST_CONFORMANCE|profiles/helios.yaml|host|ready
gpu-accounting-athena|cluster|internal/providerctl/conformance|^TestGPUAccounting$|HPCBURST_CONFORMANCE|profiles/athena.yaml|host|ready
gpu-accounting-athena-now|cluster|internal/providerctl/conformance|^TestGPUAccounting$|HPCBURST_CONFORMANCE|profiles/athena-now.yaml|host|ready
reach-helios|cluster|internal/providerctl/conformance|^TestReach$|HPCBURST_CONFORMANCE|profiles/helios.yaml|host|ready
reach-athena|cluster|internal/providerctl/conformance|^TestReach$|HPCBURST_CONFORMANCE|profiles/athena.yaml|host|ready
reach-host-dialed-helios|cluster|internal/providerctl/conformance|^TestReachHostDialed$|HPCBURST_CONFORMANCE|profiles/helios.yaml|host,linux-arm64|ready
reach-host-dialed-athena|cluster|internal/providerctl/conformance|^TestReachHostDialed$|HPCBURST_CONFORMANCE|profiles/athena.yaml|host|ready
alpha-athena-now-nooverlap|cluster|internal/alpha|^TestAlphaAthenaNowNoOverlap$|HPCBURST_ALPHA_ROW|profiles/athena-now.yaml,examples/modeldeployment-qwen25-instruct.yaml|host|ready
beta-athena-now-router|cluster|internal/alpha|^TestBetaAthenaNowRouter$|HPCBURST_ALPHA_ROW|profiles/athena-now.yaml,examples/modeldeployment-qwen25-instruct.yaml,hack/fetch-envoy.sh|host|ready
beta-athena-now-keeper|cluster|internal/alpha|^TestBetaAthenaNowKeeper$|HPCBURST_ALPHA_ROW|profiles/athena-now.yaml,examples/modeldeployment-qwen25-instruct.yaml|host|ready
beta-athena-now-bulk|cluster|internal/alpha|^TestBetaAthenaNowBulk$|HPCBURST_ALPHA_ROW|profiles/athena-now.yaml,examples/modeldeployment-qwen25-instruct.yaml|host|ready
beta-helios-now-router|cluster|internal/alpha|^TestBetaHeliosNowRouter$|HPCBURST_ALPHA_ROW|profiles/helios.yaml,examples/modeldeployment-qwen25-instruct.yaml,hack/fetch-envoy.sh|host,linux-arm64|ready
rehearsal|cluster|-|-|-|-|-|pending
# END LIVE TESTS
TABLE
}

# What a cluster test asks of the scheduler. name | host | profile | partition |
# qos | slot | account key | GPUs | CPUs | memory | time limit | timeout (min) | extra |
# start wait (min). The last column is optional: a row without it, or with -, has none.
# slot is the token that marks the one-job slot in squeue's QOS or partition column.
# The start wait bounds how long each step's job may wait to start, from its acceptance: past it
# the test cancels its jobs by their tags and the row ends as NOT RUN (exit 3), not as a failure
# (HPCBURST_CONF_START_WAIT, conformance_test.go). A row with a one-job slot and a long queue
# should have one, so that a busy queue does not hold the slot for hours.
# conformance-helios (no slot) has one of 30 min, the 30 minutes its steps always waited and then failed on: a queue
# wait tests nothing, so past it the job is cancelled by its tag and the row is NOT RUN, not a FAIL (the science
# agent's ruling of 8 Nov 2026, #272). Its timeout is below, with every other row's worst case.
# The conformance time limit is the harness's own (allocTimeLimit "5m", conformance_test.go;
# TestConformanceRowsPassTheRequestCheck compares them); the real-engine one is the documented
# run's (spikes/s94/README.md).
# conformance-helios-gh200 runs under QOS now, the only way to a running job there (the normal QOS
# starts one in weeks): the qos reaches the test as HPCBURST_CONF_QOS and the test's Provider.
# Its 1 CPU is the request check's floor (cpusPerTask >= 1, slurm.CheckRequest); its 1Gi is the
# smallest memory recorded as accepted on this partition (S1's hold check, profiles/helios.yaml),
# where the check itself takes any positive amount. The stand-in agent writes nothing to the RAM
# disk that -C memfs gives. The test submits with --constraint=memfs, so the estimate asks for it too.
# reach-helios and reach-athena (issue #225) run one job of the smallest shape the request check accepts (1 GPU, the partition
# demands one; 1 CPU, cpusPerTask >= 1; 1Gi, as on conformance-helios-gh200), which tries a TCP connect to the gateway's forwarded
# port and writes down what answered. Each is under the one-job slot (QOS now on Helios, the partition plgrid-now on Athena, the
# same A100 nodes as plgrid-gpu-a100, so the same network path) with the slot guard and a start wait of 10 min. On Athena the
# scheduler's acceptance of 1 CPU and 1Gi is not recorded (the conformance run used 4 CPUs and 32Gi): the estimate below,
# sbatch --test-only, is the first check, and a rejected shape ends the row as not run (exit 3). The job runs for seconds and
# has its own time limit of 2 min (reachTimeLimit in reach_run_test.go, not the harness's 5 min: a stalled job holds the one-job
# slot that long at most). The Helios row asks for -C memfs, as the Helios profile does for
# every job.
# reach-host-dialed-helios and reach-host-dialed-athena (issue #305) run the real agent in host-dialed mode with no Instance, in one
# job of the reach rows' shape and slots, with a start wait of 10 min and a time limit of 5 min (hostDialedTimeLimit in
# internal/providerctl/conformance; a run that goes well ends in about one); the control-plane host dials the job through the login
# node, two relays as the Provider's controller starts them (HBEP-6, Dial-home modes). Their timeout is the start wait and the
# waits their test adds up to (budget_test.go). They take no probe setting and no dial-home setting: the mode is the row's.
# alpha-athena-now-stage (issue #376, the pre-staging row) runs one job of row A's shape on Athena's plgrid-now under
# profiles/athena-now.yaml, before row A and outside its hour, whose agent build is the stage helper (hack/build-stage-helper.sh):
# it stages the served deployment's sandbox image and checkpoint where the agent stages, the profile's own staging directory,
# which the run keeps, and starts no Instance. Its time limit of 30 min is the cold-start measurement's bound: a staging past
# it is a FAIL that names it. It has the slot guard, a start wait of 10 min and the owner's go of plgrid-now.
# gpu-accounting-helios (issue #194) has the same two guards as conformance-helios-gh200: it starts only when squeue --me shows
# no job in QOS now, and its one job must start within 10 min of its acceptance (else cancelled by its tag, NOT RUN, exit 3). The
# row's other guard, the wait of LIVE_PENDING_MAX_SECONDS, applies to gpu-accounting-athena only, which has no slot.
# gpu-accounting-athena-now (issue #145, the science agent's ruling of 12 Nov 2026) is the same test on Athena's one-job
# partition plgrid-now under profiles/athena-now.yaml, because the A100 queue is days out: a row on plgrid-now counts for
# plgrid-gpu-a100 when it runs one job of one GPU within an hour (PR #373). It has the slot guard (the slot is read before the
# builds and again after them), a start wait of 10 min and the owner's go of plgrid-now, as the other plgrid-now rows have. It
# starts no stack, so it takes no LIVE_BIN_DIR. The bare name gpu-accounting stands for it; gpu-accounting-athena stays, runnable
# by name, for when the A100 queue opens.
# conformance-helios-gh200: it starts only when squeue --me shows no job in QOS now, pending or running, whoever's (exit 3,
# "skipped: the now slot is in use"), and each of its two jobs (step 1, step 3) must start within 10
# min of its acceptance. A run that goes well takes about 25 min: two start waits of 10 min and about 5 min of running.
# conformance-athena, in Athena's one-job slot (the partition plgrid-now), has the same guard, the same start wait and so the
# same timeout (the science agent's rule of 2 Nov 2026: every slot row has a bound; see the header).
#
# Each row's timeout must let its bound fire first, and a slow cleanup fail in the test, with its message: it is at least the
# row's own bounds in this table, every other wait its test has, each to its end, a quarter more for what a scan can miss
# (internal/alpha, BudgetFactorPercent; a timeout that fires late costs only time), and a margin of 3 min for the calls each poll makes
# and the run's own cleanup. The wait in the queue is on top of the column, one for each of a row's jobs (execute_cluster).
# Tests derive that from this table's bounds and the real waits, and fail when a timeout can fire first: internal/providerctl/conformance
# (budget_test.go) adds up each test's own source, and hack/livechecks (budget_test.go) has the stack rows' from
# internal/alpha, Row.WorstCase, and real-engine's from its time limit and its poll's margin (no timeout wraps it).
cluster_table() {
  cat <<'TABLE'
# BEGIN CLUSTER SHAPES
conformance-helios|helios|helios|plgrid|-|-|ACCOUNT_HELIOS_CPU|0|1|1Gi|00:05:00|97|-|30
conformance-helios-gh200|helios|helios|plgrid-gpu-gh200|now|now|ACCOUNT_HELIOS_GH200|1|1|1Gi|00:05:00|57|-C memfs|10
conformance-athena|athena|athena|plgrid-now|-|plgrid-now|ACCOUNT_ATHENA_A100|1|4|32Gi|00:05:00|57|-|10
real-engine|helios|-|plgrid-gpu-gh200|now|now|ACCOUNT_HELIOS_GH200|1|72|120000M|00:57:00|79|-C memfs
alpha-athena-handover|athena|athena|plgrid-gpu-a100|-|-|ACCOUNT_ATHENA_A100|1|16|125Gi|01:46:00|152|-
alpha-helios-nooverlap|helios|helios|plgrid-gpu-gh200|now|now|ACCOUNT_HELIOS_GH200|1|72|120000M|01:46:00|222|-C memfs
tunnel-hour-helios|helios|helios|plgrid-gpu-gh200|now|now|ACCOUNT_HELIOS_GH200|1|72|120000M|02:17:00|175|-C memfs
tunnel-hour-athena|athena|athena|plgrid-gpu-a100|-|-|ACCOUNT_ATHENA_A100|1|16|125Gi|02:17:00|175|-
alpha-athena-now-serve|athena|athena-now|plgrid-now|-|plgrid-now|ACCOUNT_ATHENA_A100|1|16|125Gi|00:48:00|115|-|10
alpha-athena-now-stage|athena|athena-now|plgrid-now|-|plgrid-now|ACCOUNT_ATHENA_A100|1|16|125Gi|00:30:00|60|-|10
alpha-athena-now-stage-qwen3-vl|athena|athena-now|plgrid-now|-|plgrid-now|ACCOUNT_ATHENA_A100|1|16|125Gi|00:30:00|60|-|10
alpha-sano-stage|sano|sano|gpu|-|-|ACCOUNT_SANO_GPU|1|4|65536Mi|00:30:00|60|--qos=gpu1 -J hb-estimate
alpha-sano-serve|sano|sano|gpu|-|-|ACCOUNT_SANO_GPU|1|4|65536Mi|01:46:00|150|--qos=gpu1 -J hb-estimate
alpha-sano-model-nanbeige|sano|sano|gpu|-|-|ACCOUNT_SANO_GPU|1|4|65536Mi|01:46:00|150|--qos=gpu1 -J hb-estimate
alpha-sano-model-inkling|sano|sano|gpu|-|-|ACCOUNT_SANO_GPU|1|4|65536Mi|01:46:00|150|--qos=gpu1 -J hb-estimate
alpha-sano-operator-commands|sano|sano|gpu|-|-|ACCOUNT_SANO_GPU|1|4|65536Mi|01:46:00|202|--qos=gpu1 -J hb-estimate
alpha-sano-serving-window|sano|sano|gpu|-|-|ACCOUNT_SANO_GPU|1|4|65536Mi|01:46:00|205|--qos=gpu1 -J hb-estimate
alpha-sano-shared-gpu|sano|sano|gpu|-|-|ACCOUNT_SANO_GPU|1|4|65536Mi|01:46:00|150|--qos=gpu1 -J hb-estimate
alpha-sano-handover|sano|sano|gpu|-|-|ACCOUNT_SANO_GPU|1|4|65536Mi|01:46:00|151|--qos=gpu1 -J hb-estimate
beta-sano-llmlab-baseline|sano|sano|gpu|-|-|ACCOUNT_SANO_GPU|1|4|65536Mi|01:46:00|150|--qos=gpu1 -J hb-estimate
alpha-athena-now-nooverlap|athena|athena-now|plgrid-now|-|plgrid-now|ACCOUNT_ATHENA_A100|1|16|125Gi|00:21:00|122|-|10
beta-athena-now-router|athena|athena-now|plgrid-now|-|plgrid-now|ACCOUNT_ATHENA_A100|1|16|125Gi|00:48:00|115|-|10
beta-athena-now-keeper|athena|athena-now|plgrid-now|-|plgrid-now|ACCOUNT_ATHENA_A100|1|16|125Gi|00:48:00|115|-|10
beta-athena-now-bulk|athena|athena-now|plgrid-now|-|plgrid-now|ACCOUNT_ATHENA_A100|1|16|125Gi|00:48:00|115|-|10
beta-helios-now-router|helios|helios|plgrid-gpu-gh200|now|now|ACCOUNT_HELIOS_GH200|1|72|120000M|01:46:00|213|-C memfs
beta-athena-now-llmlab-baseline|athena|athena-now|plgrid-now|-|plgrid-now|ACCOUNT_ATHENA_A100|1|16|125Gi|00:48:00|115|-|10
gpu-accounting-helios|helios|helios|plgrid-gpu-gh200|now|now|ACCOUNT_HELIOS_GH200|1|72|117Gi|00:05:00|32|-|10
gpu-accounting-athena|athena|athena|plgrid-gpu-a100|-|-|ACCOUNT_ATHENA_A100|1|16|125Gi|00:05:00|25|-
gpu-accounting-athena-now|athena|athena-now|plgrid-now|-|plgrid-now|ACCOUNT_ATHENA_A100|1|16|125Gi|00:05:00|32|-|10
reach-helios|helios|helios|plgrid-gpu-gh200|now|now|ACCOUNT_HELIOS_GH200|1|1|1Gi|00:02:00|20|-C memfs|10
reach-athena|athena|athena|plgrid-now|-|plgrid-now|ACCOUNT_ATHENA_A100|1|1|1Gi|00:02:00|20|-|10
reach-host-dialed-helios|helios|helios|plgrid-gpu-gh200|now|now|ACCOUNT_HELIOS_GH200|1|1|1Gi|00:05:00|25|-C memfs|10
reach-host-dialed-athena|athena|athena|plgrid-now|-|plgrid-now|ACCOUNT_ATHENA_A100|1|1|1Gi|00:05:00|25|-|10
# END CLUSTER SHAPES
TABLE
}

# The rows that run the whole stack (the controllers, the front, frps and the agent) take the dependency
# closure of these packages too, in each of their build contexts, so --plan names them when a stack package
# changes: the thin test package alone would show none of it. The host-dialed relay rows (issue #305) take the
# agent's, which their job runs and their test does not import. name | packages (comma separated). The
# rehearsal row (issue #193) builds exactly these packages and runs the binaries (prepare_rehearsal below;
# hack/livechecks compares them with the go build line of hack/rehearsal.sh).
plan_stack_table() {
  cat <<'TABLE'
# BEGIN PLAN STACK
alpha-athena-handover|cmd/hpcburst,cmd/hpcburst-controller,cmd/hpcburst-front,cmd/hb-agent
alpha-helios-nooverlap|cmd/hpcburst,cmd/hpcburst-controller,cmd/hpcburst-front,cmd/hb-agent
tunnel-hour-helios|cmd/hpcburst,cmd/hpcburst-controller,cmd/hpcburst-front,cmd/hb-agent
tunnel-hour-athena|cmd/hpcburst,cmd/hpcburst-controller,cmd/hpcburst-front,cmd/hb-agent
alpha-athena-now-serve|cmd/hpcburst,cmd/hpcburst-controller,cmd/hpcburst-front,cmd/hb-agent
alpha-athena-now-stage|internal/providerctl/conformance/stagehelper
alpha-athena-now-stage-qwen3-vl|internal/providerctl/conformance/stagehelper
alpha-sano-stage|internal/providerctl/conformance/stagehelper
alpha-sano-serve|cmd/hpcburst,cmd/hpcburst-controller,cmd/hpcburst-front,cmd/hb-agent
alpha-sano-model-nanbeige|cmd/hpcburst,cmd/hpcburst-controller,cmd/hpcburst-front,cmd/hb-agent
alpha-sano-model-inkling|cmd/hpcburst,cmd/hpcburst-controller,cmd/hpcburst-front,cmd/hb-agent
alpha-sano-operator-commands|cmd/hpcburst,cmd/hpcburst-controller,cmd/hpcburst-front,cmd/hb-agent
alpha-sano-serving-window|cmd/hpcburst,cmd/hpcburst-controller,cmd/hpcburst-front,cmd/hb-agent
alpha-sano-shared-gpu|cmd/hpcburst,cmd/hpcburst-controller,cmd/hpcburst-front,cmd/hb-agent
alpha-sano-handover|cmd/hpcburst,cmd/hpcburst-controller,cmd/hpcburst-front,cmd/hb-agent
beta-sano-llmlab-baseline|cmd/hpcburst,cmd/hpcburst-controller,cmd/hpcburst-front,cmd/hb-agent
alpha-athena-now-nooverlap|cmd/hpcburst,cmd/hpcburst-controller,cmd/hpcburst-front,cmd/hb-agent
beta-athena-now-llmlab-baseline|cmd/hpcburst,cmd/hpcburst-controller,cmd/hpcburst-front,cmd/hb-agent
beta-athena-now-router|cmd/hpcburst,cmd/hpcburst-controller,cmd/hpcburst-front,cmd/hb-agent
beta-athena-now-keeper|cmd/hpcburst,cmd/hpcburst-controller,cmd/hpcburst-front,cmd/hb-agent
beta-athena-now-bulk|cmd/hpcburst,cmd/hpcburst-controller,cmd/hpcburst-front,cmd/hb-agent,internal/agent/enginedouble/shim
beta-helios-now-router|cmd/hpcburst,cmd/hpcburst-controller,cmd/hpcburst-front,cmd/hb-agent
rehearsal-part3|cmd/hpcburst,cmd/hpcburst-controller,cmd/hpcburst-front,cmd/hb-agent
reach-host-dialed-helios|cmd/hb-agent
reach-host-dialed-athena|cmd/hb-agent
# END PLAN STACK
TABLE
}

# The most jobs of a row in the queue at once, printed with its shape (a row not listed has one). The alpha
# package's Row.MostJobs is the same fact; hack/livechecks compares them. name | jobs.
most_jobs_table() {
  cat <<'TABLE'
# BEGIN MOST JOBS
alpha-athena-handover|2
alpha-helios-nooverlap|2
tunnel-hour-helios|1
tunnel-hour-athena|1
alpha-athena-now-serve|1
alpha-athena-now-stage|1
alpha-athena-now-stage-qwen3-vl|1
alpha-sano-stage|1
alpha-sano-serve|1
alpha-sano-model-nanbeige|1
alpha-sano-model-inkling|1
alpha-sano-operator-commands|1
alpha-sano-serving-window|1
alpha-sano-shared-gpu|1
alpha-sano-handover|2
beta-sano-llmlab-baseline|1
beta-athena-now-llmlab-baseline|1
alpha-athena-now-nooverlap|2
beta-athena-now-router|1
beta-athena-now-keeper|1
beta-athena-now-bulk|1
beta-helios-now-router|1
gpu-accounting-helios|1
gpu-accounting-athena|1
gpu-accounting-athena-now|1
reach-helios|1
reach-athena|1
reach-host-dialed-helios|1
reach-host-dialed-athena|1
# END MOST JOBS
TABLE
}

# The rows that hold QOS now's one GPU, the owner's shared slot, for hours need the owner's go at run time, on top
# of --yes (the development rule on #145), and so do the deployment rows on Athena's one-job partition plgrid-now
# (issue #376, Q6), which hold that slot for up to the hour. The setting must hold today's UTC date, so a go given for
# an earlier run does not stand for this one. name | setting | minutes the run holds the slot (the package's
# Row.SlotHold, rounded up to ten minutes; the setting is the package's Row.OwnerGo; hack/livechecks compares them).
owner_go_table() {
  cat <<'TABLE'
# BEGIN OWNER GO
alpha-helios-nooverlap|LIVE_OWNER_GO_HELIOS_NOW|160
tunnel-hour-helios|LIVE_OWNER_GO_HELIOS_NOW|140
alpha-athena-now-serve|LIVE_OWNER_GO_ATHENA_NOW|60
alpha-athena-now-stage|LIVE_OWNER_GO_ATHENA_NOW|50
alpha-athena-now-stage-qwen3-vl|LIVE_OWNER_GO_ATHENA_NOW|50
alpha-athena-now-nooverlap|LIVE_OWNER_GO_ATHENA_NOW|60
beta-athena-now-llmlab-baseline|LIVE_OWNER_GO_ATHENA_NOW|60
beta-athena-now-router|LIVE_OWNER_GO_ATHENA_NOW|60
beta-athena-now-keeper|LIVE_OWNER_GO_ATHENA_NOW|60
beta-athena-now-bulk|LIVE_OWNER_GO_ATHENA_NOW|60
beta-helios-now-router|LIVE_OWNER_GO_HELIOS_NOW|110
gpu-accounting-athena-now|LIVE_OWNER_GO_ATHENA_NOW|20
# END OWNER GO
TABLE
}

# The wait in the queue, in seconds, that a queued row allows its job before the run cancels it (the first clock of
# the run; the row's run time is the second): 2 h for a row that waits in a long queue, 30 min for a row in a one-job
# slot (the cluster table's slot column: QOS now on Helios, the partition plgrid-now on Athena), where our pending job
# stands in the owner's way (issue #222, the owner's go; the science agent's ruling of 2 Nov 2026, which includes
# real-engine). LIVE_PENDING_MAX_SECONDS, when set, overrides either.
PENDING_MAX_DEFAULT=7200
PENDING_MAX_NOW=1800

# pending_max <name>: the wait in the queue, in seconds, that applies to the row.
pending_max() {
  if [ -n "${LIVE_PENDING_MAX_SECONDS:-}" ]; then printf '%s' "$LIVE_PENDING_MAX_SECONDS"
  elif [ "${SLOT[$1]:--}" != - ]; then printf '%s' "$PENDING_MAX_NOW"
  else printf '%s' "$PENDING_MAX_DEFAULT"; fi
}

# fmt_pending <seconds>: a wait in the queue as the operator reads it, exact: "30 min" for whole minutes, else "59 s"
# or "1 min 30 s".
fmt_pending() {
  if [ $(($1 % 60)) -eq 0 ]; then printf '%d min' $(($1 / 60))
  elif [ "$1" -lt 60 ]; then printf '%d s' "$1"
  else printf '%d min %d s' $(($1 / 60)) $(($1 % 60)); fi
}

# The tunnel rows' lease is a parameter of the run (LIVE_TUNNEL_LEASE_MINUTES), so the owner can choose when giving
# the go. The shape rows above hold the default, 2 h 17 min (the GH200 measurement of start to ready, 23 min 39 s,
# is over the 20 minutes under which the short lease, 1 h 46 min, would be kept; internal/alpha, rows.go). The
# shortest is the lead an Instance needs plus a minute (HBEP-7; internal/lifecycle/timelimit.go), 106 minutes.
TUNNEL_LEASE_MIN=106
TUNNEL_LEASE_MAX=240

# apply_tunnel_lease: validates the setting and makes the shape, the timeout and the hold of the tunnel rows
# follow it; run before the settings are checked, so that a refusal quotes the hold it is about. Returns 1 for
# a value that is not whole minutes in range.
apply_tunnel_lease() {
  local v=${S[LIVE_TUNNEL_LEASE_MINUTES]:-} name
  [ -n "$v" ] || return 0
  if ! [[ $v =~ ^[0-9]+$ ]] || [ "$v" -lt "$TUNNEL_LEASE_MIN" ] || [ "$v" -gt "$TUNNEL_LEASE_MAX" ]; then
    say "live-checks: LIVE_TUNNEL_LEASE_MINUTES must be whole minutes from $TUNNEL_LEASE_MIN to $TUNNEL_LEASE_MAX"
    return 1
  fi
  for name in "${NAMES[@]}"; do
    case $name in
      tunnel-hour-*)
        TLIMIT[$name]=$(printf '%02d:%02d:00' $((v / 60)) $((v % 60)))
        TMIN[$name]=$((v + 38))
        [ -z "${OGSET[$name]:-}" ] || OGMIN[$name]=$(((v + 9) / 10 * 10)) ;;
    esac
  done
}

# The rows whose text to post names where the front ran (issue #224): the rows that write a posts.md, which hack/livechecks
# compares with the alpha package's rows. They need LIVE_FRONT_HOST_LABEL.
front_label_table() {
  cat <<'TABLE'
# BEGIN FRONT LABEL
alpha-athena-handover
alpha-helios-nooverlap
tunnel-hour-helios
tunnel-hour-athena
alpha-athena-now-serve
alpha-athena-now-nooverlap
alpha-sano-serve
alpha-sano-model-nanbeige
alpha-sano-model-inkling
alpha-sano-operator-commands
alpha-sano-serving-window
alpha-sano-shared-gpu
alpha-sano-handover
beta-sano-llmlab-baseline
beta-athena-now-llmlab-baseline
beta-athena-now-router
beta-athena-now-keeper
beta-athena-now-bulk
beta-helios-now-router
gpu-accounting-helios
gpu-accounting-athena
gpu-accounting-athena-now
# END FRONT LABEL
TABLE
}

# The roles a front host label may name, the first of its three parts (issue #224). The list is this script's and the alpha
# package's (alpha.FrontRoles; hack/livechecks compares them): a role is added by a change in both, never by the setting.
front_role_table() {
  cat <<'TABLE'
# BEGIN FRONT ROLES
the development host
a Cyfronet-network host
a cloud host
# END FRONT ROLES
TABLE
}

# A bare name that stands for the rows alpha runs, run one after the other (issue #194). Alpha graduates on
# Athena alone (the owner's decision of 11 Nov 2026, "Athena alone", recorded on #145, and PR #373), so each
# alias stands for its Athena row. The Helios rows are beta's: they stay in every table and run by their own
# names, but no alias runs them, so a Helios row that is skipped or lacks its settings cannot fail alpha's run
# (issue #386; docs/alpha-runbook.md, Alpha rows and beta rows). Since 12 Nov 2026 (issue #145) gpu-accounting stands for
# gpu-accounting-athena-now, the same test on plgrid-now, since the A100 queue is days out; gpu-accounting-athena runs by
# its own name. name | rows.
alias_table() {
  cat <<'TABLE'
# BEGIN ALIASES
tunnel-hour|tunnel-hour-athena
gpu-accounting|gpu-accounting-athena-now
reach|reach-athena
reach-host-dialed|reach-host-dialed-athena
# END ALIASES
TABLE
}

LOCAL_TIMEOUT_MIN=15
POLL_SECONDS=${LIVE_POLL_SECONDS:-60}
CLEAN_POLL_SECONDS=${LIVE_CLEAN_POLL_SECONDS:-3}
CLEAN_QUIET_POLLS=${LIVE_CLEAN_QUIET_POLLS:-5}          # polls in a row with no owned job before the queue counts as clear
CLEAN_MAX_POLLS=${LIVE_CLEAN_MAX_POLLS:-40}             # at most this many polls in all
CLEAN_UNRESOLVED_POLLS=${LIVE_CLEAN_UNRESOLVED_POLLS:-20} # more quiet polls when the test left an unresolved submission
# A run that was stopped (a timeout, a signal, a panic), or left an unresolved submission, may have a submission in flight: the Provider's submit-and-release can
# still land after the cleanup's first looks, and Slurm accepts it for the profiles' inflightWindow, 5 minutes (profiles/athena-now.yaml:72, the framework's default
# in the others), which on plgrid-now is the owner's one-job slot (the review of PR 809, point 2). The queue then counts as clear only after the run's own tags
# have been absent for this long, 5 minutes and half a minute over, re-reading and cancelling by tag throughout; hack/livechecks holds it to the profiles' windows.
CLEAN_WINDOW_SECONDS=${LIVE_CLEAN_WINDOW_SECONDS:-330}

declare -a NAMES=()
declare -A KIND PKG TEST GATES INPUTS CONTEXTS STATUS
declare -A HOST PROFILE PARTITION QOS SLOT ACCTKEY GPUS CPUS MEM TLIMIT TMIN EXTRA SWAIT
declare -A STACK ALIAS OGSET OGMIN MOSTJOBS FRONTLABEL
declare -a FRONT_ROLES=()
declare -A S=()

# load_tables: reads the tables above into the arrays. Comment and blank lines are skipped in the loop itself:
# piped through grep -v, a table whose every line was a comment, or a grep that failed, gave no rows without a
# word. A last row with no newline is read too (the || [ -n "$name" ] of each loop). And every table must give at least one row. With none, the script would run on as if the table were
# simply short: no LIVE TESTS rows is a plan of "run: (none)" with exit 0, and no OWNER GO rows drops the
# owner's go from the rows that hold QOS now's GPU (#237). An empty table is named and load_tables returns 2,
# which stops every mode. A table emptied on purpose needs this check changed with it.
load_tables() {
  local name kind pkg test gates inputs contexts status n=0
  while IFS='|' read -r name kind pkg test gates inputs contexts status || [ -n "$name" ]; do
    case $name in ''|'#'*) continue ;; esac
    NAMES+=("$name"); n=$((n+1))
    KIND[$name]=$kind PKG[$name]=$pkg TEST[$name]=$test GATES[$name]=$gates INPUTS[$name]=$inputs CONTEXTS[$name]=$contexts STATUS[$name]=$status
  done < <(live_table)
  [ "$n" -gt 0 ] || { table_empty "LIVE TESTS"; return 2; }
  local h pr pa q sl ak g c m tl tm ex sw
  n=0
  while IFS='|' read -r name h pr pa q sl ak g c m tl tm ex sw || [ -n "$name" ]; do
    case $name in ''|'#'*) continue ;; esac
    n=$((n+1))
    HOST[$name]=$h PROFILE[$name]=$pr PARTITION[$name]=$pa QOS[$name]=$q SLOT[$name]=$sl ACCTKEY[$name]=$ak
    GPUS[$name]=$g CPUS[$name]=$c MEM[$name]=$m TLIMIT[$name]=$tl TMIN[$name]=$tm EXTRA[$name]=$ex SWAIT[$name]=${sw:--}
  done < <(cluster_table)
  [ "$n" -gt 0 ] || { table_empty "CLUSTER SHAPES"; return 2; }
  local pk
  n=0
  while IFS='|' read -r name pk || [ -n "$name" ]; do
    case $name in ''|'#'*) continue ;; esac
    n=$((n+1))
    STACK[$name]=${pk//,/ }
  done < <(plan_stack_table)
  [ "$n" -gt 0 ] || { table_empty "PLAN STACK"; return 2; }
  n=0
  while IFS='|' read -r name pk || [ -n "$name" ]; do
    case $name in ''|'#'*) continue ;; esac
    n=$((n+1))
    ALIAS[$name]=${pk//,/ }
  done < <(alias_table)
  [ "$n" -gt 0 ] || { table_empty "ALIASES"; return 2; }
  local og_key og_min mj
  n=0
  while IFS='|' read -r name mj || [ -n "$name" ]; do
    case $name in ''|'#'*) continue ;; esac
    n=$((n+1))
    MOSTJOBS[$name]=$mj
  done < <(most_jobs_table)
  [ "$n" -gt 0 ] || { table_empty "MOST JOBS"; return 2; }
  n=0
  while IFS='|' read -r name og_key og_min || [ -n "$name" ]; do
    case $name in ''|'#'*) continue ;; esac
    n=$((n+1))
    OGSET[$name]=$og_key OGMIN[$name]=$og_min
  done < <(owner_go_table)
  [ "$n" -gt 0 ] || { table_empty "OWNER GO"; return 2; }
  n=0
  while IFS= read -r name || [ -n "$name" ]; do
    case $name in ''|'#'*) continue ;; esac
    n=$((n+1))
    FRONTLABEL[$name]=1
  done < <(front_label_table)
  [ "$n" -gt 0 ] || { table_empty "FRONT LABEL"; return 2; }
  n=0
  while IFS= read -r name || [ -n "$name" ]; do
    case $name in ''|'#'*) continue ;; esac
    n=$((n+1))
    FRONT_ROLES+=("$name")
  done < <(front_role_table)
  [ "$n" -gt 0 ] || { table_empty "FRONT ROLES"; return 2; }
}

# table_empty <name>: says that the table between "# BEGIN <name>" and "# END <name>" gave no rows.
table_empty() { say "live-checks: the $1 table of this script loads no rows, so nothing is listed, planned or run"; }

say() { printf '%s\n' "$*"; }
usage() {
  cat <<'USAGE'
usage: hack/live-checks.sh --list
       hack/live-checks.sh --plan <base>..<head>      which live tests cover the range; runs nothing
       hack/live-checks.sh --run <name>... [--yes]    runs only the named tests (a cluster test needs --yes);
                                                      tunnel-hour, gpu-accounting, reach and reach-host-dialed stand for their Athena row
       hack/live-checks.sh --build-prebuilt <row> <dir>   builds an alpha row's binaries into <dir> with a MANIFEST, for LIVE_ALPHA_PREBUILT
Settings: HPCBURST_LIVE_SETTINGS names a mode-600 KEY=VALUE file; the keys are listed in this script's header.
Exit: 0 passed; 1 failed, skipped or left a job; 2 usage; 3 refused; 4 cluster test not run (no --yes); 5 FINDING (the bulk row).
USAGE
  exit "${1:-2}"
}
refuse() { say "live-checks: refused: $*"; return 3; }

# ---------------------------------------------------------------- settings

# private_file <key> <path>: a regular file, mode 600, owned by this user. Names the key, never the path.
private_file() {
  local key=$1 path=$2
  case $path in /*) ;; *) say "live-checks: $key must be an absolute path"; return 1 ;; esac
  [ -f "$path" ] && [ ! -L "$path" ] || { say "live-checks: $key does not name a regular file"; return 1; }
  [ "$(stat -c %a "$path" 2>/dev/null)" = 600 ] && [ "$(stat -c %u "$path" 2>/dev/null)" = "$(id -u)" ] || {
    say "live-checks: $key names a file that is not mode 600 and owned by you"; return 1; }
}

load_settings() {
  local line k v
  [ -n "${HPCBURST_LIVE_SETTINGS:-}" ] || { say "live-checks: HPCBURST_LIVE_SETTINGS is not set"; return 1; }
  private_file HPCBURST_LIVE_SETTINGS "$HPCBURST_LIVE_SETTINGS" || return 1
  while IFS= read -r line || [ -n "$line" ]; do
    case $line in ''|'#'*) continue ;; esac
    line=${line#export }
    k=${line%%=*}; v=${line#*=}
    [ "$k" != "$line" ] || continue
    v=${v%\"}; v=${v#\"}; v=${v%\'}; v=${v#\'}
    case $k in
      LIVE_OUT_DIR|LIVE_LOCK_DIR|LIVE_BUILD_LOCK|LIVE_ALPHA_PREBUILT|LIVE_LLMLAB_CREDENTIALS|LIVE_LLMLAB_MODEL|LIVE_STUDYLOAD_BIN|LIVE_STUDYLOAD_OMIT_MIN_TOKENS|LIVE_BASELINE_PHASES|LIVE_CONF_CREDENTIALS_HELIOS|LIVE_CONF_CREDENTIALS_ATHENA|LIVE_CONF_CREDENTIALS_SANO|ACCOUNT_HELIOS_CPU|ACCOUNT_HELIOS_GH200|ACCOUNT_ATHENA_A100|ACCOUNT_SANO_GPU|LIVE_SANO_STAGING_DIR|LIVE_ATTACH_FRONT|LIVE_ATTACH_KEY_FILE|LIVE_ATTACH_KUBECONFIG|LIVE_ATTACH_DEPLOYMENT|LIVE_ATTACH_IMAGE_CHECK|LIVE_ATTACH_SERVICE_COMMIT|LIVE_ATTACH_HUB_TOKEN_FILE|LIVE_DIALHOME_MODE|LIVE_DIALHOME_ADDR|LIVE_DIALHOME_KEY|LIVE_DIALHOME_LISTEN|LIVE_BIN_DIR|LIVE_OWNER_GO_HELIOS_NOW|LIVE_OWNER_GO_ATHENA_NOW|LIVE_TUNNEL_LEASE_MINUTES|LIVE_PROBE_HOST|LIVE_PROBE_PORT|LIVE_PROBE_LABEL|LIVE_FRONT_HOST_LABEL)
        S[$k]=$v ;;
    esac
  done 2>/dev/null < "$HPCBURST_LIVE_SETTINGS"
}

# check_settings <name>...: every setting the named tests need, all problems reported at once.
check_settings() {
  local name bad=0 acct key
  need() { [ -n "${S[$1]:-}" ] || { say "live-checks: setting $1 is missing"; bad=1; return 1; }; }
  need LIVE_OUT_DIR && case ${S[LIVE_OUT_DIR]} in /*) ;; *) say "live-checks: LIVE_OUT_DIR must be an absolute path"; bad=1 ;; esac
  if [ -n "${S[LIVE_BUILD_LOCK]:-}" ]; then
    case ${S[LIVE_BUILD_LOCK]} in /*) ;; *) say "live-checks: LIVE_BUILD_LOCK must be an absolute path"; bad=1 ;; esac
  fi
  [ -z "${S[LIVE_ALPHA_PREBUILT]:-}" ] || check_prebuilt_setting "$@" || bad=1
  for name in "$@"; do
    case $name in
      llmlab-smoke|llmlab-min-tokens) need LIVE_LLMLAB_CREDENTIALS && { private_file LIVE_LLMLAB_CREDENTIALS "${S[LIVE_LLMLAB_CREDENTIALS]}" || bad=1; } ;;
      hub-golden) ;;
      rehearsal-part3) check_rehearsal_settings || bad=1 ;;
      alpha-sano-model-attach) check_attach_settings || bad=1 ;;
      *)
        [ "${KIND[$name]}" = cluster ] || continue
        need LIVE_LOCK_DIR && { [ -d "${S[LIVE_LOCK_DIR]}" ] || { say "live-checks: LIVE_LOCK_DIR is not a directory"; bad=1; }; }
        key=${ACCTKEY[$name]}
        if need "$key"; then
          acct=${S[$key]}
          [[ $acct =~ ^[A-Za-z0-9_.-]+$ ]] || { say "live-checks: setting $key holds characters an account does not"; bad=1; }
        fi
        if [ "${PROFILE[$name]}" != - ]; then
          key=LIVE_CONF_CREDENTIALS_$(printf '%s' "${HOST[$name]}" | tr a-z A-Z)
          need "$key" && { private_file "$key" "${S[$key]}" || bad=1; }
        fi
        case $name in
          # The pre-staging row (issue #376) is a conformance run: no stack, so no dial-home or binary setting.
          alpha-athena-now-stage|alpha-athena-now-stage-qwen3-vl) ;;
          # Sano's pre-staging row (issue #735) is one too, with the Provider's own staging directory.
          alpha-sano-stage) check_sano_settings || bad=1 ;;
          alpha-*|tunnel-hour-*|beta-*) check_alpha_settings "$name" || bad=1 ;;
          # The host-dialed relay rows take no probe setting; a reach row in host-dialed mode is refused when it would run
          # (run_cluster), so its probe settings are not asked for.
          reach-host-dialed-*) ;;
          reach-*) reach_is_host_dialed || check_reach_settings || bad=1 ;;
        esac
        [ -z "${FRONTLABEL[$name]:-}" ] || check_front_label || bad=1
        check_owner_go "$name" || bad=1 ;;
    esac
  done
  return $bad
}

# check_prebuilt_setting <name>...: LIVE_ALPHA_PREBUILT, when it is set, for the named rows. A prebuilt set is one alpha row's builds (prepare_alpha):
# another row would build here after all, with nothing said, and a second row would be refused by the set's MANIFEST only after the first had run.
# So both are refused here, before anything is built or asked of a cluster; the set itself is checked where the build would be (check_prebuilt).
check_prebuilt_setting() {
  local bad=0 name
  case ${S[LIVE_ALPHA_PREBUILT]} in /*) ;; *) say "live-checks: LIVE_ALPHA_PREBUILT must be an absolute path"; bad=1 ;; esac
  [ "$#" -eq 1 ] || { say "live-checks: LIVE_ALPHA_PREBUILT is one row's prebuilt set: run that row alone with it"; bad=1; }
  for name in "$@"; do
    alpha_row "$name" || { say "live-checks: LIVE_ALPHA_PREBUILT is set, and $name takes no prebuilt set (only the alpha and beta rows that run the stack do); unset it to build"; bad=1; }
  done
  return $bad
}

# check_attach_settings: the attach row's settings (issue #735), every problem at once, each named by its key and never by its value. The front is an http or
# https URL of a host and a port alone (no path, query or credentials); the key file and the kubeconfig are private files; the deployment is
# <namespace>/<name> in DNS-1123 form; the image check is 1 or 0; the service's commit is lowercase hex, 7 to 40 characters (the test holds the same rules).
check_attach_settings() {
  local bad=0 v port
  # In variables, so that no character is read as part of the pattern's syntax.
  local front_re='^https?://([A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?|\[[0-9A-Fa-f:]+\])(:([0-9]{1,5}))?/?$'
  local target_re='^[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?/[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?$'
  attach_need() { [ -n "${S[$1]:-}" ] || { say "live-checks: setting $1 is missing"; bad=1; return 1; }; }
  if attach_need LIVE_ATTACH_FRONT; then
    v=${S[LIVE_ATTACH_FRONT]}
    if [[ $v =~ $front_re ]]; then
      port=${BASH_REMATCH[4]}
      if [ -n "$port" ] && { [ "$((10#$port))" -lt 1 ] || [ "$((10#$port))" -gt 65535 ]; }; then
        say "live-checks: LIVE_ATTACH_FRONT has a port that is not 1 to 65535"; bad=1
      fi
    else
      say "live-checks: LIVE_ATTACH_FRONT is not an http or https URL of a host and a port alone"; bad=1
    fi
  fi
  attach_need LIVE_ATTACH_KEY_FILE && { private_file LIVE_ATTACH_KEY_FILE "${S[LIVE_ATTACH_KEY_FILE]}" || bad=1; }
  attach_need LIVE_ATTACH_KUBECONFIG && { private_file LIVE_ATTACH_KUBECONFIG "${S[LIVE_ATTACH_KUBECONFIG]}" || bad=1; }
  if attach_need LIVE_ATTACH_DEPLOYMENT; then
    [[ ${S[LIVE_ATTACH_DEPLOYMENT]} =~ $target_re ]] || { say "live-checks: LIVE_ATTACH_DEPLOYMENT is not <namespace>/<name> in DNS-1123 form"; bad=1; }
  fi
  if attach_need LIVE_ATTACH_IMAGE_CHECK; then
    [[ ${S[LIVE_ATTACH_IMAGE_CHECK]} =~ ^[01]$ ]] || { say "live-checks: LIVE_ATTACH_IMAGE_CHECK must be 1 or 0"; bad=1; }
  fi
  if attach_need LIVE_ATTACH_SERVICE_COMMIT; then
    [[ ${S[LIVE_ATTACH_SERVICE_COMMIT]} =~ ^[0-9a-f]{7,40}$ ]] || { say "live-checks: LIVE_ATTACH_SERVICE_COMMIT must be 7 to 40 lowercase hex characters"; bad=1; }
  fi
  # Optional: the Hub token of a gated checkpoint. When it is given it is a private file.
  if [ -n "${S[LIVE_ATTACH_HUB_TOKEN_FILE]:-}" ]; then private_file LIVE_ATTACH_HUB_TOKEN_FILE "${S[LIVE_ATTACH_HUB_TOKEN_FILE]}" || bad=1; fi
  return $bad
}

# check_front_label: the label of where the front ran (issue #224). It is a description for the text to post, so it is held
# to a form on the properties this script owns, not on what a host looks like: ROLE ", " POSITION [ " (" NOTE ")" ], with the
# role from the FRONT ROLES table, the position exactly inside or outside Cyfronet (or Cyfronet's network), and a note of
# words of letters and numbers with a unit only (no word with a digit in it, no dotted name or address, no colon), at most
# 120 bytes in all. The refusal names the setting and the part that is wrong, never its value. The alpha package holds the same
# rule (alpha.ValidFrontLabel); hack/livechecks runs both on the same labels. The C locale makes the length count bytes and the
# letters ASCII, as the package's do.
check_front_label() {
  local LC_ALL=C
  local l=${S[LIVE_FRONT_HOST_LABEL]:-} role rest="" pos note="" has_note="" have_role="" have_pos=""
  # In variables, so that no character is read as an escape: the apostrophe and the hyphen of a word, and the unit's slash.
  local word="[A-Za-z]+(['-][A-Za-z]+)*" qty="[0-9]+(\\.[0-9]+)? ?(ms|s|MB/s|Mb/s|%)" item note_re
  item="($qty|$word)"; note_re="^$item([,;]? $item)*\$"
  if [ -z "$l" ]; then say "live-checks: setting LIVE_FRONT_HOST_LABEL is missing"; return 1; fi
  if [ "${#l}" -gt 120 ]; then say "live-checks: LIVE_FRONT_HOST_LABEL is longer than 120 bytes"; return 1; fi
  for role in "${FRONT_ROLES[@]}"; do
    case $l in "$role, "*) rest=${l#"$role, "}; have_role=1; break ;; esac
  done
  if [ -z "$have_role" ]; then
    say "live-checks: LIVE_FRONT_HOST_LABEL must begin with a role, then a comma and a space: one of $(IFS=';'; printf '%s' "${FRONT_ROLES[*]}")"
    return 1
  fi
  for pos in "inside Cyfronet's network" "outside Cyfronet's network" "inside Cyfronet" "outside Cyfronet"; do
    if [ "$rest" = "$pos" ]; then have_pos=1; break; fi
    case $rest in "$pos ("*")") have_pos=1; has_note=1; note=${rest#"$pos ("}; note=${note%")"}; break ;; esac
  done
  if [ -z "$have_pos" ]; then
    say "live-checks: LIVE_FRONT_HOST_LABEL must say inside or outside Cyfronet (or Cyfronet's network) after its role, then at most a note in parentheses"
    return 1
  fi
  if [ -n "$has_note" ] && ! [[ $note =~ $note_re ]]; then
    say "live-checks: the note of LIVE_FRONT_HOST_LABEL may hold only words of letters, numbers with a unit (3.4 ms, 40 MB/s) and , ; ' - (no word with a digit in it, no dotted name or address, no colon)"
    return 1
  fi
}

# export_front_label <name>: where the front ran (issue #224) goes to the test of a row that writes a text to post, as the
# settings give it, and to no other. A value the caller's shell holds never reaches a test: the script drops it once, right
# after it reads the settings (the unset before the run's checks).
export_front_label() {
  [ -z "${FRONTLABEL[$1]:-}" ] || export HPCBURST_FRONT_HOST_LABEL=${S[LIVE_FRONT_HOST_LABEL]}
}

# fmt_hold <minutes>: "2 h 40 min".
fmt_hold() { printf '%d h %02d min' $(($1 / 60)) $(($1 % 60)); }

# owner_go_note <name>: what a row that holds the owner's slot says before it runs: the wait it may take first, past
# which it is cancelled and the run is NOT RUN (its start wait when it has one, else the wait in the queue), and the hold
# once it runs, in the slot the cluster table names.
owner_go_note() {
  local pend what="QOS now's GPU"
  [ "${SLOT[$1]:--}" = now ] || what="the ${SLOT[$1]} slot"
  if [ "${SWAIT[$1]:--}" != - ]; then pend="may wait up to ${SWAIT[$1]} min to start"
  else pend="may pend up to $(fmt_pending "$(pending_max "$1")") in the queue"; fi
  say "$1: $pend (then it is cancelled by its tag and the run is NOT RUN), then holds $what for about $(fmt_hold "${OGMIN[$1]}"); the owner's go is needed (the development rule on #145)"
}

# today_utc: the date the owner's go is compared with. LIVE_FAKE_DATE_FILE is a test seam, like LIVE_FAKE_CLOCK: a
# file holding the date, read each time, so a test can roll the date over between two rows.
today_utc() { if [ -n "${LIVE_FAKE_DATE_FILE:-}" ]; then cat "$LIVE_FAKE_DATE_FILE"; else date -u +%F; fi; }

# check_owner_go <name> [quiet]: refuses (the caller counts it) a row in the owner-go table unless its setting holds
# today's UTC date. Unless quiet, it prints the note of the hold first, so the hold is read before a refusal.
check_owner_go() {
  local name=$1 key today
  key=${OGSET[$name]:-}
  [ -n "$key" ] || return 0
  today=$(today_utc)
  [ "${S[$key]:-}" = "$today" ] && return 0
  [ "${2:-}" = quiet ] || owner_go_note "$name"
  say "live-checks: setting $key must hold today's UTC date ($today) once the owner has said yes to this hold; it is missing or from another day"
  return 1
}

# check_bin_dir: the directory with the pinned k3s and frp, which every row that starts the stack needs (the rehearsal row and
# the alpha stack rows, issue #444). The live tests take the front's frps and frpc from the TOP of it (internal/alpha,
# steps_live_test.go) and hpcburst up takes k3s from k3s-1.36.5/ in it, so a directory laid out the launcher's way (frp under
# frp-0.71.1/) fails there, 0.08 s in, after the slot has been read. It must be absolute, because the test runs in its package
# directory, and it must hold what hack/rehearsal.sh and the tests look for, so that a missing binary refuses the row (exit 3)
# before the slot is read and before any build. Every problem is reported, by the setting's name, never its value.
check_bin_dir() {
  local bad=0 d f
  [ -n "${S[LIVE_BIN_DIR]:-}" ] || { say "live-checks: setting LIVE_BIN_DIR is missing"; return 1; }
  d=${S[LIVE_BIN_DIR]}
  case $d in /*) ;; *) say "live-checks: LIVE_BIN_DIR must be an absolute path"; return 1 ;; esac
  [ -d "$d" ] || { say "live-checks: LIVE_BIN_DIR is not a directory"; return 1; }
  [ -f "$d/k3s-1.36.5/k3s" ] && [ -x "$d/k3s-1.36.5/k3s" ] || { say "live-checks: LIVE_BIN_DIR has no executable k3s-1.36.5/k3s (hack/fetch-k3s.sh)"; bad=1; }
  for f in frps frpc; do
    [ -f "$d/$f" ] && [ -x "$d/$f" ] || { say "live-checks: LIVE_BIN_DIR has no executable $f at its top level (hack/fetch-frp.sh puts it there)"; bad=1; }
  done
  return $bad
}

# check_rehearsal_settings: what the rehearsal row needs (issue #193): the directory with the pinned k3s and frp.
check_rehearsal_settings() { check_bin_dir; }

# check_reach_settings: what a reach row needs besides a cluster test's own settings (issue #225): the gateway's forwarded
# port, which is private (host and port), and the label that stands for it in public output. Every problem is reported by
# the setting's name, never by its value. The values go into the job's script and the label into the text to post, so they
# are held to a narrow form here, before anything is built or submitted; and a label that holds the host or the port would
# post it, so it is refused.
check_reach_settings() {
  local bad=0 host port label lc hc flat_l flat_h
  reach_need() { [ -n "${S[$1]:-}" ] || { say "live-checks: setting $1 is missing"; bad=1; return 1; }; }
  reach_need LIVE_PROBE_HOST && { [[ ${S[LIVE_PROBE_HOST]} =~ ^[A-Za-z0-9][A-Za-z0-9._-]{0,252}$ ]] || { say "live-checks: LIVE_PROBE_HOST must be a host name or an address (letters, digits, dots, hyphens, underscores)"; bad=1; }; }
  reach_need LIVE_PROBE_PORT && { [[ ${S[LIVE_PROBE_PORT]} =~ ^[1-9][0-9]{0,4}$ ]] && [ "${S[LIVE_PROBE_PORT]}" -le 65535 ] || { say "live-checks: LIVE_PROBE_PORT must be a port number from 1 to 65535"; bad=1; }; }
  reach_need LIVE_PROBE_LABEL && { [[ ${S[LIVE_PROBE_LABEL]} =~ ^[A-Za-z0-9][A-Za-z0-9._-]{0,39}$ ]] || { say "live-checks: LIVE_PROBE_LABEL must be 1 to 40 letters, digits, dots, underscores or hyphens"; bad=1; }; }
  host=${S[LIVE_PROBE_HOST]:-}; port=${S[LIVE_PROBE_PORT]:-}; label=${S[LIVE_PROBE_LABEL]:-}
  # A name is the same name in any case, with or without the root dot, and with its dots, hyphens and underscores
  # run together: the label holds the host in any of those spellings, or the port, among other characters or not
  # (GATEWAY.PRIVATE.EXAMPLE for gateway.private.example is the host, posted).
  lc=${label,,}; hc=${host,,}; hc=${hc%.}
  flat_l=${lc//[._-]/}; flat_h=${hc//[._-]/}
  if [ -n "$hc" ] && [ -n "$lc" ] && { [[ $lc == *"$hc"* ]] || [[ $flat_l == *"$flat_h"* ]]; }; then say "live-checks: LIVE_PROBE_LABEL holds the host; the label is what is posted, so it must not"; bad=1; fi
  if [ -n "$port" ] && [ -n "$lc" ] && { [[ $lc == *"$port"* ]] || [[ $flat_l == *"$port"* ]]; }; then say "live-checks: LIVE_PROBE_LABEL holds the port; the label is what is posted, so it must not"; bad=1; fi
  return $bad
}

# reach_is_host_dialed: whether the settings put this host in host-dialed mode (LIVE_DIALHOME_MODE, HBEP-6, Dial-home modes),
# where the reach rows have nothing to check: the compute nodes never dial the host, so the forwarded port they probe is not
# the path (issue #305). The host-dialed relay rows are the check there.
reach_is_host_dialed() { [ "${S[LIVE_DIALHOME_MODE]:-}" = host-dialed ]; }

# check_alpha_settings <name>: what a row that runs the stack needs besides a cluster test's own settings: the
# dial-home route (the owner provides it, HBEP-6) and the directory with the pinned binaries (check_bin_dir: its layout, not
# only that it is a directory). Every problem is reported. #174 (no-overlap queue-wait growth) needs no setting: it is on main (#208), and so in every
# checkout that has these rows.
# check_sano_settings: the Sano rows' Provider staging directory (issue #735), held to the form the Provider's CRD gives it: an absolute
# path, or one that starts with a variable, of letters, digits and ._:=,/- with no .. segment, and with no ':', '=' or ',' (the rows' warm-start reader
# refuses them in the agent's log path; internal/alpha, CheckStagingDir; the package's own check runs it again). The refusal names the setting, never its value: a cluster path carries a user name.
check_sano_settings() {
  local d=${S[LIVE_SANO_STAGING_DIR]:-}
  if [ -z "$d" ]; then say "live-checks: setting LIVE_SANO_STAGING_DIR is missing"; return 1; fi
  if ! [[ $d =~ ^(/|\$[A-Za-z_][A-Za-z0-9_]*)[A-Za-z0-9._:=,/-]*$ ]] || [[ /$d/ == */../* ]] || [ "${#d}" -gt 1024 ]; then
    say "live-checks: setting LIVE_SANO_STAGING_DIR is not an absolute path, or one that starts with a variable, of letters, digits and ._:=,/- with no .. segment"; return 1
  fi
  if [[ $d == *[:=,]* ]]; then
    say "live-checks: setting LIVE_SANO_STAGING_DIR has a ':', '=' or ',' in it: the Provider's CRD takes them, but the rows read the agent's log by this path, which a command line carries unquoted, and refuse them"; return 1
  fi
}

# check_baseline_settings: what the baseline row (beta-sano-llmlab-baseline, issue #764) takes besides the Sano settings: the LLMLab credentials file
# (a private file: the managed Provider reads it), the generator's binary (an absolute path to an executable file, never built here: #768 is not merged,
# and the row imports none of it), the min_tokens switch (1 or 0), and the phases' override (a JSON object). Each refusal names the setting, never its value.
check_baseline_settings() {
  local bad=0 v
  if [ -n "${S[LIVE_LLMLAB_CREDENTIALS]:-}" ]; then private_file LIVE_LLMLAB_CREDENTIALS "${S[LIVE_LLMLAB_CREDENTIALS]}" || bad=1
  else say "live-checks: setting LIVE_LLMLAB_CREDENTIALS is missing"; bad=1; fi
  v=${S[LIVE_STUDYLOAD_BIN]:-}
  if [ -z "$v" ]; then say "live-checks: setting LIVE_STUDYLOAD_BIN is missing"; bad=1
  elif [ "${v#/}" = "$v" ]; then say "live-checks: LIVE_STUDYLOAD_BIN must be an absolute path"; bad=1
  elif [ ! -f "$v" ] || [ -L "$v" ] || [ ! -x "$v" ]; then say "live-checks: LIVE_STUDYLOAD_BIN is not an executable regular file"; bad=1; fi
  case ${S[LIVE_STUDYLOAD_OMIT_MIN_TOKENS]:-0} in 0|1) ;; *) say "live-checks: LIVE_STUDYLOAD_OMIT_MIN_TOKENS must be 1 or 0"; bad=1 ;; esac
  return $bad
}

check_alpha_settings() {
  local name=$1 bad=0 mode host_dialed=0
  alpha_need() { [ -n "${S[$1]:-}" ] || { say "live-checks: setting $1 is missing"; bad=1; return 1; }; }
  if alpha_need LIVE_DIALHOME_MODE; then
    mode=${S[LIVE_DIALHOME_MODE]}
    case $mode in
      direct) ;;
      ssh) alpha_need LIVE_DIALHOME_KEY && { private_file LIVE_DIALHOME_KEY "${S[LIVE_DIALHOME_KEY]}" || bad=1; } ;;
      host-dialed) host_dialed=1 ;;
      *) say "live-checks: LIVE_DIALHOME_MODE must be direct, ssh or host-dialed"; bad=1 ;;
    esac
  fi
  # The keeper row tests the relay keeper, which runs the relays of host-dialed mode alone (HBEP-6, The relay keeper): another mode has none.
  if [ "$name" = beta-athena-now-keeper ] && [ "$host_dialed" != 1 ]; then
    say "live-checks: $name runs in host-dialed mode alone (LIVE_DIALHOME_MODE=host-dialed): the relay keeper runs the relays of that mode"; bad=1
  fi
  # The baseline's Athena twin runs under athena-now.yaml, whose only dial-home mode is host-dialed (ssh is refused there, and direct is no profile value).
  if [ "$name" = beta-athena-now-llmlab-baseline ] && [ "$host_dialed" != 1 ]; then
    say "live-checks: $name runs in host-dialed mode alone (LIVE_DIALHOME_MODE=host-dialed): athena-now.yaml lists host-dialed alone"; bad=1
  fi
  # The bulk row reads the bulk path's buffer on the relays' ssh through the login node (internal/alpha, config.go): host-dialed mode alone.
  if [ "$name" = beta-athena-now-bulk ] && [ "$host_dialed" != 1 ]; then
    say "live-checks: $name runs in host-dialed mode alone (LIVE_DIALHOME_MODE=host-dialed): the bulk path's buffer is read on the relays' ssh through the login node"; bad=1
  fi
  # The Sano rows (issue #735): no ssh mode, since Sano's compute nodes have no home directory for its key (L-1.16); host-dialed and direct are taken
  # (direct is no profile value, so ReadProfile skips it, and the first study dials Sano in it), and the Provider's own staging directory.
  case $name in
    alpha-sano-*|beta-sano-*)
      if [ "${mode:-}" = ssh ]; then
        say "live-checks: $name does not run in ssh mode (LIVE_DIALHOME_MODE=host-dialed or direct): Sano's compute nodes have no home directory, where ssh mode's agent reads its key"; bad=1
      fi
      # In direct mode the front's dial-home listen address is needed as well as the address the jobs dial (the address is checked below): the row's live
      # world refuses a direct run with no listener, but only after Slurm was contacted and the binaries were built (PR 792's review).
      if [ "${mode:-}" = direct ] && [ -z "${S[LIVE_DIALHOME_LISTEN]:-}" ]; then
        say "live-checks: $name in direct mode needs LIVE_DIALHOME_LISTEN, the front's dial-home listen address on this host, beside LIVE_DIALHOME_ADDR"; bad=1
      fi
      check_sano_settings || bad=1 ;;
  esac
  # The baseline row (issue #764): LLMLab's credentials for its managed Provider, #768's generator binary, and the optional switch and phases.
  case $name in
    beta-sano-llmlab-baseline|beta-athena-now-llmlab-baseline) check_baseline_settings || bad=1 ;;
  esac
  if [ "$host_dialed" = 1 ]; then
    # No address and no key: the host dials the jobs through the login node (HBEP-6, Dial-home modes). An
    # address that is set is refused, so a row cannot read as if it had one.
    [ -z "${S[LIVE_DIALHOME_ADDR]:-}" ] || { say "live-checks: LIVE_DIALHOME_ADDR must not be set in host-dialed mode: the host dials the jobs, so the mode has no address"; bad=1; }
  else
    alpha_need LIVE_DIALHOME_ADDR && { [[ ${S[LIVE_DIALHOME_ADDR]} =~ ^[A-Za-z0-9._-]+:[0-9]{1,5}$ ]] || { say "live-checks: LIVE_DIALHOME_ADDR must be host:port"; bad=1; }; }
  fi
  # The pinned binaries' layout, checked here for every row that starts the stack, before the slot is read and before any build
  # (issue #444; the science agent's ruling on #145, 12 Nov 2026): a wrong directory is a refusal (exit 3) that names the setting.
  check_bin_dir || bad=1
  return $bad
}

# ---------------------------------------------------------------- the cluster

OUT=""
ACTIVE_HOST=""      # the host of the cluster test in flight, for cleanup
ACTIVE_STAGING=""   # the staging root of its Provider, as the login node expands it (save_agent_logs)
JOBID=""            # the real-engine job this run submitted
CHILD=""
INTERRUPTED=""
RUN_FD=""

# remote <host>: runs the script on stdin on the host's login node, one ssh call at a time per host.
# stderr goes to the private remote log: it can name the account.
remote() {
  flock -o -w 600 "${S[LIVE_LOCK_DIR]}/$1.lock" timeout 300 ssh -o BatchMode=yes "$1" 'bash -s' 2>>"$OUT/remote.log"
}

# preamble <var> <value>...: assignments for the head of a remote script, quoted.
preamble() { local k; while [ $# -ge 2 ]; do k=$1; printf '%s=%q\n' "$k" "$2"; shift 2; done; }

# has_line <text> <line>: whether the line is one of the text's lines, exactly. A string test and no pipeline:
# under pipefail, printf ... | grep -q failed whenever grep stopped at a match while printf was still writing
# (bash writes its standard output a line at a time), and the SIGPIPE that killed printf read as "no match",
# silently (#213).
has_line() { case $'\n'$1$'\n' in *$'\n'"$2"$'\n'*) return 0 ;; esac; return 1; }

# queue_jobs <host>: the user's hb- jobs, one "id|name|partition" per line.
# Returns 1 when squeue could not be read, so an unreadable queue is never taken for an empty one.
queue_jobs() { # id|name|partition lines
  local reply
  reply=$(remote "$1" <<'EOS'
out=$(squeue --me -h -o '%i|%j|%P') || { echo "squeue=failed"; exit 0; }
echo "squeue=ok"
printf '%s\n' "$out" | grep '|hb-' || true
EOS
  ) || return 1
  # The marker line, wherever it sits: a login banner can come before it.
  has_line "$reply" 'squeue=ok' || return 1
  printf '%s\n' "$reply" | sed -n '/^squeue=ok$/,$p' | tail -n +2 | grep -E '^[0-9][0-9_+]*\|hb-[A-Za-z0-9._-]*\|[A-Za-z0-9._-]+$' || true
}

# slot_jobs <host> <token>: how many of the user's jobs sit in the slot, or "unknown".
slot_jobs() {
  local reply n
  reply=$({ preamble SLOT "$2"; cat <<'EOS'
out=$(squeue --me -h -o '%q|%P') || { echo "slot_jobs=unknown"; exit 0; }
printf '%s\n' "$out" | awk -F'|' -v s="$SLOT" '$1==s||$2==s{n++} END{print "slot_jobs=" n+0}'
EOS
  } | remote "$1") || { echo unknown; return; }
  n=$(printf '%s\n' "$reply" | sed -n 's/^slot_jobs=\([0-9][0-9]*\)$/\1/p' | head -1)
  echo "${n:-unknown}"
}

slurm_mem() {
  case $1 in
    *Gi) echo "$(( ${1%Gi} * 1024 ))M" ;;
    *Mi) echo "${1%Mi}M" ;;
    *M) echo "$1" ;;
    *) return 1 ;;
  esac
}

# shape_opts <name>: the scheduler options of the test, as the real job would pass them.
shape_opts() {
  local n=$1 o
  o="-p ${PARTITION[$n]}"
  [ "${QOS[$n]}" = - ] || o="$o -q ${QOS[$n]}"
  o="$o -N 1 --ntasks=1 -c ${CPUS[$n]} --mem=$(slurm_mem "${MEM[$n]}")"
  [ "${GPUS[$n]}" = 0 ] || o="$o --gres=gpu:${GPUS[$n]}"
  o="$o -t ${TLIMIT[$n]}"
  [ "${EXTRA[$n]}" = - ] || o="$o ${EXTRA[$n]}"
  echo "$o --no-requeue"
}

fmt_wait() {
  local s=$1
  if [ "$s" -le 0 ]; then say "now"; return; fi
  printf '%dd %dh %dm\n' $((s/86400)) $((s%86400/3600)) $((s%3600/60))
}

# estimate <name>: prints the queue estimate from sbatch --test-only. Nothing from the reply reaches the screen
# but a count and a label; sbatch's own text goes to <name>-estimate.log in the private output directory. Returns
# 0 for an estimate or for none (sbatch accepted the shape and gave no start time), 2 when the scheduler REJECTED the
# shape (sbatch exited non-zero: a site minimum, an account or partition it does not accept), 1 when the cluster
# could not be reached. A rejection is not an unavailable estimate: the run does not go on (run_cluster).
# The start is asked for as epoch seconds (SLURM_TIME_FORMAT=%s, the form #661's probe read), which names no zone. The default
# form is the scheduler's local time with no zone marker (Europe/Warsaw on Sano), and `date -d` on the login node read it in the
# shell's zone, which there was not the scheduler's: every Sano estimate was off by the offset (+1 h in winter). A site that
# ignores the variable prints the default form, and that is still read in the shell's zone, as before.
estimate() {
  local n=$1 acct reply rc wait_s
  acct=${S[${ACCTKEY[$n]}]}
  reply=$({ preamble ACCOUNT "$acct" SHAPE_OPTS "$(shape_opts "$n")"; cat <<'EOS'
out=$(SLURM_TIME_FORMAT=%s sbatch --test-only -A "$ACCOUNT" $SHAPE_OPTS --wrap true 2>&1); echo "rc=$?"
echo "sbatch-text-begin"; printf '%s\n' "$out"; echo "sbatch-text-end"
ts=$(printf '%s\n' "$out" | sed -n 's/.* to start at \([0-9T:-]*\) .*/\1/p' | head -1)
if [ -n "$ts" ]; then
  now=$(date +%s)
  case $ts in
    *[!0-9]*) at=$(date -d "$ts" +%s 2>/dev/null) ;;
    *) at=$ts ;;
  esac
  case $at in ''|*[!0-9]*) echo "wait_s=unknown" ;; *) echo "wait_s=$((at-now))" ;; esac
else
  echo "wait_s=none"
fi
EOS
  } | remote "${HOST[$n]}") || { say "$n: queue estimate: the cluster could not be reached"; return 1; }
  rc=$(printf '%s\n' "$reply" | sed -n 's/^rc=\([0-9][0-9]*\)$/\1/p' | head -1)
  wait_s=$(printf '%s\n' "$reply" | sed -n 's/^wait_s=\(-\{0,1\}[0-9][0-9]*\)$/\1/p' | head -1)
  printf '%s\n' "$reply" | sed -n '/^sbatch-text-begin$/,/^sbatch-text-end$/p' >"$OUT/$n-estimate.log"
  if [ "${rc:-1}" != 0 ]; then
    say "$n: queue estimate: the scheduler REJECTED the shape (sbatch --test-only exit ${rc:-unknown}; its text is in the private log in the output directory)"
    return 2
  elif [ -n "$wait_s" ]; then
    say "$n: queue estimate: a start in about $(fmt_wait "$wait_s")"
  else
    say "$n: queue estimate: none (sbatch --test-only accepted the shape and gave no start time)"
  fi
}

# cancel_ids <host> <ids...>: scancel each id; prints how many were cancelled.
cancel_ids() {
  local host=$1 ids reply
  shift
  [ $# -gt 0 ] || { echo 0; return; }
  ids="$*"
  reply=$({ preamble IDS "$ids"; cat <<'EOS'
for i in $IDS; do
  case $i in ''|*[!0-9_+]*) continue ;; esac
  if scancel "$i" >/dev/null 2>&1; then echo cancelled=1; else echo cancelled=0; fi
done
EOS
  } | remote "$host") || { echo 0; return; }
  printf '%s\n' "$reply" | grep -c '^cancelled=1$' || true
}

# OWN_PREFIX: the tag prefix of the stack rows' jobs (alpha-*, tunnel-hour-*; issue #245, review of PR 255, B3). The
# script draws a run ID for each such row before it runs the test (new_run_id) and passes it on
# (HPCBURST_ALPHA_RUN_ID); the test names its Provider after it, and the controller names every Allocation after its
# Provider, so every job the controller submits for the run has a name that starts with "hb-alpha-<run ID>-". The cleanup owns a job of that prefix whether
# or not the test wrote its tag down: a tag the watch never delivered, or a write that failed, leaves no job
# behind. The ID is 10 random hex digits, so no other run's job, nor the owner's, has the prefix.
OWN_PREFIX=""
RUN_ID=""

# new_run_id: 10 random lowercase hex digits.
new_run_id() { od -An -N5 -tx1 /dev/urandom | tr -d ' \n'; }

# own_tags: the job names this run submitted (or may have submitted), one per line, from OWN_TAGS_FILE.
# The real-engine run writes its tag there before it submits; a conformance run's test writes each
# Allocation's tag before anything can submit it (job-tags.txt). Only a name of this shape is accepted.
OWN_TAGS_FILE=""
own_tags() {
  [ -n "$OWN_TAGS_FILE" ] && [ -f "$OWN_TAGS_FILE" ] || return 0
  grep -E '^hb-[A-Za-z0-9._-]{1,60}$' "$OWN_TAGS_FILE" 2>/dev/null | sort -u || true
}

# owned_present <queue listing> <tags>: the IDs in the listing (id|name|partition lines) that this run owns,
# one per line: a job named by one of the tags, a job whose name has the run's own prefix (OWN_PREFIX), or the job
# ID the run was given.
owned_present() {
  local now=$1 tags=$2 id name
  while IFS='|' read -r id name _; do
    [ -n "$id" ] || continue
    if { [ -n "$tags" ] && has_line "$tags" "$name"; } || { [ -n "$JOBID" ] && [ "$id" = "$JOBID" ]; } ||
      { [ -n "$OWN_PREFIX" ] && [ "${name#"$OWN_PREFIX"}" != "$name" ]; }; then echo "$id"; fi
  done <<<"$now"
}

# unresolved_tags: the tags the test said it could not resolve (an ambiguous submission: the job may still
# register), one per line, from unresolved.txt in the run's record directory.
unresolved_tags() {
  [ -n "$REC_DIR" ] && [ -f "$REC_DIR/unresolved.txt" ] && [ ! -L "$REC_DIR/unresolved.txt" ] || return 0
  grep -E '^hb-[A-Za-z0-9._-]{1,60}$' "$REC_DIR/unresolved.txt" 2>/dev/null | sort -u || true
}

# clean_cluster: cancels what this run owns, then checks. Ownership is this run's own: the job ID it was
# given (real-engine), and the jobs named by a tag it wrote down before submitting. A job that merely
# appeared in the same partition is never touched: the owner's controller or a manual run does not take
# this script's lock. The owned tags are matched again on EVERY poll, not only in the first snapshot: a
# submission whose reply was lost can register at any time, and a held job does not run out its time limit,
# so one that registers after the first look would sit in the queue for ever. The queue counts as clear only
# after CLEAN_QUIET_POLLS polls in a row with no owned job (bounded by CLEAN_MAX_POLLS), and a run with
# unresolved submissions waits CLEAN_UNRESOLVED_POLLS polls more. "Left behind" is the owned jobs in the
# last listing, so it is never 0 while one is there. The known ID is cancelled even when squeue cannot be
# read; the failed verification is reported apart, and the EXIT trap tries once more. Idempotent; sets
# CLEAN_LEFT.
CLEAN_LEFT=0
CLEAN_SEEN=0       # 1 when the last listing showed an owned job; CLEAN_LEFT is also 1 when the queue could not be read at all (#300)
CLEAN_TRIES=0
TEST_STOPPED=0     # 1 when a test binary was stopped (timeout, signal, panic) instead of finishing
clean_cluster() {
  [ -n "$ACTIVE_HOST" ] || return 0
  local host=$ACTIVE_HOST now="" tags present id new again cancelled=0 left=0 readable=1 quiet=0 polls=0 sent=" " unres need stopped window=0 quiet_since=0 began hard
  CLEAN_TRIES=$((CLEAN_TRIES+1))
  tags=$(own_tags)
  unres=$(unresolved_tags)
  need=$CLEAN_QUIET_POLLS
  [ -z "$unres" ] || need=$((CLEAN_QUIET_POLLS+CLEAN_UNRESOLVED_POLLS))
  # A run that was stopped (a timeout, a signal, a panic) never got to say what it could not settle: every owned
  # tag counts as unresolved, and an interrupt at any time does too.
  stopped=0
  if { [ "$TEST_STOPPED" = 1 ] || [ -n "$INTERRUPTED" ]; } && { [ -n "$tags" ] || [ -n "$JOBID" ] || [ -n "$OWN_PREFIX" ]; }; then
    stopped=1; need=$((CLEAN_QUIET_POLLS+CLEAN_UNRESOLVED_POLLS))
  fi
  # The submission window: the extended wait is also a time, not only a count of polls, so that a poll that is quick cannot shorten it.
  if [ "$stopped" = 1 ] || [ -n "$unres" ]; then window=$CLEAN_WINDOW_SECONDS; fi
  began=$(date +%s)
  hard=$((window + CLEAN_MAX_POLLS * (CLEAN_POLL_SECONDS > 0 ? CLEAN_POLL_SECONDS : 1)))
  while :; do
    polls=$((polls+1))
    now=$(queue_jobs "$host") || { readable=0; break; }
    present=$(owned_present "$now" "$tags")
    if [ -z "$present" ]; then
      quiet=$((quiet+1)); left=0
      [ "$quiet_since" -ne 0 ] || quiet_since=$(date +%s)
    else
      quiet=0; quiet_since=0; new=""; again=""; left=0
      for id in $present; do
        left=$((left+1))
        case "$sent" in *" $id "*) again="$again $id" ;; *) new="$new $id"; sent="$sent$id " ;; esac
      done
      # shellcheck disable=SC2086
      [ -z "$new" ] || cancelled=$((cancelled + $(cancel_ids "$host" $new)))
      # A job still listed after its cancel (completing, or a cancel that failed) is cancelled again, not counted again.
      # shellcheck disable=SC2086
      [ -z "$again" ] || cancel_ids "$host" $again >/dev/null
    fi
    if [ "$quiet" -ge "$need" ] && { [ "$window" -le 0 ] || [ $(($(date +%s) - quiet_since)) -ge "$window" ]; }; then break; fi
    # Without the window the polls are bounded by their count; with it by the time, a job that is cancelled and listed again then ending it as left behind.
    if [ "$window" -le 0 ]; then [ "$polls" -lt "$CLEAN_MAX_POLLS" ] || break
    else [ $(($(date +%s) - began)) -lt "$hard" ] || break; fi
    sleep "$CLEAN_POLL_SECONDS"
  done
  if [ "$readable" = 0 ]; then
    # The known ID is cancelled even though the queue cannot be read.
    [ -z "$JOBID" ] || [ "$polls" -gt 1 ] || cancelled=$(cancel_ids "$host" "$JOBID")
    say "cleanup: the queue could not be read, so the cleanup could not look for this run's jobs by tag or confirm a cancel (cancelled $cancelled known job(s)); check the queue by hand"
    CLEAN_LEFT=1
    [ "$CLEAN_TRIES" -lt 2 ] || ACTIVE_HOST=""
    return 1
  fi
  [ -z "$unres" ] || say "cleanup: waited for $(printf '%s\n' "$unres" | wc -l) unresolved submission(s) the test could not settle"
  [ "$stopped" != 1 ] || say "cleanup: the test was stopped before it finished, so a submission in flight may still register; waited for it"
  say "cleanup: left behind $left (cancelled $cancelled)"
  [ "$left" -eq 0 ] || { CLEAN_LEFT=1; CLEAN_SEEN=1; }
  ACTIVE_HOST=""
  return 0
}

# clean_abs_path <path>: whether the path is absolute and plain: no "." or ".." segment, no doubled slash, no trailing slash, only the characters
# a staging path has. A remote removal takes no path but such a one.
clean_abs_path() {
  local p=$1
  case $p in /*) ;; *) return 1 ;; esac
  case $p in */ | *//*) return 1 ;; esac
  case "$p/" in */./* | */../*) return 1 ;; esac
  printf '%s\n' "$p" | grep -q -E -x '/[A-Za-z0-9._/-]+'
}

# release_run_allocations <state dir>: the run's Allocations, released and gone BEFORE its own stack is stopped, as the test's own close does it once
# the verdict is recorded (internal/alpha, allocsleft.go): the run's deployments, then its Allocations, deleted directly, with no drain. A stopped run
# recorded nothing more to judge. An Allocation's files at the provider, its staging directory with its credential, go in its delete path: the Provider's
# controller cancels its job, keeps its accounting, removes the files, then lifts the finalizer (HBEP-4). A down while one is in that path, or never
# released, stops the controllers first, and the run's stack is thrown away, so nothing would remove them after. So it deletes every ModelDeployment of
# the stack (the stack is the run's own), then every Allocation, and waits, up to ALLOCATIONS_GONE_SECONDS, until no Allocation is left in the stack's
# API, deleting them again on each read while any is left: one the lifecycle
# controller provisioned before it saw its deployment go goes too. The bound is the longest of the rows' (internal/alpha, MaxAllocationsGoneWait: each
# profile's KillWait, an epilog's minute and its lostGrace, or its inflightWindow, whichever is longer, and a minute; hack/livechecks compares them), so
# that it holds whichever row was stopped. kubectl is the stack's own k3s from LIVE_BIN_DIR, each call bounded, with
# K3S_DATA_DIR and KUBECONFIG set to the stack's own state directory: never the host's (a bare k3s reads /etc/rancher/k3s/config.yaml) and never another
# API. Its output stays in the record directory. Returns 1, saying an Allocation's files may be left at the provider, with a count and never a name, when
# one remained at the bound, the API could not be read, a delete failed, or the stack's k3s or kubeconfig is not there; the stack is stopped all the same.
ALLOCATIONS_GONE_SECONDS=${LIVE_ALLOCATIONS_GONE_SECONDS:-420}
ALLOCATIONS_POLL_SECONDS=${LIVE_ALLOCATIONS_POLL_SECONDS:-5}
stack_kubectl() { # <state dir> <kubectl argument>...
  local st=$1
  shift
  K3S_DATA_DIR="$st/data" KUBECONFIG="$st/kubeconfig" timeout --kill-after=5 30 "${S[LIVE_BIN_DIR]}/k3s-1.36.5/k3s" kubectl "$@"
}
release_run_allocations() {
  local st=$1 log="$REC_DIR/stack-release.log" began out left
  if [ -z "${S[LIVE_BIN_DIR]:-}" ] || [ ! -x "${S[LIVE_BIN_DIR]}/k3s-1.36.5/k3s" ] || [ ! -f "$st/kubeconfig" ] || [ -L "$st/kubeconfig" ]; then
    say "cleanup: the run's Allocations could not be released before its stack was stopped (the stack's k3s or its kubeconfig is not there), so an Allocation's files may be left at the provider: check the staging directory by hand"
    return 1
  fi
  # The deployments first, so that the lifecycle controller provisions nothing in place of an Allocation deleted next.
  if ! stack_kubectl "$st" delete modeldeployments.hpcburst.groundnuty.github.io --all --all-namespaces --wait=false >>"$log" 2>&1; then
    say "cleanup: the run's deployments could not be deleted through its stack's API before the stack was stopped (the output is in the record directory), so an Allocation's files may be left at the provider: check the staging directory by hand"
    return 1
  fi
  began=$(date +%s)
  while :; do
    if ! stack_kubectl "$st" delete allocations.hpcburst.groundnuty.github.io --all --all-namespaces --wait=false >>"$log" 2>&1; then
      left=unknown # a delete that failed releases nothing
    elif out=$(stack_kubectl "$st" get allocations.hpcburst.groundnuty.github.io --all-namespaces -o name 2>>"$log"); then
      left=$(printf '%s\n' "$out" | grep -c . || true)
      if [ "$left" -eq 0 ]; then
        say "cleanup: the run's deployments and then its Allocations were deleted, and the Allocations are gone, their files removed at the provider, before its stack was stopped"
        return 0
      fi
    else
      left=unknown # a read that failed tells nothing
    fi
    [ $(($(date +%s) - began)) -lt "$ALLOCATIONS_GONE_SECONDS" ] || break
    sleep "$ALLOCATIONS_POLL_SECONDS"
  done
  if [ "$left" = unknown ]; then
    say "cleanup: the run's Allocations could not be deleted or read through its stack's API before the stack was stopped (the output is in the record directory), so an Allocation's files may be left at the provider: check the staging directory by hand"
  else
    say "cleanup: $left of the run's Allocations remained ${ALLOCATIONS_GONE_SECONDS}s after they were deleted, so an Allocation's files may be left at the provider: its stack is stopped all the same; check the staging directory by hand"
  fi
  return 1
}

# save_agent_logs: before the release deletes the run's Allocations, and with them their directories at the provider, which hold their agents' logs,
# each run Allocation's agent log is copied into the record directory's evidence directory, as the test's own close keeps the logs of a run that recorded no
# PASS (internal/alpha, keepAgentLogs); a stopped run recorded nothing, so its logs are always kept. The log is the job's standard error,
# <staging>/alloc/<tag>/job.err (agentapi.AllocationDir, agentapi.JobErrorName), its first AGENT_LOG_MAX bytes, read over the run's own host (remote), one
# tag at a time, into evidence/agent-<n>.log, mode 600. The tags are the run's own (own_tags, each written down before its submission); the staging root
# is the run's Provider's (ACTIVE_STAGING: the Sano rows' own directory, else the profile's $SCRATCH), expanded on the login node. A log that is not there
# (a job that never started) is skipped; one that cannot be read is counted and said, and the release goes on: the evidence is best effort, the files are not.
AGENT_LOG_MAX=4194304
save_agent_logs() {
  local tags tag n=0 saved=0 absent=0 failed=0 rc root dst f
  [ -n "$ACTIVE_HOST" ] && [ -n "$REC_DIR" ] || return 0
  tags=$(own_tags)
  [ -n "$tags" ] || return 0
  root=${ACTIVE_STAGING:-}
  # The root goes into the remote script as text: an absolute path, or one that starts with a variable the login node expands, of safe characters.
  if ! printf '%s\n' "$root" | grep -q -E -x '(\$[A-Za-z_][A-Za-z0-9_]*)?(/[A-Za-z0-9._/-]*)?' || [ -z "$root" ] || case "$root/" in */../*) true ;; *) false ;; esac; then
    say "cleanup: the run's agent logs could not be kept before its Allocations' release: the run's staging root is not a plain path"
    return 0
  fi
  dst="$REC_DIR/evidence"
  mkdir -p "$dst" && chmod 700 "$dst" || { say "cleanup: the run's agent logs could not be kept: the evidence directory could not be made"; return 0; }
  for tag in $tags; do
    n=$((n+1)); f="$dst/agent-$n.log"
    rc=0
    remote "$ACTIVE_HOST" >"$f" <<EOS || rc=$?
root="$root"
$(preamble tag "$tag" max "$AGENT_LOG_MAX")
p="\$root/alloc/\$tag/job.err"
if [ -r "\$p" ]; then head -c "\$max" -- "\$p"; else exit 3; fi
EOS
    case $rc in
      0) chmod 600 "$f"; saved=$((saved+1)) ;;
      3) rm -f "$f"; absent=$((absent+1)) ;;
      *) rm -f "$f"; failed=$((failed+1)) ;;
    esac
  done
  say "cleanup: kept $saved agent log(s) of the run's Allocations in the record directory before their release ($absent not there; $failed could not be read)"
}

# stop_run_stack: the run's own stack, stopped BEFORE its jobs are cancelled (the review of PR 809, point 1). The launcher detaches its supervisor, so a test that a
# timeout or a signal stopped never ran its Go cleanup, and the run's controller is still running: it can submit another job, and reopen relays, after the cancel by
# tag. The test wrote the stack's state directory to its record directory before it started the stack (internal/alpha, StackStateFile: "state=<dir>/st"); it is read as
# a regular file, held to a plain absolute path ending in /st, and `hpcburst down --state-dir` of the run's own build is run on that directory alone, with a bound, and
# waited for. A directory that is not there is a stack the test removed itself: nothing is running. Before the down, the run's deployments and then its
# Allocations are deleted directly, and the Allocations waited for (release_run_allocations).
# The down's own output stays in the record directory. Returns 1 when the stack could not be stopped, or an Allocation's files may be left at the provider, which fails
# the row. Idempotent.
STACK_STOPPED=0
STACK_DOWN_SECONDS=${LIVE_STACK_DOWN_SECONDS:-200}
stop_run_stack() {
  local f="${REC_DIR:+$REC_DIR/stack-state-dir}" st bin released=0
  [ "$STACK_STOPPED" = 0 ] || return 0
  [ -n "$f" ] && [ -f "$f" ] && [ ! -L "$f" ] || return 0
  st=$(sed -n 's/^state=//p' "$f" | head -n 1)
  if ! clean_abs_path "$st" || [ "${st##*/}" != st ]; then
    say "cleanup: the run's stack was named by a path that is not a plain absolute <directory>/st; nothing was stopped, so its controller may still be running: stop it by hand"
    return 1
  fi
  if [ ! -e "$st" ]; then STACK_STOPPED=1; return 0; fi
  bin=${ALPHA_BUILD_DIR:+$ALPHA_BUILD_DIR/bin/hpcburst}
  if [ -z "$bin" ] || [ ! -x "$bin" ]; then
    say "cleanup: the run's stack could not be stopped: the run's hpcburst build is not there, so its controller may still be running: stop it by hand"
    return 1
  fi
  # The evidence first: the release deletes the Allocations' directories, which hold the agents' logs.
  save_agent_logs
  release_run_allocations "$st" || released=1
  if timeout --kill-after=10 "$STACK_DOWN_SECONDS" "$bin" down --state-dir "$st" >"$REC_DIR/stack-down.log" 2>&1; then
    STACK_STOPPED=1
    say "cleanup: the run's own stack was stopped (hpcburst down) before its jobs were cancelled"
    return "$released"
  fi
  say "cleanup: hpcburst down could not stop the run's stack (it failed or passed its bound of ${STACK_DOWN_SECONDS}s; its output is in the record directory), so its controller may still be running and may submit a job after the cancel: stop it by hand"
  return 1
}

# clean_test_agent: the bulk row's staged shipped agent (issue #521, option (A); the science agent's condition 2), when its test was stopped before
# it removed it itself: the test wrote the staging root it resolved and the directory's exact cluster path to its record directory's test-agent-dir
# (internal/alpha, TestAgentDirFile; "staging=<root>" and "dir=<path>") before staging, and deletes that file once its own removal has run. Both
# must be plain absolute paths (clean_abs_path), and the directory exactly <root>/test-agent/<64 hex> under the root the run recorded: never a
# glob, a parent, or a path that climbs. It is removed by that path alone, and a directory whose agent is still there is named, by its digest's
# first 12 hex, never its path. Returns 1 when it could not remove it.
clean_test_agent() {
  local f="${REC_DIR:+$REC_DIR/test-agent-dir}" d staging leaf reply short
  [ -n "$f" ] && [ -f "$f" ] && [ ! -L "$f" ] || return 0
  staging=$(sed -n 's/^staging=//p' "$f" | head -n 1)
  d=$(sed -n 's/^dir=//p' "$f" | head -n 1)
  leaf=${d##*/}
  short=${leaf:0:12}
  if ! clean_abs_path "$staging" || ! clean_abs_path "$d" || ! [[ $leaf =~ ^[0-9a-f]{64}$ ]] || [ "$d" != "$staging/test-agent/$leaf" ]; then
    say "cleanup: the bulk row's staged shipped agent was named by a path that is not <staging>/test-agent/<digest> under the staging root the run recorded; nothing was removed; check the staging directory by hand"
    return 1
  fi
  if [ -z "$ACTIVE_HOST" ]; then
    say "cleanup: the bulk row's staged shipped agent test-agent/$short… could not be removed: the run's host is not known; remove it by hand"
    return 1
  fi
  reply=$(remote "$ACTIVE_HOST" <<EOS
$(preamble d "$d")
rm -rf -- "\$d"
if test -f "\$d/hb-agent"; then echo "test-agent=left"; else echo "test-agent=gone"; fi
EOS
  ) || reply=""
  if has_line "$reply" 'test-agent=gone'; then
    rm -f "$f"
    say "cleanup: removed the bulk row's staged shipped agent test-agent/$short…, which its stopped test had left"
    return 0
  fi
  say "cleanup: the bulk row's staged shipped agent test-agent/$short… remains after its removal; remove it by hand"
  return 1
}

on_signal() { INTERRUPTED=1; }
on_exit() {
  local rc=$?
  stop_run_stack || rc=1
  clean_test_agent || rc=1
  if [ -n "$ACTIVE_HOST" ]; then clean_cluster || rc=1; [ "$CLEAN_LEFT" -eq 0 ] || rc=1; fi
  [ -z "${CONTROL_DIR:-}" ] || rm -rf "$CONTROL_DIR"
  exit "$rc"
}

# wait_child [steps]: waits for CHILD; a signal to this script stops it: TERM, then KILL after steps of 0.2 s
# (default 50, ten seconds). Sets CHILD_RC.
wait_child() {
  local i
  CHILD_RC=0
  wait "$CHILD" || CHILD_RC=$?
  if [ -n "$INTERRUPTED" ]; then
    kill -TERM "$CHILD" 2>/dev/null
    for i in $(seq 1 "${1:-50}"); do kill -0 "$CHILD" 2>/dev/null || break; sleep 0.2; done
    kill -KILL "$CHILD" 2>/dev/null
    wait "$CHILD" 2>/dev/null
    CHILD_RC=130
  fi
  # A test that ends with any status but 0 (it finished) or 1 (it failed by its own verdict) was stopped: the
  # timeout (124), a signal, a panic. Its sbatch may be in flight, so the cleanup waits for late registrations.
  case $CHILD_RC in 0|1) ;; *) TEST_STOPPED=1 ;; esac
  CHILD=""
}

# ---------------------------------------------------------------- results

# not_run_verdict <name> <rc> <failed> <skipped> <named result>: the NOT RUN protocol (see the header). True only for
# a cluster row (every one submits jobs, so a queue can keep any of them waiting, whichever bound it has: a start wait,
# a wait in the queue, or a tunnel row's deployment end; the science agent's ruling of 8 Nov 2026, #272) whose test
# skipped once at the top level with no failure, exit status 0 and the marker, a regular file (not a link) in this
# run's record directory. Anything else is not a NOT RUN: a local row has no queue to wait in, and a skip with no
# marker, a marker beside a failure or a skipped subtest, and a marker that is a link are all failures. So is a marker
# that names a deployment's first end on a row that has none (only a tunnel row has that bound), and one that names a
# second job on a row of one.
not_run_verdict() {
  local n=$1 rc=$2 failed=$3 skipped=$4 named=$5
  [ "$named" = SKIP ] && [ "$rc" = 0 ] && [ "$failed" = 0 ] && [ "$skipped" = 1 ] || return 1
  [ -n "$REC_DIR" ] && [ -f "$REC_DIR/not-run.txt" ] && [ ! -L "$REC_DIR/not-run.txt" ] || return 1
  ! finding_present || return 1 # a FINDING's marker beside a skip is no NOT RUN: the run is a failure
  [ -n "${HOST[$n]:-}" ] || return 1
  ! second_job_marker || [ "${MOSTJOBS[$n]:-1}" -ge 2 ] || return 1
  ! warm_marker || case $n in alpha-athena-now-serve|alpha-athena-now-nooverlap|alpha-sano-serve) true ;; *) false ;; esac || return 1
  ! glibc_marker || case $n in beta-athena-now-router|beta-helios-now-router) true ;; *) false ;; esac || return 1
  ! keeper_marker || [ "$n" = beta-athena-now-keeper ] || return 1
  ! invalid_marker || [ "$n" = beta-athena-now-bulk ] || return 1
  ! baseline_invalid_marker || case $n in beta-sano-llmlab-baseline|beta-athena-now-llmlab-baseline) true ;; *) false ;; esac || return 1
  ! staged_image_marker || [ "$n" = beta-athena-now-bulk ] || return 1
  ! keeper_ended_marker || [ "$n" = beta-athena-now-keeper ] || return 1
  ! slot_marker || [ "$n" = alpha-athena-now-nooverlap ] || return 1
  ! lead_marker || case $n in alpha-athena-handover|alpha-helios-nooverlap|alpha-athena-now-nooverlap|alpha-sano-handover) true ;; *) false ;; esac || return 1
  ! long_marker || case $n in tunnel-hour-*) true ;; *) false ;; esac || return 1
  ! first_end_marker || case $n in tunnel-hour-*|alpha-sano-serve|alpha-sano-model-nanbeige|alpha-sano-model-inkling|alpha-sano-operator-commands|alpha-sano-serving-window|alpha-sano-shared-gpu|beta-sano-llmlab-baseline) true ;; *) false ;; esac
}

# row_a_marker: the run's NOT RUN marker says a plgrid-now row's run that did start was not put to the test (internal/alpha,
# NotRunNote; issue #376): a warm start an agent's own log did not show (row A's, or either job of row B's), or row B's slot taken
# by a job that is not the run's. Each is a NOT RUN of a run whose other checks passed, and not_run_verdict holds each to the rows
# that have it.
row_a_marker() { warm_marker || slot_marker; }
warm_marker() { grep -q "the agent's own log did not show the warm start" "$REC_DIR/not-run.txt" 2>/dev/null; }
# glibc_marker: the run's NOT RUN marker says the compute node's glibc is older than the 2.30 Envoy needs (internal/alpha, NotRunNote,
# GlibcTooOldError; issue #521): the router row's. glibc_reason is the version it carries in parentheses, "glibc 2.28", as row_a_reason
# reads it, and nothing else of the node.
glibc_marker() { grep -q "the compute node's glibc is older than the 2.30 Envoy needs" "$REC_DIR/not-run.txt" 2>/dev/null; }
# invalid_marker: the marker says the bulk row's run has no saturation witness, so its reading measures nothing (internal/alpha, ErrInvalid and
# InvalidNote; the science agent's ruling on #521): an INVALID, not a NOT RUN, which not_run_verdict holds to that row and judge prints as INVALID.
invalid_marker() { grep -q "the run has no saturation witness, so its reading measures nothing" "$REC_DIR/not-run.txt" 2>/dev/null; }
# baseline_invalid_marker: the marker says the baseline row's run measured nothing (internal/alpha, ErrBaselineInvalid and BaselineInvalidNote; issue #764): a
# failed request LLMLab answered, a cap that never bound, a 503 in the detach phase, an engine whose KV is below the cap's need. An INVALID, not a NOT RUN, which
# not_run_verdict holds to that row and judge prints as INVALID.
baseline_invalid_marker() { grep -q "the baseline run's reading is invalid, so it measures nothing" "$REC_DIR/not-run.txt" 2>/dev/null; }
# baseline_nojob_marker: the same marker says P0 ended the run before any job was submitted (internal/alpha, BaselineInvalidNoJobNote; the review of PR 809, point 6): no job
# started and no slot was spent, so the console says so and never that a job ran.
baseline_nojob_marker() { grep -q "P0 ended it before any job was submitted, so no job started and no slot was spent" "$REC_DIR/not-run.txt" 2>/dev/null; }
# finding_marker: the bulk row's FINDING marker beside its passing test (internal/alpha, ErrFinding and FindingNote; #584): a regular file, not a
# link, in this run's record directory, in its fixed words. finding_present is any file of that name, which judge holds to the bulk row alone.
finding_present() { [ -n "$REC_DIR" ] && { [ -e "$REC_DIR/finding.txt" ] || [ -L "$REC_DIR/finding.txt" ]; }; }
finding_marker() {
  [ -n "$REC_DIR" ] && [ -f "$REC_DIR/finding.txt" ] && [ ! -L "$REC_DIR/finding.txt" ] &&
    grep -q "the bulk path's gap p99 is 30 ms or less below the control's: the layout doesn't protect the streams on this path" "$REC_DIR/finding.txt" 2>/dev/null
}
# staged_image_marker: the marker says the Provider's image for the deployment is not staged with a whole record, so the bulk row's run, whose test
# shim's double stages no image, submitted no job (internal/alpha, ErrNoStagedImage; the science agent's rulings on #579): a NOT RUN of that row alone.
staged_image_marker() { grep -q "the Provider's image for the deployment is not staged with a whole record, and the bulk row's double stages none" "$REC_DIR/not-run.txt" 2>/dev/null; }
# keeper_marker: the run's NOT RUN marker says the deployment's max-model-len does not hold a stream long enough to span a controller restart's outcome
# at the engine's measured rate (internal/alpha, NotRunNote, KeeperStreamTooShortError; issue #521): the keeper row's. keeper_reason is the numbers the
# marker carries in parentheses, as lead_reason reads them, and nothing else.
keeper_marker() { grep -q "does not hold a stream long enough to span a controller restart" "$REC_DIR/not-run.txt" 2>/dev/null; }
# keeper_ended_marker: the run's NOT RUN marker says the keeper row's stream ended before the keeper's outcome and its margin (internal/alpha,
# NotRunNote, KeeperStreamEndedFirstError; the ruling (b) on #543). keeper_ended_reason is the times it carries in parentheses, and nothing else.
keeper_ended_marker() { grep -q "the stream ended before the keeper's outcome and its margin" "$REC_DIR/not-run.txt" 2>/dev/null; }
keeper_ended_reason() {
  local r
  r=$(row_a_reason "the stream ended before the keeper's outcome and its margin")
  if printf '%s\n' "$r" | grep -q -E -x "the outcome at [0-9hms.]+ after the stream opened, the stream's end at [0-9hms.]+, the margin [0-9hms.]+"; then
    printf '%s' "$r"
  else
    printf 'the times could not be read from the marker'
  fi
}
keeper_reason() {
  local r
  r=$(row_a_reason "the deployment's max-model-len does not hold a stream long enough to span a controller restart at the engine's measured rate")
  if printf '%s\n' "$r" | grep -q -E -x 'at [0-9]+ tokens/s with max-model-len [0-9]+ the stream that fits is [0-9hms.]+, under the window of [0-9hms.]+'; then
    printf '%s' "$r"
  else
    printf 'the rate and the context could not be read from the marker'
  fi
}
glibc_reason() {
  local r
  r=$(row_a_reason "the compute node's glibc is older than the 2.30 Envoy needs")
  if printf '%s\n' "$r" | grep -q -E -x 'glibc [0-9]+\.[0-9]+'; then
    printf '%s' "$r"
  else
    printf 'the version could not be read from the marker'
  fi
}
slot_marker() { grep -q "held the one-job slot between the row's two jobs" "$REC_DIR/not-run.txt" 2>/dev/null; }

# row_a_reason <marker words>: the reason in parentheses after the words, as NotRunNote writes it: a warm start's is its
# counts (internal/alpha, WarmUnshownError: no ID, path or name).
row_a_reason() { sed -n -E "s/.*$1 \(([^()]*)\).*/\1/p" "$REC_DIR/not-run.txt" 2>/dev/null | head -1; }

# first_end_marker: the run's NOT RUN marker says its job was still pending a minute before its deployment's first
# end (internal/alpha, NotRunNote): the bound a tunnel row has beside the wait in the queue, which judge names.
first_end_marker() { grep -q "a minute before the deployment's first end" "$REC_DIR/not-run.txt" 2>/dev/null; }

# lead_marker: the run's NOT RUN marker says the lead of the streams across the drain start is under the floor (internal/alpha,
# NotRunNote, LeadFloor; issue #447): no stream long enough to tell a cut from an end fits the deployment's max-model-len at the
# engine's measured rate. The rows that open such a stream have it, and not_run_verdict holds it to them. lead_reason is the
# numbers the marker carries in parentheses (the rate, the context, the lead that fits, the floor), as row_a_reason reads them.
lead_marker() { grep -q "long enough to tell a cut from an end" "$REC_DIR/not-run.txt" 2>/dev/null; }
lead_reason() {
  local r
  r=$(row_a_reason "no stream across the drain start that is long enough to tell a cut from an end fits the deployment's max-model-len at the engine's measured rate")
  if printf '%s\n' "$r" | grep -q -E -x 'at [0-9]+ tokens/s with max-model-len [0-9]+ the lead that fits is [0-9]+s, under the floor of [0-9]+s'; then
    printf '%s' "$r"
  else
    printf 'the rate and the context could not be read from the marker'
  fi
}

# long_marker: the run's NOT RUN marker says the stream that fits the deployment's max-model-len at the engine's measured rate is
# under the floor of the hour's long stream (internal/alpha, NotRunNote, LongFloor; issue #451). The tunnel rows have it, and
# not_run_verdict holds it to them. long_reason is the numbers the marker carries in parentheses, as lead_reason reads them.
long_marker() { grep -q "does not hold a long stream" "$REC_DIR/not-run.txt" 2>/dev/null; }
long_reason() {
  local r
  r=$(row_a_reason "the deployment's max-model-len does not hold a long stream of the length the hour needs at the engine's measured rate")
  if printf '%s\n' "$r" | grep -q -E -x 'at [0-9]+ tokens/s with max-model-len [0-9]+ the stream that fits is [0-9hms.]+, under the floor of [0-9hms.]+'; then
    printf '%s' "$r"
  else
    printf 'the rate and the context could not be read from the marker'
  fi
}

# second_job_marker: the run's NOT RUN marker says its first job ran and its second never started (internal/alpha,
# NotRunNote): the bound a row of two jobs has for its second.
second_job_marker() { grep -q "the first job ran and the second never started" "$REC_DIR/not-run.txt" 2>/dev/null; }

# second_job_bound <name>: the bound of a two-job row's second job, as judge names it. A handover's successor must start by
# its predecessor's drain start; a no-overlap successor pends until its predecessor's lease end frees the GPU, then has the
# row's wait in the queue.
second_job_bound() {
  case $1 in
    alpha-helios-nooverlap) printf "within %s of the first's lease end" "$(fmt_pending "$(pending_max "$1")")" ;;
    # Row B's second job has its own start wait, from its Allocation's creation, once the first has left the slot.
    alpha-athena-now-nooverlap) printf "within its start wait of %s min from its Allocation's creation" "${SWAIT[$1]}" ;;
    *) printf "by the first's drain start" ;;
  esac
}

# judge <name> <log> <rc>: the verdict from the test's verbose log and exit status. A skip is not a pass, at
# any level. Only counts and fixed labels reach the screen: a subtest's name can hold anything.
judge() {
  local n=$1 log=$2 rc=$3 test pass fail skip named late
  test=${TEST[$n]#^}; test=${test%\$}
  pass=$(grep -c -E '^--- PASS: ' "$log" 2>/dev/null); fail=$(grep -c -E '^ *--- FAIL: ' "$log" 2>/dev/null)
  skip=$(grep -c -E '^ *--- SKIP: ' "$log" 2>/dev/null)
  named=$(sed -n -E "s/^--- (PASS|FAIL|SKIP): ${test}( .*)?\$/\\1/p" "$log" 2>/dev/null | head -1)
  say "$n: tests: ${pass:-0} passed, ${fail:-0} failed, ${skip:-0} skipped"
  if [ "$rc" = 130 ]; then say "$n: FAIL (interrupted)"; return 1; fi
  if [ "$rc" = 124 ]; then say "$n: FAIL (timed out)"; return 1; fi
  if not_run_verdict "$n" "$rc" "${fail:-0}" "${skip:-0}" "$named"; then
    NOT_RUN=1
    if invalid_marker; then
      # Exit 3 like a NOT RUN, its own word: the run happened and measured nothing (NOT_RUN=1 carries the exit code).
      say "$n: INVALID (not a NOT RUN: the job started, ran and spent the slot, and the run was put to the test; but it has no saturation witness: a transfer's bytes, time and rate were not measured with its token streams running across the whole of it, so its reading measures nothing; the text to post says which; the run's other checks passed; not a failure, not a pass)"
    elif baseline_invalid_marker && baseline_nojob_marker; then
      # A failed LLMLab P0: INVALID before any GPU submission, with no job and no slot spent (NOT_RUN=1 carries the exit code).
      say "$n: INVALID (not a NOT RUN: P0 ended the run before any job was submitted, so no job started and no slot was spent, and the managed leg's reading measures nothing; the text to post says why; not a failure, not a pass)"
    elif baseline_invalid_marker; then
      # Exit 3 like a NOT RUN, its own word: the run happened, nothing failed, and its reading measures nothing (NOT_RUN=1 carries the exit code).
      say "$n: INVALID (not a NOT RUN: the job started and ran, and the run was put to the test; but its reading measures nothing, whether LLMLab failed a request, the cap never bound, P3 answered a 503 or the engine's KV is below the cap's need; the text to post says which; the run's other checks passed; not a failure, not a pass)"
    elif second_job_marker; then
      say "$n: NOT RUN (the first job ran and the second never started $(second_job_bound "$n"), and was cancelled by its tag; not a failure)"
      late=$(sed -n -E 's/.*ReplacementLate for its deployment: (raised|not raised|unknown);.*/\1/p' "$REC_DIR/not-run.txt" 2>/dev/null | head -1)
      [ -z "$late" ] || say "$n: ReplacementLate for its deployment: $late (information, not a check)"
    elif lead_marker; then
      say "$n: NOT RUN (no stream across the drain start that is long enough to tell a cut from an end fits the deployment's max-model-len at the engine's measured rate: $(lead_reason); the run opened no stream, and its jobs were cancelled by tag; not a failure)"
    elif long_marker; then
      say "$n: NOT RUN (the deployment's max-model-len does not hold a long stream of the length the hour needs at the engine's measured rate: $(long_reason); the hour was not started, and the run's jobs were cancelled by tag; not a failure)"
    elif keeper_ended_marker; then
      say "$n: NOT RUN (the stream ended before the keeper's outcome and its margin: $(keeper_ended_reason); the controller was killed and the run's other checks passed; not a failure)"
    elif staged_image_marker; then
      say "$n: NOT RUN (the Provider's image for the deployment is not staged with a whole record, and the bulk row's test shim stages none: stage it first with alpha-athena-now-stage; no job was submitted; not a failure)"
    elif keeper_marker; then
      say "$n: NOT RUN (the deployment's max-model-len does not hold a stream long enough to span a controller restart at the engine's measured rate: $(keeper_reason); the controller was not killed, and the run's jobs were cancelled by tag; not a failure)"
    elif glibc_marker; then
      posted=
      [ ! -s "$REC_DIR/posts.md" ] || posted="; its text to post, with the version, is written"
      say "$n: NOT RUN (the compute node's glibc is older than the 2.30 Envoy needs ($(glibc_reason)); Envoy cannot run bare there; the run sent no request through the front, and the run's jobs were cancelled by tag$posted; not a failure)"
    elif row_a_marker; then
      if warm_marker; then say "$n: NOT RUN (the agent's own log did not show the warm start: $(row_a_reason "the agent's own log did not show the warm start"); the run's other checks passed; not a failure)"; fi
      if slot_marker; then say "$n: NOT RUN (a job that is not the run's held the one-job slot between the row's two jobs: the owner's own work, left untouched; the run ended its deployment; the run's other checks passed; not a failure)"; fi
    elif [ "${SWAIT[$n]:--}" != - ] && [ "${PKG[$n]}" = internal/alpha ]; then
      say "$n: NOT RUN (a job did not start within ${SWAIT[$n]} min of the deployment's creation, the row's start wait, and was cancelled by its tag; not a failure)"
    elif [ "${SWAIT[$n]:--}" != - ]; then
      say "$n: NOT RUN (a job did not start within ${SWAIT[$n]} min of its acceptance and was cancelled by its tag; not a failure)"
    elif first_end_marker; then
      say "$n: NOT RUN (a job was still pending a minute before its deployment's first end and was cancelled by its tag; not a failure)"
    else
      say "$n: NOT RUN (a job was still pending after $(fmt_pending "$(pending_max "$n")") in the queue and was cancelled by its tag; not a failure)"
    fi
    return 3
  fi
  if [ "$named" = SKIP ]; then say "$n: FAIL (skipped: its gate was not met, so nothing ran)"; return 1; fi
  if [ "${skip:-0}" != 0 ]; then say "$n: FAIL (a subtest was skipped, so part of the run did not happen)"; return 1; fi
  if [ "$rc" = 0 ] && [ "$named" = PASS ] && [ "${fail:-0}" = 0 ]; then
    # Only a cluster row has a record directory of its run: a local row never reads a marker (REC_DIR may be an earlier row's).
    if [ -n "${HOST[$n]:-}" ] && finding_present; then
      if [ "$n" = beta-athena-now-bulk ] && finding_marker; then
        # Exit 5, its own word: the run measured and the criterion is not met (FINDING=1 carries the exit code).
        FINDING=1
        say "$n: FINDING (the run measured, its other checks passed and its saturation witness held, but the bulk path's gap p99 was 30 ms or less below the control's: the layout doesn't protect the streams on this path, and HBEP-6's beta criterion is not met; the text to post gives the three numbers; not a pass, not a failure)"
        return 5
      fi
      say "$n: FAIL (a FINDING marker on a row that has no FINDING, or not in the bulk row's words)"
      return 1
    fi
    say "$n: PASS"; return 0
  fi
  [ "${fail:-0}" = 0 ] || say "$n: ${fail} test(s) failed; their names are in the log in the output directory"
  say "$n: FAIL (exit status $rc)"
  return 1
}

# ---------------------------------------------------------------- running

CONTROL_DIR=""
REC_DIR=""
NOT_RUN=0          # 1 when the run's test stopped on the row's start-wait bound, or ended NOT RUN or INVALID by its marker: exit 3
FINDING=0          # 1 when the bulk row's run ended FINDING by its marker: exit 5

# with_build_lock <command>...: runs the command under the shared build lock when LIVE_BUILD_LOCK names one.
# Only builds take it; a test binary never runs while it is held.
with_build_lock() {
  if [ -n "${S[LIVE_BUILD_LOCK]:-}" ]; then flock -o -w 1800 "${S[LIVE_BUILD_LOCK]}" "$@"; else "$@"; fi
}

build_test_binary() { # <name> <bin>
  local n=$1 bin=$2
  ( cd "$ROOT" && with_build_lock go test -c -o "$bin" "./${PKG[$n]}" ) >"$OUT/$n-build.log" 2>&1 || {
    say "$n: FAIL (the test binary did not build; see the build log in the output directory)"; return 1; }
}

# run_binary <name> <bin> <timeout min> <env-setup function>: runs the test binary in its package directory.
run_binary() {
  local n=$1 bin=$2 tmin=$3 setup=$4
  (
    [ -z "$RUN_FD" ] || eval "exec ${RUN_FD}>&-"
    "$setup" "$n"
    cd "$ROOT/${PKG[$n]}" || exit 1
    exec timeout "${tmin}m" "$bin" -test.run "${TEST[$n]}" -test.v -test.count=1 -test.timeout "$((tmin+1))m"
  ) >"$OUT/$n.log" 2>&1 &
  CHILD=$!
  wait_child
}

env_llmlab() {
  export HPCBURST_LLMLAB_CREDENTIALS=${S[LIVE_LLMLAB_CREDENTIALS]}
  [ -z "${S[LIVE_LLMLAB_MODEL]:-}" ] || export HPCBURST_LLMLAB_MODEL=${S[LIVE_LLMLAB_MODEL]}
}
env_hub() { export HPCBURST_TEST_HUB=1; }
env_conformance() {
  local n=$1 host=${HOST[$1]} up
  up=$(printf '%s' "$host" | tr a-z A-Z)
  unset HPCBURST_CONF_GPU_MODEL HPCBURST_CONF_CPU_ARCH HPCBURST_CONF_DATA_PARSER HPCBURST_CONF_QOS HPCBURST_CONF_START_WAIT
  unset HPCBURST_CONF_PROBE_HOST HPCBURST_CONF_PROBE_PORT HPCBURST_CONF_PROBE_LABEL HPCBURST_ALPHA_PROBE_HOST HPCBURST_ALPHA_PROBE_PORT HPCBURST_ALPHA_PROBE_LABEL
  unset HPCBURST_CONF_AGENT_BUILDS HPCBURST_ALPHA_AGENT_BIN HPCBURST_CONF_STAGE_HELPER HPCBURST_CONF_STAGING_ROOT
  export HPCBURST_CONFORMANCE=1 HPCBURST_CONF_PROFILE=${PROFILE[$n]} HPCBURST_CONF_PARTITION=${PARTITION[$n]}
  export HPCBURST_CONF_CREDENTIALS=${S[LIVE_CONF_CREDENTIALS_$up]} HPCBURST_CONF_ACCOUNT=${S[${ACCTKEY[$n]}]}
  export HPCBURST_CONF_GPUS=${GPUS[$n]} HPCBURST_CONF_CPUS=${CPUS[$n]} HPCBURST_CONF_MEMORY=${MEM[$n]}
  # shellcheck disable=SC2016
  export HPCBURST_CONF_STAGING='$SCRATCH/hpc-burst-conformance'
  export HPCBURST_CONF_HOST_LOCK=${S[LIVE_LOCK_DIR]}/$host.lock HPCBURST_CONF_CONTROL_DIR=$CONTROL_DIR
  export HPCBURST_CONF_OUT=$REC_DIR
  # Unset above, so a value inherited from the caller's shell never reaches a row that names none.
  [ "${QOS[$n]}" = - ] || export HPCBURST_CONF_QOS=${QOS[$n]}
  [ "${SWAIT[$n]:--}" = - ] || export HPCBURST_CONF_START_WAIT=${SWAIT[$n]}m
  # The accounting rows (issue #194) wait in a queue with a first clock of their own, which the script's timeout
  # takes in (execute_cluster): the wait the operator allows, or, under QOS now, the start-wait bound above.
  # The dry switch and the alpha record never reach a conformance run.
  unset HPCBURST_CONF_PENDING_MAX_SECONDS HPCBURST_ALPHA_DRY HPCBURST_ALPHA_DRY_FAULT HPCBURST_ALPHA_ROW HPCBURST_ALPHA_OUT
  case $n in
    # Only a row with no start wait: with one, the bound is the first clock and the test takes no other.
    gpu-accounting-*|reach-*) [ "${SWAIT[$n]:--}" != - ] || export HPCBURST_CONF_PENDING_MAX_SECONDS=$(pending_max "$n") ;;
    # Sano's pre-staging row (issue #735) has no start wait either: the operator's wait in the queue is its first clock.
    alpha-sano-stage) export HPCBURST_CONF_PENDING_MAX_SECONDS=$(pending_max "$n") ;;
  esac
  # The gateway's forwarded port reaches the reach rows only (issue #225); the host and the port are private, the label is
  # what the text to post carries.
  case $n in
    # The host-dialed relay rows (issue #305) take the agent builds their job runs, and no probe setting.
    reach-host-dialed-*) export HPCBURST_CONF_AGENT_BUILDS=$HD_BUILD_DIR ;;
    # The pre-staging row (issue #376) takes its helper build, which its job runs as the Allocation's agent build.
    alpha-athena-now-stage|alpha-athena-now-stage-qwen3-vl) export HPCBURST_CONF_STAGE_HELPER=$STAGE_HELPER ;;
    # Sano's pre-staging row (issue #735): the same helper, and the Provider's own staging directory as the root the run is below (the profile
    # has none) and the directory it stages in, which it keeps. The directory is read from the settings here and never printed.
    alpha-sano-stage)
      export HPCBURST_CONF_STAGE_HELPER=$STAGE_HELPER HPCBURST_CONF_STAGING_ROOT=${S[LIVE_SANO_STAGING_DIR]}
      export HPCBURST_CONF_STAGING=${S[LIVE_SANO_STAGING_DIR]}/hpc-burst-conformance ;;
    reach-*) export HPCBURST_CONF_PROBE_HOST=${S[LIVE_PROBE_HOST]} HPCBURST_CONF_PROBE_PORT=${S[LIVE_PROBE_PORT]} HPCBURST_CONF_PROBE_LABEL=${S[LIVE_PROBE_LABEL]} ;;
  esac
  # Where the front ran (issue #224): the variable is not HPCBURST_CONF_*, so the accounting rows' dry runs, which drop that
  # family, still take it.
  export_front_label "$n"
}

# env_alpha <name>: the environment of an alpha row's test binary (issue #194). The row's name is the gate; the
# test refuses a name that is not its own. The dry switch is unset here, always: a run that this script starts
# is never a dry run, so a dry pass can never stand for a live one.
env_alpha() {
  local n=$1 host=${HOST[$1]} up
  up=$(printf '%s' "$host" | tr a-z A-Z)
  unset HPCBURST_ALPHA_DRY HPCBURST_ALPHA_DRY_FAULT HPCBURST_ALPHA_DRY_ROOT HPCBURST_ALPHA_LEASE_MINUTES
  export HPCBURST_ALPHA_ROW=$n HPCBURST_ALPHA_PROFILE=${PROFILE[$n]} HPCBURST_ALPHA_PARTITION=${PARTITION[$n]}
  export HPCBURST_ALPHA_GPUS=${GPUS[$n]} HPCBURST_ALPHA_CPUS=${CPUS[$n]} HPCBURST_ALPHA_MEMORY=${MEM[$n]}
  export HPCBURST_ALPHA_ACCOUNT=${S[${ACCTKEY[$n]}]} HPCBURST_ALPHA_CREDENTIALS=${S[LIVE_CONF_CREDENTIALS_$up]}
  export HPCBURST_ALPHA_HOST_LOCK=${S[LIVE_LOCK_DIR]}/$host.lock HPCBURST_ALPHA_CONTROL_DIR=$CONTROL_DIR
  export HPCBURST_ALPHA_OUT=$REC_DIR HPCBURST_ALPHA_BIN_DIR=${S[LIVE_BIN_DIR]} HPCBURST_ALPHA_BUILD_DIR=${ALPHA_BUILD_DIR:-}
  export HPCBURST_ALPHA_DIALHOME_MODE=${S[LIVE_DIALHOME_MODE]}
  export HPCBURST_ALPHA_PENDING_MAX_SECONDS=$(pending_max "$n") HPCBURST_ALPHA_RUN_ID=$RUN_ID
  export_front_label "$n"
  # A tunnel row's lease, in minutes, as the shape holds it (after LIVE_TUNNEL_LEASE_MINUTES): the test judges that value.
  case $n in
    tunnel-hour-*) local lh lm; IFS=: read -r lh lm _ <<<"${TLIMIT[$n]}"; export HPCBURST_ALPHA_LEASE_MINUTES=$((10#$lh * 60 + 10#$lm)) ;;
  esac
  unset HPCBURST_ALPHA_QOS HPCBURST_ALPHA_DIALHOME_ADDR HPCBURST_ALPHA_DIALHOME_KEY HPCBURST_ALPHA_DIALHOME_LISTEN HPCBURST_ALPHA_STAGING_DIR
  # The Sano rows' Provider gives its own staging directory (issue #735); no other row takes one.
  case $n in alpha-sano-*|beta-sano-*) export HPCBURST_ALPHA_STAGING_DIR=${S[LIVE_SANO_STAGING_DIR]} ;; esac
  # The baseline row's own settings (issue #764), never passed to another row, which refuses them: the generator's binary, LLMLab's credentials, the
  # min_tokens switch and the phases' override.
  unset HPCBURST_ALPHA_STUDYLOAD_BIN HPCBURST_ALPHA_LLMLAB_CREDENTIALS HPCBURST_ALPHA_OMIT_MIN_TOKENS HPCBURST_ALPHA_BASELINE_PHASES
  case $n in
    beta-sano-llmlab-baseline|beta-athena-now-llmlab-baseline)
      export HPCBURST_ALPHA_STUDYLOAD_BIN=${S[LIVE_STUDYLOAD_BIN]} HPCBURST_ALPHA_LLMLAB_CREDENTIALS=${S[LIVE_LLMLAB_CREDENTIALS]}
      [ "${S[LIVE_STUDYLOAD_OMIT_MIN_TOKENS]:-0}" != 1 ] || export HPCBURST_ALPHA_OMIT_MIN_TOKENS=1
      [ -z "${S[LIVE_BASELINE_PHASES]:-}" ] || export HPCBURST_ALPHA_BASELINE_PHASES=${S[LIVE_BASELINE_PHASES]} ;;
  esac
  [ "${QOS[$n]}" = - ] || export HPCBURST_ALPHA_QOS=${QOS[$n]}
  # Host-dialed mode has no address: the host dials the jobs, so none is passed.
  [ "${S[LIVE_DIALHOME_MODE]}" = host-dialed ] || export HPCBURST_ALPHA_DIALHOME_ADDR=${S[LIVE_DIALHOME_ADDR]}
  [ -z "${S[LIVE_DIALHOME_LISTEN]:-}" ] || export HPCBURST_ALPHA_DIALHOME_LISTEN=${S[LIVE_DIALHOME_LISTEN]}
  [ "${S[LIVE_DIALHOME_MODE]}" != ssh ] || export HPCBURST_ALPHA_DIALHOME_KEY=${S[LIVE_DIALHOME_KEY]}
}

run_local() { # <name>
  local n=$1 bin="$OUT/$1.test" setup tmin=$LOCAL_TIMEOUT_MIN
  case $n in rehearsal-part3) run_rehearsal "$n"; return ;; esac
  case $n in
    llmlab-smoke|llmlab-min-tokens) setup=env_llmlab ;;
    hub-golden) setup=env_hub ;;
    # The attach row (issue #735): no cluster, no job and no lock, so it is checked and built here and never reaches run_cluster or a cleanup.
    alpha-sano-model-attach) setup=env_attach; tmin=$ATTACH_TIMEOUT_MIN; prepare_attach "$n" || return $? ;;
  esac
  build_test_binary "$n" "$bin" || return 1
  [ -z "$INTERRUPTED" ] || { say "$n: FAIL (interrupted before the run started)"; return 1; }
  run_binary "$n" "$bin" "$tmin" "$setup"
  judge "$n" "$OUT/$n.log" "$CHILD_RC"
}

# The attach row's timeout (issue #735): five requests of the flow (the text, the tool call, two images and the stream), each bounded by the package's
# ModelAttachRequestCap (8 min), and the API reads and the build's margin: above the package's own ModelAttachWorstCase (hack/livechecks compares them).
ATTACH_TIMEOUT_MIN=55
ATTACH_OUT=""       # the attach row's record directory
ATTACH_COMMIT=""    # the commit the check ran from: HEAD of this script's repository
ATTACH_DIRTY=0      # 1 when a tracked file of that tree differs from it

# prepare_attach <name>: names the commit the check runs from, which the test binary cannot (go test -c stamps no VCS data), and makes the record
# directory the test writes posts.md and record.json in, one for each run, mode 700. A tree that cannot name its commit refuses the run (exit 3): a post
# that names a commit it cannot name would claim what it cannot show. Nothing is asked of a cluster.
prepare_attach() {
  local n=$1 c
  c=$(git -C "$ROOT" rev-parse HEAD 2>/dev/null) || c=""
  [[ $c =~ ^[0-9a-f]{40,64}$ ]] || { refuse "$n: this tree's commit could not be read, so the post could not name it"; return 3; }
  ATTACH_COMMIT=${c:0:40}
  ATTACH_DIRTY=0
  if [ -n "$(git -C "$ROOT" status --porcelain --untracked-files=no 2>/dev/null)" ]; then ATTACH_DIRTY=1; fi
  ATTACH_OUT="$OUT/$n-$(date -u +%Y%m%dT%H%M%SZ)-$$"
  mkdir -m 700 "$ATTACH_OUT" || { say "$n: FAIL (the record directory could not be made)"; return 1; }
}

# env_attach <name>: the environment of the attach row's test binary (issue #735): the row's name as its gate, and the settings as paths and values, never a
# key's or a kubeconfig's text. Everything the caller's shell holds of the other rows' families is dropped first, so no other row's setting reaches it.
env_attach() {
  local n=$1 v
  for v in $(compgen -e); do
    case $v in HPCBURST_ATTACH_*|HPCBURST_ALPHA_*|HPCBURST_CONF_*|HPCBURST_LLMLAB_*) unset "$v" ;; esac
  done
  export HPCBURST_ATTACH_ROW=$n
  export HPCBURST_ATTACH_FRONT=${S[LIVE_ATTACH_FRONT]} HPCBURST_ATTACH_KEY_FILE=${S[LIVE_ATTACH_KEY_FILE]} HPCBURST_ATTACH_KUBECONFIG=${S[LIVE_ATTACH_KUBECONFIG]}
  export HPCBURST_ATTACH_DEPLOYMENT=${S[LIVE_ATTACH_DEPLOYMENT]} HPCBURST_ATTACH_IMAGE_CHECK=${S[LIVE_ATTACH_IMAGE_CHECK]}
  export HPCBURST_ATTACH_SERVICE_COMMIT=${S[LIVE_ATTACH_SERVICE_COMMIT]} HPCBURST_ATTACH_CHECK_COMMIT=$ATTACH_COMMIT HPCBURST_ATTACH_CHECK_DIRTY=$ATTACH_DIRTY
  export HPCBURST_ATTACH_OUT=$ATTACH_OUT
  if [ -n "${S[LIVE_ATTACH_HUB_TOKEN_FILE]:-}" ]; then export HPCBURST_ATTACH_HUB_TOKEN_FILE=${S[LIVE_ATTACH_HUB_TOKEN_FILE]}; fi
}

# The one-host rehearsal (issue #193). Its test binary is never run on its own: hack/rehearsal.sh runs it in a
# systemd scope that it stops however the run ends, and a plain run would leave k3s and the other processes of
# the stack behind whenever the test's own clean-up is skipped. LOCAL_TIMEOUT_MIN (15) is the rehearsal's own
# target and would end a normal run, so the row has its own: rehearsal.sh gives the test REHEARSAL_TIMEOUT (its
# waits give up two minutes before it), and this script's timeout leaves the scope's teardown (up to a minute
# of SIGKILLs) and a margin after it. An interrupt gets as long as that teardown before the KILL.
REHEARSAL_TEST_TIMEOUT_MIN=30
REHEARSAL_RUN_TIMEOUT_MIN=35
REHEARSAL_STOP_STEPS=450

# prepare_rehearsal <name>: builds what hack/rehearsal.sh runs, the stack's binaries (the row's plan-stack
# packages: hack/livechecks compares them with the script's own build line) and the row's test binary, under
# the build lock and into one directory of the row's own that every run overwrites (REHEARSAL_DIR). The run
# itself then takes no lock (REHEARSAL_PREBUILT=1): a build lock held for a run of half an hour would stop every
# build on the host.
REHEARSAL_DIR=""
prepare_rehearsal() {
  local n=$1 w="$OUT/$1-bin" p
  local -a pkgs=()
  for p in ${STACK[$n]}; do pkgs+=("./$p"); done
  mkdir -p -m 700 "$w" || { say "$n: FAIL (the build directory could not be made)"; return 1; }
  say "$n: building the stack's binaries and the test binary"
  ( cd "$ROOT" &&
    with_build_lock go build -o "$w/" "${pkgs[@]}" &&
    with_build_lock go test -c -o "$w/rehearsal.test" "./${PKG[$n]}" ) >"$OUT/$n-build.log" 2>&1 ||
    { say "$n: FAIL (a build step failed; see the build log in the output directory)"; return 1; }
  REHEARSAL_DIR=$w
}

# run_rehearsal <name>: the builds, then hack/rehearsal.sh with the row's -run pattern, its output in the row's log,
# and the verdict from that log like any local row's. The directory of the pinned k3s and frp is LIVE_BIN_DIR. Every
# REHEARSAL_ variable that the run depends on is set here, so the caller's shell cannot redirect the run; the
# caller's HPCBURST_TEST_ROOT_K3S, HPCBURST_SSHD and REHEARSAL_MEMORY_MAX pass through (rehearsal.sh's header).
run_rehearsal() {
  local n=$1
  prepare_rehearsal "$n" || return 1
  [ -z "$INTERRUPTED" ] || { say "$n: FAIL (interrupted before the run started)"; return 1; }
  (
    [ -z "$RUN_FD" ] || eval "exec ${RUN_FD}>&-"
    export HPCBURST_BIN_DIR=${S[LIVE_BIN_DIR]} HPCBURST_FRP_DIR=${S[LIVE_BIN_DIR]}
    export REHEARSAL_RUN=${TEST[$n]} REHEARSAL_OUT=$REHEARSAL_DIR REHEARSAL_PREBUILT=1 REHEARSAL_TIMEOUT=${REHEARSAL_TEST_TIMEOUT_MIN}m
    cd "$ROOT" || exit 1
    exec timeout "${REHEARSAL_RUN_TIMEOUT_MIN}m" "$ROOT/hack/rehearsal.sh"
  ) >"$OUT/$n.log" 2>&1 &
  CHILD=$!
  wait_child "$REHEARSAL_STOP_STEPS"
  judge "$n" "$OUT/$n.log" "$CHILD_RC"
}

# slot_report <name> <start epoch> <end epoch>
slot_report() {
  local n=$1 t0=$2 t1=$3 what="cluster run (no one-job slot)"
  [ "${SLOT[$n]}" = - ] || what="slot use (${SLOT[$n]})"
  say "$n: $what: start $(date -u -d "@$t0" +%Y-%m-%dT%H:%M:%SZ) end $(date -u -d "@$t1" +%Y-%m-%dT%H:%M:%SZ) duration $(printf '%02d:%02d:%02d' $(((t1-t0)/3600)) $(((t1-t0)%3600/60)) $(((t1-t0)%60)))"
}

# check_slot <name>: refuses (3) when the one-job slot already holds a job of the user's.
check_slot() {
  local n=$1 held
  held=$(slot_jobs "${HOST[$n]}" "${SLOT[$n]}")
  case $held in
    0) return 0 ;;
    unknown) refuse "$n: the slot could not be read, so it is taken as busy"; return 3 ;;
    *) say "$n: skipped: the ${SLOT[$n]} slot is in use"
       refuse "$n: the one-job slot (${SLOT[$n]}) already holds $held job(s) of yours; not queuing behind it"; return 3 ;;
  esac
}

# prepare_cluster <name>: everything that needs no slot: the builds, and for the real-engine run
# the plan and the staging. Not part of the slot's use.
prepare_cluster() {
  case $1 in
    real-engine) prepare_real_engine "$1" ;;
    alpha-athena-now-stage|alpha-athena-now-stage-qwen3-vl|alpha-sano-stage) prepare_stage "$1" ;;
    reach-host-dialed-*) prepare_host_dialed "$1" ;;
    *) if alpha_row "$1"; then prepare_alpha "$1"; else build_test_binary "$1" "$OUT/$1.test"; fi ;;
  esac
}

# alpha_row <name>: whether the row's builds are prepare_alpha's: a cluster row that runs the stack (alpha-*, tunnel-hour-*, beta-*), less the
# pre-staging rows, which are conformance runs. prepare_cluster sends these rows to prepare_alpha, and they are the rows a prebuilt set is for
# (--build-prebuilt and LIVE_ALPHA_PREBUILT), so the two sets are one.
alpha_row() {
  [ -n "$1" ] && [ "${KIND[$1]:-}" = cluster ] || return 1
  case $1 in
    alpha-athena-now-stage|alpha-athena-now-stage-qwen3-vl|alpha-sano-stage) return 1 ;;
    alpha-*|tunnel-hour-*|beta-*) return 0 ;;
  esac
  return 1
}

# prepare_host_dialed <name>: the test binary and the agent builds that the Provider's controller stages for the job
# (hack/build-agents.sh: the real agent, for each cpuArch), before the slot is taken (issue #305). The test finds them
# through HPCBURST_CONF_AGENT_BUILDS. Nothing here holds the slot.
HD_BUILD_DIR=""
# build_test_shims <agent-builds> <out>: the bulk row's test shim (internal/agent/enginedouble/shim; issue #521, option (A)), one for each agent build
# in <agent-builds>, as <out>/hb-agent-<cpuArch>. Each is built with the SHA-256 of the shipped agent beside it (-ldflags -X main.wantAgentDigest), the
# agent the shim execs on the node, and as hack/build-agents.sh builds the agent: static, trimmed, for linux and the cpuArch's GOARCH, its levels
# pinned. The test puts the shim in hb-agent's place in the stack's own copy of the agent builds, and stages the shipped agent itself; the shim is
# built for this row alone, and no other script or product build names it.
build_test_shims() {
  local builds=$1 out=$2 f cpu d goarch
  # shellcheck source=hack/cpu-arch.sh
  . "$ROOT/hack/cpu-arch.sh" || return 1
  mkdir -m 700 "$out" || return 1
  for f in "$builds"/hb-agent-*; do
    [ -f "$f" ] || continue
    cpu=${f##*/hb-agent-}
    goarch=$(go_arch "$cpu") || { echo "build_test_shims: no GOARCH for cpuArch $cpu" >&2; return 1; }
    d=$(sha256sum < "$f") && d=${d%% *} || return 1
    CGO_ENABLED=0 GOOS=linux GOARCH=$goarch GOAMD64=v1 GOARM64=v8.0 GOWORK=off GOENV=off GOEXPERIMENT= GOFIPS140=off \
      with_build_lock go build -trimpath -buildvcs=false -ldflags "-X main.wantAgentDigest=$d" -o "$out/hb-agent-$cpu" ./internal/agent/enginedouble/shim || return 1
  done
  [ -n "$(ls "$out")" ] || { echo "build_test_shims: no agent build in $builds" >&2; return 1; }
}

prepare_host_dialed() {
  local n=$1 w
  w="$OUT/$n-build-$(date -u +%Y%m%dT%H%M%SZ)-$$"
  mkdir -m 700 "$w" || { say "$n: FAIL (the build directory could not be made)"; return 1; }
  say "$n: building the test binary and the agent builds"
  ( cd "$ROOT" &&
    with_build_lock go test -c -o "$OUT/$n.test" "./${PKG[$n]}" &&
    with_build_lock hack/build-agents.sh "$w/agent-builds" ) >"$OUT/$n-build.log" 2>&1 ||
    { say "$n: FAIL (a build step failed; see the build log in the output directory)"; return 1; }
  HD_BUILD_DIR=$w/agent-builds
}

# prepare_stage <name>: the test binary and the pre-staging row's helper (issue #376; hack/build-stage-helper.sh: the stage
# helper with the served deployment's image and checkpoint compiled in, for the compute node), before the slot is taken.
# The test finds the helper through HPCBURST_CONF_STAGE_HELPER. Nothing here holds the slot.
STAGE_HELPER=""
# stage_example <name> and stage_image_format <name>: the example deployment whose image and checkpoint a pre-staging row's helper stages, and
# the image format of the row's partition, which the helper stages (hack/build-stage-helper.sh). The Athena row's partition runs sandboxes and
# serves the default example; Sano's runs SIFs and serves the 7B's (alpha.Row.Deployment; hack/livechecks compares them with the package's rows).
stage_example() {
  case $1 in
    alpha-sano-stage) echo modeldeployment-sano-qwen25-7b-instruct.yaml ;;
    alpha-athena-now-stage-qwen3-vl) echo modeldeployment-athena-now-qwen3-vl-8b-instruct.yaml ;;
    *) echo modeldeployment-qwen25-instruct.yaml ;;
  esac
}
stage_image_format() {
  case $1 in
    alpha-sano-stage) echo sif ;;
    *) echo sandbox ;;
  esac
}
prepare_stage() {
  local n=$1 w
  w="$OUT/$n-build-$(date -u +%Y%m%dT%H%M%SZ)-$$"
  mkdir -m 700 "$w" || { say "$n: FAIL (the build directory could not be made)"; return 1; }
  say "$n: building the test binary and the stage helper"
  ( cd "$ROOT" &&
    with_build_lock go test -c -o "$OUT/$n.test" "./${PKG[$n]}" &&
    with_build_lock env STAGE_EXAMPLE="$(stage_example "$n")" STAGE_IMAGE_FORMAT="$(stage_image_format "$n")" hack/build-stage-helper.sh "$w/stagehelper" ) >"$OUT/$n-build.log" 2>&1 ||
    { say "$n: FAIL (a build step failed; see the build log in the output directory)"; return 1; }
  STAGE_HELPER=$w/stagehelper
}

# prepare_alpha <name>: the test binary, the three host binaries of the stack, and the agent and frpc builds of
# the controller's agent-builds directory (and Envoy's, for the router row, hack/fetch-envoy.sh), all before the slot is taken. The test finds them through
# HPCBURST_ALPHA_BUILD_DIR. Nothing here holds the slot. With LIVE_ALPHA_PREBUILT set, nothing is built: the files come from that prebuilt set
# (use_alpha_prebuilt), or the row FAILs here, before the run lock and the slot's second look, so before anything is submitted.
ALPHA_BUILD_DIR=""
prepare_alpha() {
  local n=$1 w
  w="$OUT/$n-build-$(date -u +%Y%m%dT%H%M%SZ)-$$"
  mkdir -m 700 "$w" && mkdir "$w/bin" "$w/agent-builds" || { say "$n: FAIL (the build directory could not be made)"; return 1; }
  if [ -n "${S[LIVE_ALPHA_PREBUILT]:-}" ]; then
    use_alpha_prebuilt "$n" "$w" || return 1
    ALPHA_BUILD_DIR=$w
    return 0
  fi
  say "$n: building the test binary, the host binaries and the agent builds"
  alpha_build "$n" "$OUT/$n.test" "$w" >"$OUT/$n-build.log" 2>&1 ||
    { say "$n: FAIL (a build step failed; see the build log in the output directory)"; return 1; }
  ALPHA_BUILD_DIR=$w
}

# alpha_build <name> <test binary> <dir>: what an alpha row runs, built: the row's test binary at <test binary>, and in <dir> the three host binaries
# of the stack (bin/), the agent and frpc builds of the controller's agent-builds directory (agent-builds/; Envoy's too for the router rows) and, for
# the bulk row, its test shim (test-shim/, build_test_shims). <dir>/bin and <dir>/agent-builds exist. The one build of both prepare_alpha and
# --build-prebuilt, so that a prebuilt set holds what a build here would have made. The host binaries are built as the release archive builds
# them, with hack/host-binaries.sh's build, which hack/release-archive.sh sources too, so that the row runs what a release ships: static, for
# linux amd64, trimmed and VCS-stamped (the ruling on v0.1.0-alpha.7's gate). The stamp's version is the tag that names the commit in this
# checkout, else a pseudo-version of it; a git worktree stamps none.
alpha_build() {
  local n=$1 tb=$2 w=$3
  # shellcheck source=hack/host-binaries.sh
  ( cd "$ROOT" && . "$ROOT/hack/host-binaries.sh" &&
    with_build_lock go test -c -o "$tb" "./${PKG[$n]}" &&
    with_build_lock "${HOST_GO_BUILD[@]}" -o "$w/bin/" "${HOST_BINARIES[@]/#/./cmd/}" &&
    with_build_lock hack/build-agents.sh "$w/agent-builds" &&
    hack/fetch-frp.sh --agent-builds "$w/agent-builds" &&
    { case $n in beta-athena-now-router|beta-helios-now-router) hack/fetch-envoy.sh --agent-builds "$w/agent-builds" ;; esac; } &&
    { [ "$n" != beta-athena-now-bulk ] || build_test_shims "$w/agent-builds" "$w/test-shim"; } )
}

# ---------------------------------------------------------------- prebuilt sets
#
# A prebuilt set is what alpha_build makes for one alpha row, built on another host (--build-prebuilt; hack/build-alpha-prebuilt.sh) and copied
# here, so that a row runs on a host with no room for its builds. Its directory holds <row>.test, bin/, agent-builds/ and, for the bulk row,
# test-shim/, as alpha_build lays them out, and a MANIFEST, written last:
#
#   hpcburst-alpha-prebuilt 1
#   commit <the 40 hex of the commit it was built from>
#   row <the row>
#   go <what `go version` printed on the build host>
#   <sha256>  <path>        one line for each file of the set but MANIFEST, in the C locale's order of the paths
#
# A line of any other form refuses the set: none is skipped. The set is used only for that row, in a clean checkout of that commit, and only when
# its files are exactly the files listed, each with its sha256 (check_prebuilt).
PREBUILT_FORMAT="hpcburst-alpha-prebuilt 1"
PREBUILT_GO='go version [A-Za-z0-9._+:/ -]{1,120}'   # the form of `go version`'s output a MANIFEST records, and the screen may show
PB_WHY=""         # why check_prebuilt refused the set, in words fit for the screen
PB_COMMIT=""        # the set's commit, once check_prebuilt has read it
PB_GO=""            # the Go that built it, as `go version` printed it
declare -a PB_PATHS=() PB_SUMS=()   # its files, in the MANIFEST's order, and their sha256

# prebuilt_path_ok <path>: a path a MANIFEST may list: relative, of letters, digits and ._/- with no empty, . or .. component, and not MANIFEST.
prebuilt_path_ok() {
  [[ $1 =~ ^[A-Za-z0-9._-]+(/[A-Za-z0-9._-]+)*$ ]] && [[ /$1/ != */./* ]] && [[ /$1/ != */../* ]] && [ "$1" != MANIFEST ]
}

# prebuilt_files <dir>: the set's files, every regular file under <dir> but the top-level MANIFEST, by path relative to <dir>, in the C locale's order.
prebuilt_files() {
  ( cd "$1" && find . -type f -printf '%P\n' ) | awk '$0 != "MANIFEST"' | LC_ALL=C sort
}

# pinned_go: the one Go a prebuilt set may be built with, as `go version` prints it: go.mod's go line, which hack/go-pins.txt must pin for amd64,
# on linux/amd64, the one platform pinned. hack/fetch-go.sh --pinned-version reads both files, so this script holds no second reading of them;
# the variables that point that script at other files, for its own tests, are dropped, so that the caller's shell cannot move the pin. Fails when
# go.mod names no pinned release. Without it, a set built with another Go would match its own MANIFEST and run binaries the release does not ship.
pinned_go() {
  local v
  v=$(env -u GO_MOD_FILE -u GO_PINS_FILE bash "$ROOT/hack/fetch-go.sh" --pinned-version 2>/dev/null) || return 1
  [[ $v =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || return 1
  printf 'go version go%s linux/amd64\n' "$v"
}

# check_prebuilt <name> <dir>: whether <dir> is a prebuilt set for the row in this checkout, read in full before anything is used: its MANIFEST,
# each line of its one form; the row; the commit, the checkout's HEAD, exactly, in a checkout with no change (git status --porcelain, untracked
# files too); the Go it was built with, the pinned Go exactly (pinned_go); nothing in <dir> but regular files and directories, and its files exactly the ones listed; the test binary and the three host
# binaries, which this host runs, listed and executable (a sha256 does not cover a mode); and each file's sha256 the one listed. On success
# PB_COMMIT, PB_GO, PB_PATHS and PB_SUMS hold what it read; on a refusal PB_WHY says why, and the build log (stderr) says which files.
check_prebuilt() {
  local n=$1 d=$2 m=$2/MANIFEST line i=0 row="" head st found listed p s bad=0 want
  local re_commit='^commit ([0-9a-f]{40}|[0-9a-f]{64})$' re_row='^row ([a-z0-9-]+)$' re_go="^go ($PREBUILT_GO)\$"
  local re_file='^([0-9a-f]{64})  (.+)$'
  local -A seen=()
  PB_WHY="" PB_COMMIT="" PB_GO="" PB_PATHS=() PB_SUMS=()
  [ -d "$d" ] && [ ! -L "$d" ] || { PB_WHY="it is not a directory"; return 1; }
  [ -f "$m" ] && [ ! -L "$m" ] || { PB_WHY="it has no MANIFEST"; return 1; }
  while IFS= read -r line || [ -n "$line" ]; do
    i=$((i+1))
    case $i in
      1) [ "$line" = "$PREBUILT_FORMAT" ] || { PB_WHY="its MANIFEST's first line is not \"$PREBUILT_FORMAT\""; return 1; } ;;
      2) [[ $line =~ $re_commit ]] || { PB_WHY="its MANIFEST's second line is not 'commit <the commit's full hex>'"; return 1; }
         PB_COMMIT=${BASH_REMATCH[1]} ;;
      3) [[ $line =~ $re_row ]] || { PB_WHY="its MANIFEST's third line is not 'row <row>'"; return 1; }
         row=${BASH_REMATCH[1]} ;;
      4) [[ $line =~ $re_go ]] || { PB_WHY="its MANIFEST's fourth line is not 'go <go version's output>'"; return 1; }
         PB_GO=${BASH_REMATCH[1]} ;;
      *) [[ $line =~ $re_file ]] || { PB_WHY="its MANIFEST's line $i is not '<sha256>  <path>'"; return 1; }
         s=${BASH_REMATCH[1]} p=${BASH_REMATCH[2]}
         prebuilt_path_ok "$p" || { PB_WHY="its MANIFEST's line $i does not hold a relative path of letters, digits and ._/-"; return 1; }
         [ -z "${seen[$p]:-}" ] || { PB_WHY="its MANIFEST lists a path twice (line $i)"; return 1; }
         seen[$p]=1; PB_SUMS+=("$s"); PB_PATHS+=("$p") ;;
    esac
  done < "$m"
  [ "${#PB_PATHS[@]}" -gt 0 ] || { PB_WHY="its MANIFEST lists no file"; return 1; }
  [ "$row" = "$n" ] || { PB_WHY="it was built for another row, $row"; return 1; }
  head=$(git -C "$ROOT" rev-parse --verify -q HEAD 2>/dev/null) || head=""
  [ -n "$head" ] || { PB_WHY="this checkout's commit could not be read"; return 1; }
  [ "$PB_COMMIT" = "$head" ] || { PB_WHY="it was built from commit $PB_COMMIT, and this checkout is at $head"; return 1; }
  st=$(git -C "$ROOT" status --porcelain --untracked-files=normal 2>/dev/null) || { PB_WHY="this checkout's state could not be read"; return 1; }
  [ -z "$st" ] || { PB_WHY="this checkout has changes (git status --porcelain), so it is not the commit the set was built from"; return 1; }
  want=$(pinned_go) || { PB_WHY="the pinned Go could not be read (hack/fetch-go.sh --pinned-version: go.mod's go line, pinned in hack/go-pins.txt)"; return 1; }
  [ "$PB_GO" = "$want" ] || { PB_WHY="it was built with $PB_GO, and the pinned Go is $want (go.mod's go line, pinned in hack/go-pins.txt)"; return 1; }
  p=$(find "$d" -mindepth 1 ! -type f ! -type d -printf '%P\n' 2>/dev/null) || { PB_WHY="its files could not be listed"; return 1; }
  [ -z "$p" ] || { printf 'not a regular file or a directory: %s\n' "$p" >&2; PB_WHY="it holds a link or a special file"; return 1; }
  found=$(prebuilt_files "$d") || { PB_WHY="its files could not be listed"; return 1; }
  listed=$(printf '%s\n' "${PB_PATHS[@]}" | LC_ALL=C sort)
  if [ "$found" != "$listed" ]; then
    echo "the set's files (>) against its MANIFEST's (<):" >&2
    diff <(printf '%s\n' "$listed") <(printf '%s\n' "$found") >&2
    PB_WHY="its files are not the files its MANIFEST lists: a file is missing, or one is not listed"; return 1
  fi
  for p in "$n.test" bin/hpcburst bin/hpcburst-controller bin/hpcburst-front; do
    [ -n "${seen[$p]:-}" ] || { PB_WHY="its MANIFEST does not list $p"; return 1; }
    [ -x "$d/$p" ] || { PB_WHY="$p is not executable (copy a set with its modes: tar, or rsync -a)"; return 1; }
  done
  for i in "${!PB_PATHS[@]}"; do
    s=$(sha256sum < "$d/${PB_PATHS[$i]}") || { PB_WHY="a file could not be read"; return 1; }
    s=${s%% *}
    if [ "$s" != "${PB_SUMS[$i]}" ]; then echo "sha256 differs from the MANIFEST's: ${PB_PATHS[$i]}" >&2; bad=1; fi
  done
  [ "$bad" = 0 ] || { PB_WHY="a file's sha256 is not the one its MANIFEST lists"; return 1; }
}

# use_alpha_prebuilt <name> <dir>: the row's builds from the prebuilt set LIVE_ALPHA_PREBUILT names, in place of alpha_build: nothing is built. A set
# that check_prebuilt refuses FAILs the row. Then each file is put where alpha_build would have put it, in <dir> and the test binary at
# $OUT/<name>.test, by a hard link where the file system allows it and a copy where not (hack/release-unpack.sh's place). A hard link, not a
# symbolic one: every file then sits at its path as a regular file, as a build leaves it, whatever reads it (the test reads HPCBURST_ALPHA_BUILD_DIR,
# runs bin/, and copies agent-builds/ into its stack's state), a later change of the set's directory entries (a file renamed, removed or
# replaced) reaches no file of this run, and on one file system it takes no room. Put the set on LIVE_OUT_DIR's file system for that.
use_alpha_prebuilt() {
  local n=$1 w=$2 d=${S[LIVE_ALPHA_PREBUILT]} log="$OUT/$1-build.log" p dst linked=0 copied=0
  say "$n: checking the prebuilt set (LIVE_ALPHA_PREBUILT); nothing is built"
  if ! check_prebuilt "$n" "$d" 2>"$log"; then
    say "$n: FAIL (the prebuilt set is refused: $PB_WHY; see the build log in the output directory)"
    return 1
  fi
  for p in "${PB_PATHS[@]}"; do
    if [ "$p" = "$n.test" ]; then dst=$OUT/$n.test; else dst=$w/$p; fi
    mkdir -p "${dst%/*}" && rm -f "$dst" || { say "$n: FAIL (the prebuilt set could not be put in place)"; return 1; }
    if ln "$d/$p" "$dst" 2>/dev/null; then linked=$((linked+1))
    elif cp "$d/$p" "$dst" 2>>"$log"; then copied=$((copied+1))
    else say "$n: FAIL (the prebuilt set could not be put in place; see the build log in the output directory)"; return 1
    fi
  done
  say "$n: using the prebuilt set built from commit $PB_COMMIT ($PB_GO): ${#PB_PATHS[@]} files, $linked linked and $copied copied"
}

# build_prebuilt <name> <dir>: --build-prebuilt: alpha_build for the row into <dir>, then its MANIFEST (above), written last, so that a set with a
# MANIFEST is whole. It refuses (exit 3) a go that is not the pinned Go (pinned_go), a checkout with any change, untracked files too, since the MANIFEST names the commit and an untracked source
# file would be built in, and a checkout that changed during the build; it takes only a row that prepare_alpha builds for, by its own name, and a
# <dir> that is new or empty, outside the checkout, so that the set holds nothing else. It reads no settings and asks nothing of a cluster. Its own
# lines name no path, but the build tools' output, which it passes through as they run, names the set's paths: it is a build's output, not a
# text to post. Exit 1 when a build fails.
build_prebuilt() {
  local n=$1 d=$2 head st gov re want files p s count=0 entries
  alpha_row "$n" && [ "${STATUS[$n]}" = ready ] || { say "live-checks: --build-prebuilt takes an alpha or beta row that runs the stack, by its own name (see --list)"; return 2; }
  [ -n "$d" ] && d=$(realpath -m -- "$d" 2>/dev/null) && [ -n "$d" ] || { say "live-checks: --build-prebuilt needs the directory to build into"; return 2; }
  # Outside the checkout: a set inside it would be an untracked change to the commit it names, found only once the build had run.
  case $d/ in "$ROOT"/*) say "live-checks: --build-prebuilt builds into a directory outside this checkout"; return 2 ;; esac
  if [ -e "$d" ] || [ -L "$d" ]; then
    [ -d "$d" ] && [ ! -L "$d" ] && entries=$(ls -A -- "$d" 2>/dev/null) && [ -z "$entries" ] ||
      { say "live-checks: --build-prebuilt builds into a new or empty directory, so that the set holds nothing but its own files"; return 2; }
  fi
  head=$(git -C "$ROOT" rev-parse --verify -q HEAD 2>/dev/null) || { refuse "$n: this checkout's commit could not be read"; return 3; }
  st=$(git -C "$ROOT" status --porcelain --untracked-files=normal 2>/dev/null) || { refuse "$n: this checkout's state could not be read"; return 3; }
  [ -z "$st" ] || { refuse "$n: this checkout has changes (git status --porcelain): a set names the commit it was built from, so it is built from a clean one"; return 3; }
  gov=$(cd "$ROOT" && go version 2>/dev/null) || gov=""
  re="^$PREBUILT_GO\$"
  [[ $gov =~ $re ]] || { refuse "$n: go version printed nothing this script can record"; return 3; }
  want=$(pinned_go) || { refuse "$n: the pinned Go could not be read (hack/fetch-go.sh --pinned-version: go.mod's go line, pinned in hack/go-pins.txt)"; return 3; }
  [ "$gov" = "$want" ] || { refuse "$n: go version reports \"$gov\", and a set is built with the pinned Go, \"$want\" (go.mod's go line, pinned in hack/go-pins.txt; hack/fetch-go.sh installs it)"; return 3; }
  mkdir -p "$d" && mkdir "$d/bin" "$d/agent-builds" || { say "live-checks: the set's directory could not be made"; return 1; }
  say "$n: building the prebuilt set at commit $head ($gov)"
  alpha_build "$n" "$d/$n.test" "$d" || { say "$n: a build step failed (its output is above); no MANIFEST was written"; return 1; }
  [ "$(git -C "$ROOT" rev-parse --verify -q HEAD 2>/dev/null)" = "$head" ] && st=$(git -C "$ROOT" status --porcelain --untracked-files=normal 2>/dev/null) && [ -z "$st" ] ||
    { refuse "$n: this checkout moved or changed during the build; no MANIFEST was written"; return 3; }
  p=$(find "$d" -mindepth 1 ! -type f ! -type d -printf '%P\n') && [ -z "$p" ] || { say "$n: the build left a link or a special file in the set; no MANIFEST was written"; return 1; }
  files=$(prebuilt_files "$d") || { say "$n: the set's files could not be listed; no MANIFEST was written"; return 1; }
  # In a subshell, whose exit ends the listing alone. Its file is renamed into place only whole.
  (
    printf '%s\ncommit %s\nrow %s\ngo %s\n' "$PREBUILT_FORMAT" "$head" "$n" "$gov"
    while IFS= read -r p; do
      prebuilt_path_ok "$p" || { echo "live-checks: the build made a file whose path a MANIFEST cannot list" >&2; exit 1; }
      s=$(sha256sum < "$d/$p") || exit 1
      printf '%s  %s\n' "${s%% *}" "$p"
    done <<<"$files"
  ) >"$d/.MANIFEST.tmp" && mv "$d/.MANIFEST.tmp" "$d/MANIFEST" || { rm -f "$d/.MANIFEST.tmp"; say "$n: the MANIFEST could not be written"; return 1; }
  count=$(grep -c . <<<"$files")
  say "$n: prebuilt set built: $count files and the MANIFEST, commit $head"
}

execute_cluster() {
  local n=$1
  case $n in
    real-engine) execute_real_engine "$n" ;;
    # The pre-staging row (issue #376): a conformance run with a start wait, its first clock, inside its timeout column.
    alpha-athena-now-stage|alpha-athena-now-stage-qwen3-vl) run_binary "$n" "$OUT/$n.test" "${TMIN[$n]}" env_conformance; judge "$n" "$OUT/$n.log" "$CHILD_RC" ;;
    # Sano's pre-staging row (issue #735): a conformance run with no start wait, so the operator's wait in the queue is its first clock, on top
    # of its timeout column, as the accounting and reach rows have it.
    alpha-sano-stage)
      wait=$(( ($(pending_max "$n") + 59) / 60 ))
      run_binary "$n" "$OUT/$n.test" "$(( ${TMIN[$n]} + wait ))" env_conformance
      judge "$n" "$OUT/$n.log" "$CHILD_RC" ;;
    alpha-*|tunnel-hour-*|beta-*)
      # The test owns the clocks of a queued run (HPCBURST_ALPHA_PENDING_MAX_SECONDS, then the row's run budget); this timeout
      # is the budget plus one wait in the queue for each of the row's jobs, so that no wait eats the run's time and the
      # bound fires first: a no-overlap successor waits on top of its predecessor (review of PR 284, B5; internal/alpha,
      # Row.WorstCase and Row.RunDeadline; a handover's second wait is inside its lease, which leaves it room).
      # A row with a start wait has it as its first clock, inside its timeout column (the package's Row.Budget), and takes
      # no other (internal/alpha, Row.RunDeadline): no wait in the queue is added.
      wait=$(( ${MOSTJOBS[$n]:-1} * (($(pending_max "$n") + 59) / 60) ))
      [ "${SWAIT[$n]:--}" = - ] || wait=0
      run_binary "$n" "$OUT/$n.test" "$(( ${TMIN[$n]} + wait ))" env_alpha
      judge "$n" "$OUT/$n.log" "$CHILD_RC" ;;
    gpu-accounting-*|reach-*)
      # A row with a start wait has the bound as its first clock; one without has the operator's wait in the queue.
      wait=$(( ($(pending_max "$n") + 59) / 60 ))
      [ "${SWAIT[$n]:--}" = - ] || wait=0
      run_binary "$n" "$OUT/$n.test" "$(( ${TMIN[$n]} + wait ))" env_conformance
      judge "$n" "$OUT/$n.log" "$CHILD_RC" ;;
    *) run_binary "$n" "$OUT/$n.test" "${TMIN[$n]}" env_conformance; judge "$n" "$OUT/$n.log" "$CHILD_RC" ;;
  esac
}

release_run_lock() { [ -z "$RUN_FD" ] || { eval "exec ${RUN_FD}>&-"; RUN_FD=""; }; }

# run_cluster <name>: preflight, estimate, the --yes gate, the builds, the run lock and a second look at
# the slot, the run, the cleanup, the report. The slot's use starts after the builds.
run_cluster() {
  local n=$1 host=${HOST[$1]} t0 t1 verdict=0 est
  # A reach row in host-dialed mode has no path to probe: it is NOT RUN before anything is built or asked of a cluster.
  case $n in
    reach-host-dialed-*) ;; # the host-dialed relay rows run in that mode whatever the setting says
    reach-*)
      if reach_is_host_dialed; then
        say "$n: NOT RUN (the reach check applies only to direct and ssh modes; LIVE_DIALHOME_MODE is host-dialed, where the host dials the jobs: run reach-host-dialed instead; not a failure)"
        return 3
      fi ;;
  esac
  local qos="" sw=""; [ "${QOS[$n]}" = - ] || qos=", qos ${QOS[$n]}"
  [ "${SWAIT[$n]:--}" = - ] || sw=", each job to start within ${SWAIT[$n]} min"
  local jobs="one job"
  [ "${MOSTJOBS[$n]:-1}" -le 1 ] || jobs="at most ${MOSTJOBS[$n]} jobs at once, each of this shape"
  say "$n: shape: partition ${PARTITION[$n]}$qos, ${GPUS[$n]} GPU, ${CPUS[$n]} CPU, ${MEM[$n]}, time limit ${TLIMIT[$n]}, $jobs, no requeue$sw"
  [ -z "${OGSET[$n]:-}" ] || owner_go_note "$n"
  # The go is read again just before each protected row, here and again after its builds, below: a date that
  # rolled over while an earlier row ran or this row built is a go for another day.
  [ -z "${OGSET[$n]:-}" ] || check_owner_go "$n" quiet || return 3
  if [ "${SLOT[$n]}" != - ]; then check_slot "$n" || return 3; fi
  estimate "$n"; est=$?
  # A rejected shape would be rejected by the real submit too: the run stops, with or without --yes.
  [ "$est" -ne 2 ] || { say "$n: not run: the shape is rejected by the scheduler"; return 3; }
  if [ "$YES" != 1 ]; then say "$n: not run: pass --yes to run it"; return 4; fi
  prepare_cluster "$n" || return 1
  [ -z "$INTERRUPTED" ] || { say "$n: FAIL (interrupted before the run started)"; return 1; }
  [ -z "${OGSET[$n]:-}" ] || check_owner_go "$n" quiet || return 3
  # One live run per host at a time, slot or not: the cleanup below is only safe if no other run is here.
  exec {RUN_FD}>"${S[LIVE_LOCK_DIR]}/$host-live.lock"
  flock -n "$RUN_FD" || { release_run_lock; refuse "$n: another live run holds this host's run lock"; return 3; }
  if [ "${SLOT[$n]}" != - ]; then check_slot "$n" || { release_run_lock; return 3; }; fi
  # A queue that cannot be read now could not be read for the cleanup either: refuse before submitting.
  queue_jobs "$host" >/dev/null || { release_run_lock; say "$n: FAIL (the queue could not be read before the run)"; return 1; }
  [ -z "$INTERRUPTED" ] || { release_run_lock; say "$n: FAIL (interrupted before the run started)"; return 1; }
  # Each run records in a directory of its own, so a tag file of an earlier run is never read as this run's.
  REC_DIR="$OUT/$n-$(date -u +%Y%m%dT%H%M%SZ)-$$"
  mkdir -m 700 "$REC_DIR" || { release_run_lock; say "$n: FAIL (the record directory could not be made)"; return 1; }
  if [ "$n" = real-engine ]; then OWN_TAGS_FILE="$RE_DIR/submission-tag"; else OWN_TAGS_FILE="$REC_DIR/job-tags.txt"; fi
  # A stack row's jobs carry the run's own prefix, set before the test can submit anything.
  RUN_ID=""; OWN_PREFIX=""
  case $n in
    alpha-athena-now-stage|alpha-athena-now-stage-qwen3-vl|alpha-sano-stage) ;; # a conformance run: its test writes each tag down before the submit
    alpha-*|tunnel-hour-*|beta-*)
      RUN_ID=$(new_run_id)
      [[ $RUN_ID =~ ^[0-9a-f]{10}$ ]] || { release_run_lock; say "$n: FAIL (no run ID could be drawn)"; return 1; }
      OWN_PREFIX="hb-alpha-$RUN_ID-" ;;
  esac
  JOBID=""; CLEAN_TRIES=0; NOT_RUN=0; FINDING=0; TEST_STOPPED=0; RE_PENDING_JOB=""; RE_PENDING_BOUND=0; STACK_STOPPED=0
  ACTIVE_HOST=$host
  # The run's Provider's staging root, for the agent logs a stopped run's cleanup keeps (save_agent_logs): the Sano rows' own (env_alpha), else the profile's.
  case $n in alpha-sano-*|beta-sano-*) ACTIVE_STAGING=${S[LIVE_SANO_STAGING_DIR]:-} ;; *) ACTIVE_STAGING='$SCRATCH' ;; esac
  t0=$(date +%s)
  execute_cluster "$n" || { [ "$NOT_RUN" = 1 ] || [ "$FINDING" = 1 ] || verdict=1; }
  # The run's own stack first, then its jobs: a stack that is still running could submit another job after the cancel (stop_run_stack).
  stop_run_stack || verdict=1
  # The bulk row's staged shipped agent, when its test was stopped before it removed it: a failure of the row if it remains.
  clean_test_agent || verdict=1
  clean_cluster || true
  t1=$(date +%s)
  slot_report "$n" "$t0" "$t1"
  # real-engine's job pending at its bound: the cleanup has cancelled it, and its history now says what the run ends as (#297).
  if [ "$n" = real-engine ] && [ "$NOT_RUN" = 1 ]; then settle_real_engine_not_run "$n" "$host" || verdict=1; fi
  [ "$CLEAN_LEFT" -eq 0 ] || verdict=1
  release_run_lock
  # Not run, with nothing left behind: exit 3, below a failure.
  [ "$verdict" -ne 0 ] || [ "$NOT_RUN" != 1 ] || verdict=3
  # A FINDING, with nothing left behind: exit 5, below a failure.
  [ "$verdict" -ne 0 ] || [ "$FINDING" != 1 ] || verdict=5
  return $verdict
}

# job_state <host> <id>: the job's squeue state, "gone" once it has left the queue, "error" if unreadable: a read that
# failed, and a reply that holds no state, are the same to the caller.
job_state() {
  local reply state
  reply=$({ preamble JOB "$2"; cat <<'EOS'
out=$(squeue -j "$JOB" -h -o %T 2>&1); rc=$?
if [ $rc -eq 0 ] && [ -z "$out" ]; then echo "state=gone"
elif [ $rc -eq 0 ]; then echo "state=$out"
elif printf '%s' "$out" | grep -q -i 'invalid job id'; then echo "state=gone"
else echo "state=error"; fi
EOS
  } | remote "$1") || { echo error; return; }
  state=$(printf '%s\n' "$reply" | sed -n -E 's/^state=([A-Z_]{1,24}|gone|error)$/\1/p' | head -1)
  printf '%s\n' "${state:-error}"
}

# now_epoch: the clock for the job's budgets. LIVE_FAKE_CLOCK is a test seam: a file holding the epoch seconds.
now_epoch() { if [ -n "${LIVE_FAKE_CLOCK:-}" ]; then cat "$LIVE_FAKE_CLOCK"; else date +%s; fi; }

RE_DIR=""
RE_TAG=""
RE_PENDING_JOB=""     # the real-engine job still pending at its bound, whose history settle_real_engine_not_run reads
RE_JSON_VERSION=""    # the data_parser version its history read names (row_json_version)
RE_PENDING_BOUND=0    # the wait in the queue it was given, in seconds

# prepare_real_engine <name>: build the arm64 agent and its test binary, write the plan, stage all of it.
# Nothing here holds the slot.
prepare_real_engine() {
  local n=$1 host=${HOST[$1]} w tag sha
  # The history read after a pending bound is decoded by python3 (#300): without it the run would wait out the queue and only then fail.
  command -v "${LIVE_PYTHON:-python3}" >/dev/null 2>&1 ||
    { say "$n: FAIL (python3 is not on this host, and the read of a pending job's history needs it)"; return 1; }
  # That read names the profile's data_parser version (row_json_version); a profile that names none fails here, before anything is submitted.
  RE_JSON_VERSION=$(row_json_version "$n") ||
    { say "$n: FAIL (the profile names no data_parser version, jsonDataParser, for the read of a pending job's history)"; return 1; }
  sha=$(git -C "$ROOT" rev-parse --short=9 HEAD 2>/dev/null || echo unknown)
  tag="live-$(date -u +%Y%m%d%H%M%S)-$sha"
  [[ $tag =~ ^live-[0-9]{14}-[0-9a-f]{7,12}$ ]] || { say "$n: FAIL (no commit to name the run by)"; return 1; }
  w="$OUT/real-engine-$tag"
  mkdir -m 700 "$w" && mkdir "$w/bin" || { say "$n: FAIL (the run's directory could not be made)"; return 1; }
  say "$n: building hb-agent, its test binary and the plan"
  ( cd "$ROOT" &&
    with_build_lock env CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags "-X main.version=live-$sha" -o "$w/bin/hb-agent" ./cmd/hb-agent &&
    with_build_lock env CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go test -c -trimpath -o "$w/bin/hbagent.test" ./cmd/hb-agent &&
    with_build_lock go test -c -o "$w/plan.test" ./cmd/hb-agent &&
    cd cmd/hb-agent && HB_REAL_PLAN_OUT="$w/plan.json" "$w/plan.test" -test.run '^TestRealEnginePlan$' -test.count=1 &&
    cd "$ROOT" && cp spikes/s94/job.sh "$w/job.sh" ) >"$OUT/$n-build.log" 2>&1 ||
    { say "$n: FAIL (build or plan step failed; see the build log in the output directory)"; return 1; }
  [ -s "$w/plan.json" ] || { say "$n: FAIL (the plan was not written)"; return 1; }
  say "$n: staging under \$SCRATCH on the cluster"
  # shellcheck disable=SC2016
  tar -C "$w" -cf - bin plan.json job.sh | flock -o -w 600 "${S[LIVE_LOCK_DIR]}/$host.lock" timeout 600 ssh -o BatchMode=yes "$host" \
    "mkdir -p \"\$SCRATCH/hpc-burst-live/$tag/logs\" && tar -C \"\$SCRATCH/hpc-burst-live/$tag\" -xf -" >>"$OUT/remote.log" 2>&1 ||
    { say "$n: FAIL (staging did not complete)"; return 1; }
  RE_DIR=$w; RE_TAG=$tag
}

# execute_real_engine <name>: submit, poll, fetch. The slot is held from the submit to the job's end.
# The job's budget has two clocks: the time it may wait in the queue (pending_max: 30 min in its one-job slot, or
# LIVE_PENDING_MAX_SECONDS; a job still pending past it ends the run as NOT RUN, exit 3, and the cleanup cancels it by its
# tag), and, from the first state that is not PENDING, its time limit plus a margin. A wait of 40 minutes in QOS now must not eat the run's time.
execute_real_engine() {
  local n=$1 host=${HOST[$1]} w=$RE_DIR tag=$RE_TAG acct reply state last="" errs=0 st log finished
  local submit_t run_t="" now limit_s pend_max margin=${LIVE_RUN_MARGIN_SECONDS:-900}
  acct=${S[${ACCTKEY[$n]}]}; pend_max=$(pending_max "$n")
  # The job's name is written down before the submit. If the reply is lost, or a signal arrives, the
  # cleanup finds the job by this name and cancels it.
  printf 'hb-live-%s\n' "$tag" >"$RE_DIR/submission-tag" || { say "$n: FAIL (the submission tag could not be written)"; return 1; }
  reply=$({ preamble ACCOUNT "$acct" SHAPE_OPTS "$(shape_opts "$n")" TAG "$tag"; cat <<'EOS'
D="$SCRATCH/hpc-burst-live/$TAG"
sbatch --parsable -A "$ACCOUNT" $SHAPE_OPTS -J "hb-live-$TAG" -o "$D/logs/job-%j.out" --export=ALL,H="$D",RUN_TAG="$TAG" "$D/job.sh" 2>/dev/null
EOS
  } | remote "$host") || { say "$n: FAIL (the submit did not complete)"; return 1; }
  JOBID=$(printf '%s\n' "$reply" | sed -n -E 's/^([0-9][0-9_+]*)(;.*)?$/\1/p' | head -1)
  [ -n "$JOBID" ] || { say "$n: FAIL (the submit returned no job)"; return 1; }
  say "$n: submitted one job; polling every ${POLL_SECONDS}s"
  submit_t=$(now_epoch); limit_s=$(slurm_seconds "${TLIMIT[$n]}")
  while :; do
    state=$(job_state "$host" "$JOBID")
    if [ "$state" = error ]; then
      errs=$((errs+1)); [ $errs -lt 3 ] || { say "$n: FAIL (the queue could not be read three times in a row)"; return 1; }
    else
      errs=0
      [ "$state" = "$last" ] || { say "$n: job state: $state"; last=$state; }
      [ "$state" != gone ] || break
    fi
    [ -z "$INTERRUPTED" ] || { say "$n: FAIL (interrupted)"; return 1; }
    now=$(now_epoch)
    if [ "$state" != PENDING ] && [ "$state" != error ] && [ -z "$run_t" ]; then run_t=$now; fi
    # Only a read that says PENDING can end the wait in the queue: the job can have started since the last good read, so a
    # failed read at the bound tells nothing about a start, and the three-error guard above decides it (review of PR 284, B4).
    if [ "$state" = PENDING ] && [ -z "$run_t" ] && [ $((now - submit_t)) -gt "$pend_max" ]; then
      # The read says the job waits, but it can start in the seconds before the cleanup's cancel (#297). So this ends the wait and
      # nothing more: the cleanup cancels the job by its tag, and settle_real_engine_not_run then reads its history, and only
      # that says NOT RUN (a job that never started, issue #222: exit 3), a FAIL for a start, or a FAIL for a history it cannot read.
      NOT_RUN=1; RE_PENDING_BOUND=$pend_max; RE_PENDING_JOB=$JOBID
      say "$n: the job was still pending after $(fmt_pending "$pend_max") in the queue: cancelling it, then reading its history"; return 3
    fi
    if [ -n "$run_t" ] && [ $((now - run_t)) -gt $((limit_s + margin)) ]; then
      say "$n: FAIL (the job ran past its time limit plus $((margin/60)) minutes; cancelling it)"; return 1
    fi
    sleep "$POLL_SECONDS"
  done
  finished=$JOBID; JOBID=""
  fetch_real_engine "$n" "$tag" "$finished" "$w" || return 1
  st=$(sed -n 's/^state=//p' "$w/final.txt" | head -1)
  log="$w/job.log"
  local passed left
  passed=$(grep -c -E '^--- PASS: TestRealEngine( |$)' "$log" 2>/dev/null)
  left=$(sed -n -E 's/.*processes left in the job: ([0-9]+).*/\1/p' "$log" | tail -1)
  say "$n: job ended ${st:-unknown}; TestRealEngine passed ${passed:-0}; processes left in the job ${left:-unknown}"
  say "$n: the record is the result: read it in the output directory; staged files stay on the cluster (deleting them needs the owner's go)"
  [ "${st%% *}" = COMPLETED ] && [ "${passed:-0}" -ge 1 ] && [ "${left:-1}" = 0 ]
}

slurm_seconds() { local h m s; IFS=: read -r h m s <<<"$1"; echo $(( 10#$h * 3600 + 10#$m * 60 + 10#${s:-0} )); }

# ---------------------------------------------------------------- the pending job's history (#297)

# The sacct start of a job that never started is the bare number 4294967294 (Slurm's NO_VAL, 0xfffffffe, in a field the data parser dumps
# as a plain timestamp), as the real GH200 reply showed (#267, #269; internal/slurm/testdata/v0.0.42/sacct-never-started.json,
# and internal/slurm/parse.go says why). Only that form is read as "never started", and only on a job that is CANCELLED, since a job the
# cancel has not reached yet shows the same start, and with a restart count that is known to be 0, since a requeued job can show only its last execution. A start that is a real time is a job that started. Everything else is a history this
# check cannot read: the same rule as the other rows' (internal/providerctl/conformance, notRun: a read that fails, a job with no record and
# a job that started are each a FAIL), so a form nobody has seen is a FAIL that says so, never a NOT RUN.
NO_VAL_START=4294967294

# The reply is decoded by python3 (-I: no site or user code), which the script did not need before: the host that runs real-engine must have it
# (prepare_real_engine says so before it submits; LIVE_PYTHON names another interpreter, for the tests). A decode, not a regular expression
# over the text (review of PR 300, B2): it takes the reply as ONE JSON document (no repeated key, no NaN or Infinity, nothing after it)
# and wants the errors list empty, exactly one job record, that record the job asked about (its own number, a plain whole number),
# and neither an array nor a heterogeneous job (array.job_id and het.job_id both present and 0: a record that only carries the asked
# number in one of them is another job's), no steps listed, and a time.start that is a whole number. It answers one line:
# "rec <start> <end or -> <CANCELLED or other> <restart count or ->" or "unclear <words>"; the words are this program's own, and the only
# things of the reply that reach the screen are digits (a number is taken only when it is exactly an int: not a boolean, a float, a
# string or a triple). Everything else, the meaning of the start, the end, the state and the restart count, is read below.
IFS= read -r -d '' HISTORY_DECODER <<'PY' || true
import json, sys
def stop(why):
    print("unclear " + why)
    sys.exit(0)
def whole(x):
    return type(x) is int
def keys_once(pairs):
    d = {}
    for k, v in pairs:
        if k in d:
            raise ValueError("a key is there twice")
        d[k] = v
    return d
def no_constant(c):
    raise ValueError("not a number of JSON")
job = int(sys.argv[1])
try:
    doc = json.loads(sys.stdin.read(), object_pairs_hook=keys_once, parse_constant=no_constant)
except Exception:
    stop("the reply is not one JSON document")
errs = doc.get("errors") if type(doc) is dict else None
if type(errs) is not list or len(errs) != 0:
    stop("the reply carries no empty errors list")
jobs = doc.get("jobs")
if type(jobs) is not list or len([j for j in jobs if type(j) is dict and whole(j.get("job_id")) and j["job_id"] == job]) != 1:
    stop("the reply does not list this job exactly once")
if len(jobs) != 1:
    stop("the reply lists more than this job")
rec = jobs[0]
for part in ("array", "het"):
    p = rec.get(part)
    if type(p) is not dict or not whole(p.get("job_id")) or p["job_id"] != 0:
        stop("the record does not show that it is neither an array nor a heterogeneous job")
if rec.get("steps", []) != []:
    stop("the record lists steps")
tm = rec.get("time")
start = tm.get("start") if type(tm) is dict else None
if not whole(start):
    stop("its start is not a plain number")
if not 0 <= start < 2 ** 64:
    stop("its start is a marker of a form not known")
end = tm.get("end")
if not whole(end) or not 0 <= end < 2 ** 64:
    end = "-"
rc = rec.get("restart_cnt")
if not whole(rc) or not 0 <= rc < 2 ** 32:
    rc = "-"
st = rec.get("state")
cur = st.get("current") if type(st) is dict else None
print("rec", start, end, "CANCELLED" if cur == ["CANCELLED"] else "other", rc)
PY

# What the decoder may answer: its own words, or four fields of fixed form. Anything else is not understood.
HISTORY_UNCLEAR_RE='^unclear [A-Za-z ]{1,100}$'
HISTORY_REC_RE='^rec ([0-9]{1,20}) ([0-9]{1,20}|-) (CANCELLED|other) ([0-9]{1,10}|-)$'

# history_verdict <job> <sacct --json reply>: one line, "never", "started <epoch>" or "unclear <what>".
history_verdict() {
  local job=$1 out start end state restart
  case $job in ''|*[!0-9]*) echo "unclear the job number is not a plain number"; return ;; esac
  out=$("${LIVE_PYTHON:-python3}" -I -c "$HISTORY_DECODER" "$job" <<<"$2" 2>/dev/null) || { echo "unclear the reply could not be decoded (python3 did not run it)"; return; }
  if [[ $out =~ $HISTORY_UNCLEAR_RE ]]; then echo "$out"; return; fi
  if [[ $out =~ $HISTORY_REC_RE ]]; then
    start=${BASH_REMATCH[1]}; end=${BASH_REMATCH[2]}; state=${BASH_REMATCH[3]}; restart=${BASH_REMATCH[4]}
  else
    echo "unclear the decoder's answer was not understood"; return
  fi
  if [ "$start" = "$NO_VAL_START" ]; then
    if [ "$state" != CANCELLED ]; then echo "unclear its start is not set but its state is not CANCELLED yet"; return; fi
    # Never started needs affirmative evidence: a job that ran between two polls and was requeued can show, in accounting, only its
    # latest execution, cancelled before it started. Only a restart count that is known, and 0, rules that out (review of PR 300, B1).
    if [ "$restart" != 0 ]; then echo "unclear its restart count is not a known zero"; return; fi
    echo never; return
  fi
  # A time: 1 to 4294967293, ten digits at most. 0 and every marker other than the one above are forms nobody has seen here.
  if [ "${#start}" -gt 10 ] || [ "$((10#$start))" -lt 1 ] || [ "$((10#$start))" -ge "$NO_VAL_START" ]; then echo "unclear its start is a marker of a form not known"; return; fi
  # alpha.JobStarted counts a start that is not before the end as no start; here that is a record this check cannot read either way.
  # An end of 0 is a job still running (sacct has none yet), and the markers are no end either: those are a start and no end.
  if [ "$end" != - ] && [ "${#end}" -le 10 ] && [ "$((10#$end))" -ge 1 ] && [ "$((10#$end))" -lt "$NO_VAL_START" ] && [ "$((10#$end))" -le "$((10#$start))" ]; then
    echo "unclear its end is not after its start"; return
  fi
  echo "started $((10#$start))"
}

# row_json_version <name>: the data_parser version the row's profile names, its jsonDataParser in profiles/<profile>.yaml, which the
# JSON reads the script makes itself name, --json=<v>, as the framework's do (HBEP-4, The Slurm dialect; amended 2027-01-01): a bare
# --json answers in the cluster's own default, which a newer Slurm raises (Slurm 26.05 answers v0.0.45). A row whose profile column is -
# (real-engine, which starts no Provider) takes its host's, profiles/<host>.yaml. The spec's line must be there exactly once, v0.0.<n>
# with nothing after it but a comment; anything else prints nothing and returns 1.
row_json_version() {
  local p=${PROFILE[$1]} v
  [ "$p" != - ] || p=${HOST[$1]}
  [[ $p =~ ^[a-z0-9-]+$ ]] || return 1
  v=$(sed -n -E 's/^  jsonDataParser: (v0\.0\.[0-9]{1,3})( +#.*)?$/\1/p' "$ROOT/profiles/$p.yaml" 2>/dev/null) || return 1
  [[ $v =~ ^v0\.0\.[0-9]{1,3}$ ]] || return 1 # one line only: two hold a newline
  printf '%s\n' "$v"
}

# job_history <host> <job> <version>: the job's accounting record, as sacct --json=<version> (the row's profile's, row_json_version; -X:
# the job, not its steps; -D: every execution, as the real capture was read) with the status of the command on a line of its own before
# it, so that a login banner or a failed command cannot pass for a reply.
job_history() {
  { preamble JOB "$2" JSONV "$3"; cat <<'EOS'
out=$(sacct -j "$JOB" --json="$JSONV" -X -D 2>/dev/null); rc=$?
echo "sacct_rc=$rc"
echo "---SACCT---"
printf '%s\n' "$out"
EOS
  } | remote "$1"
}

# real_engine_history_verdict <host> <job> <version>: history_verdict of what sacct --json=<version> says now, asked up to five times a few seconds apart (LIVE_SACCT_GAP,
# as fetch_real_engine does): accounting can lag the job's leaving the queue by a moment. A "never" or a "started" ends it at once. A read that
# fails, an empty reply and every other "unclear" are asked again, and the last one stands.
real_engine_history_verdict() {
  local host=$1 job=$2 ver=$3 i reply rc body v="unclear sacct was not asked"
  for i in 1 2 3 4 5; do
    [ -z "$INTERRUPTED" ] || { echo "unclear the run was interrupted"; return; }
    if ! reply=$(job_history "$host" "$job" "$ver"); then
      v="unclear the read did not complete"
    else
      rc=$(printf '%s\n' "$reply" | sed -n -E 's/^sacct_rc=([0-9]+)$/\1/p' | head -1)
      body=$(printf '%s\n' "$reply" | sed -n '/^---SACCT---$/,$p' | tail -n +2)
      if [ "$rc" != 0 ]; then v="unclear sacct failed"
      elif [ -z "$(printf '%s' "$body" | tr -d ' \t\r\n')" ]; then v="unclear sacct returned nothing"
      else v=$(history_verdict "$job" "$body"); fi
    fi
    case $v in never|started\ *) break ;; esac
    [ "$i" = 5 ] || sleep "${LIVE_SACCT_GAP:-2}"
  done
  printf '%s\n' "$v"
}

# settle_real_engine_not_run <name> <host>: what the pending bound ends as, once the cleanup has cancelled the job. Returns 0 for a NOT RUN
# (the history says it never started) and 1 for a FAIL, which also takes the NOT RUN back: a job that started, a history that cannot be read,
# a job the cleanup saw left in the queue, and a queue the cleanup could not read (neither has the history of a cancelled job, and each is
# said apart: the one is what was seen, the other what could not be checked). The wait it adds is the sacct reads of
# real_engine_history_verdict (five at most, LIVE_SACCT_GAP apart), after the pending bound and never inside the run's own clock.
settle_real_engine_not_run() {
  local n=$1 host=$2 v
  if [ "$CLEAN_LEFT" -ne 0 ]; then
    NOT_RUN=0
    if [ "$CLEAN_SEEN" -ne 0 ]; then
      say "$n: FAIL (the cleanup left the job in the queue, so its history cannot show that it never started)"
    else
      say "$n: FAIL (the cleanup could not read the queue, so it cannot confirm that the job was cancelled, and its history cannot show that it never started)"
    fi
    return 1
  fi
  v=$(real_engine_history_verdict "$host" "$RE_PENDING_JOB" "$RE_JSON_VERSION")
  case $v in
    never)
      say "$n: NOT RUN (a job was still pending after $(fmt_pending "$RE_PENDING_BOUND") in the queue and was cancelled by its tag; not a failure)"; return 0 ;;
    started\ *)
      NOT_RUN=0; say "$n: FAIL (the job had started by its cancel, with a start time of ${v#started } as sacct gives it: a started job is never NOT RUN)"; return 1 ;;
    *)
      NOT_RUN=0; say "$n: FAIL (the job's history could not be read after its cancel, so it cannot be called a job that never started: ${v#unclear })"; return 1 ;;
  esac
}

# fetch_real_engine <name> <tag> <job> <dir>: the job's log, its final state, and the run's record.
fetch_real_engine() {
  local n=$1 tag=$2 job=$3 w=$4 reply files
  # sacct can lag the job's leaving squeue: ask a few times before calling the state unknown.
  reply=$({ preamble JOB "$job" TAG "$tag" GAP "${LIVE_SACCT_GAP:-2}"; cat <<'EOS'
D="$SCRATCH/hpc-burst-live/$TAG"
final=""
for i in 1 2 3 4 5; do
  final=$(sacct -j "$JOB" -X -n -P -o State,ExitCode 2>/dev/null | head -1 | tr '|' ' ')
  [ -z "$final" ] || break
  sleep "$GAP"
done
echo "final=$final"
echo "---LOG---"
cat "$D/logs/job-$JOB.out" 2>/dev/null
EOS
  } | remote "${HOST[$n]}") || { say "$n: FAIL (the job log could not be fetched)"; return 1; }
  printf '%s\n' "$reply" | sed -n -E 's/^final=([A-Z_]+ [0-9]+:[0-9]+)$/state=\1/p' | head -1 >"$w/final.txt"
  printf '%s\n' "$reply" | sed -n '/^---LOG---$/,$p' | tail -n +2 >"$w/job.log"
  # A fresh directory (w is this run's own), and a failed or empty fetch fails the run: the record
  # reported is this run's.
  mkdir -m 700 "$w/record" || { say "$n: FAIL (the record directory could not be made)"; return 1; }
  if ! flock -o -w 600 "${S[LIVE_LOCK_DIR]}/${HOST[$n]}.lock" timeout 600 ssh -o BatchMode=yes "${HOST[$n]}" \
    "tar -C \"\$SCRATCH/hpc-burst-live/$tag/run-$tag\" -cf - ." 2>>"$OUT/remote.log" | tar -C "$w/record" -xf -; then
    say "$n: FAIL (the run's record could not be fetched)"; return 1
  fi
  files=$(find "$w/record" -type f | wc -l)
  say "$n: record: $files file(s) fetched"
  [ "$files" -gt 0 ] || { say "$n: FAIL (the fetched record is empty)"; return 1; }
}

# ---------------------------------------------------------------- plan

# The build contexts a row's dependency closure is taken in. linux-arm64 is the one the real-engine job's
# binaries are built for; a dependency that only that build imports must still be found.
declare -A CTXENV=([host]="" [linux-arm64]="CGO_ENABLED=0 GOOS=linux GOARCH=arm64")

PLAN_TMP=""

# extract_tree <rev> <dir>: the module's files at rev, without spikes/ and hbep/ (their own modules and prose).
# The plan reads the two ends of the range from these copies, never from the current checkout, which may be
# anywhere else.
extract_tree() {
  git -C "$ROOT" archive "$1" 2>/dev/null | tar -x --anchored --exclude=spikes --exclude=hbep -C "$2" 2>/dev/null
}

# pkg_deps <tree> <context> <package>...: the tree's directories the packages' tests run (relative), one per
# line, then "embed:<path>" lines for the files they embed (paths as go list gives them, nested ones too).
# One go list call lists the closure of all the packages named. Fails when go list fails or prints nothing: a
# partial listing must never read as "nothing covers this".
pkg_deps() {
  local tree root out ctx=$2 p
  local -a targets=()
  tree=$(cd "$1" 2>/dev/null && pwd -P) || return 1
  shift 2
  for p in "$@"; do targets+=("./$p"); done
  # shellcheck disable=SC2086
  out=$( ( cd "$tree" && env ${CTXENV[$ctx]} go list -deps -test -f '{{.Dir}}|{{join .EmbedFiles ","}}' "${targets[@]}" 2>/dev/null ) |
    awk -F'|' -v root="$tree" '
      index($1, root "/") == 1 || $1 == root {
        rel = substr($1, length(root) + 2); if (rel == "") rel = "."
        print rel
        n = split($2, e, ","); for (i = 1; i <= n; i++) if (e[i] != "") print "embed:" rel "/" e[i]
      }' | sort -u ) || return 1
  [ -n "$out" ] || return 1
  printf '%s\n' "$out"
}

# input_matches <file> <inputs>: whether the file is one of the comma-separated inputs (a file, a glob or a directory).
input_matches() {
  local f=$1 inp
  for inp in ${2//,/ }; do
    # shellcheck disable=SC2053
    { [[ $f == $inp ]] || [[ $f == "$inp"/* ]]; } && return 0
  done
  return 1
}

# plan_key <name> <ctx>: sets PLAN_KEY, the key of a row's dependency closure. Rows with the same package and
# stack share it. It sets a variable and forks nothing: the plan calls it for every changed file, row and
# context.
PLAN_KEY=""
plan_key() { PLAN_KEY="${PKG[$1]}|${STACK[$1]:--}|$2"; }

# PLAN_IN holds one entry per closure key and line of that closure ("<key><newline><line>"), so the plan
# tests membership with a variable lookup and runs no pipeline for it. It once tested it with
# printf ... | grep -q under pipefail: bash writes its standard output a line at a time, grep -q exits at the
# first match, and a printf still writing died of SIGPIPE. bash reports no death by SIGPIPE, so the failed
# pipeline read as "not covered" and the row was dropped with exit 0: now and then under load, and every
# time once a listing outgrew the pipe's buffer (#213).
declare -A PLAN_IN=()

# plan_has <key> <line>: whether the line is in the closure of the key.
plan_has() { [ -n "${PLAN_IN[$1$'\n'$2]+x}" ]; }

plan() {
  local range=$1 base head bsha hsha files name pkg ctx side f d b reason key out l
  local -A keys=() reasons=() reason_seen=() hit=()
  local -a lines=()
  case $range in *..*) ;; *) say "live-checks: --plan needs <base>..<head>"; return 2 ;; esac
  base=${range%%..*}; head=${range##*..}
  bsha=$(git -C "$ROOT" rev-parse --verify --quiet "${base}^{commit}" 2>/dev/null) &&
    hsha=$(git -C "$ROOT" rev-parse --verify --quiet "${head:-HEAD}^{commit}" 2>/dev/null) ||
    { say "live-checks: git cannot read that range here"; return 2; }
  case $range in *...*) bsha=$(git -C "$ROOT" merge-base "$bsha" "$hsha" 2>/dev/null) || { say "live-checks: git cannot read that range here"; return 2; } ;; esac
  files=$(git -C "$ROOT" diff --name-only --no-renames "$bsha" "$hsha" -- 2>/dev/null) || { say "live-checks: git cannot read that range here"; return 2; }
  local -a changed=()
  [ -z "$files" ] || mapfile -t changed <<<"$files"
  say "range: $range, ${#changed[@]} file(s) changed"

  PLAN_TMP=$(mktemp -d "${TMPDIR:-/tmp}/hbp.XXXXXX" 2>/dev/null) || { say "live-checks: no scratch directory for the plan"; return 2; }
  trap 'rm -rf "$PLAN_TMP"' EXIT
  mkdir "$PLAN_TMP/base" "$PLAN_TMP/head"
  extract_tree "$bsha" "$PLAN_TMP/base" && extract_tree "$hsha" "$PLAN_TMP/head" || { say "live-checks: the range's trees could not be read"; return 2; }

  # The closure at both ends of the range: a file deleted by the range was a dependency at its base. A row
  # that runs the stack adds the closure of the stack's packages (plan_stack_table), per build context.
  local spkg
  for name in "${NAMES[@]}"; do
    [ "${STATUS[$name]}" = ready ] || continue
    pkg=${PKG[$name]}
    for ctx in ${CONTEXTS[$name]//,/ }; do
      plan_key "$name" "$ctx"; key=$PLAN_KEY
      [ -z "${keys[$key]+x}" ] || continue
      keys[$key]=1
      # The packages of the row that exist at each end of the range (one may be new, or deleted, in it); one go
      # list call per end lists the closure of them all.
      local -a present=()
      for side in base head; do
        present=()
        for spkg in $pkg ${STACK[$name]-}; do
          [ -d "$PLAN_TMP/$side/$spkg" ] && present+=("$spkg")
        done
        [ ${#present[@]} -gt 0 ] || continue
        out=$(pkg_deps "$PLAN_TMP/$side" "$ctx" "${present[@]}") || { say "live-checks: dependency discovery failed for package $pkg ($ctx) at the $side of the range; nothing is planned"; return 2; }
        # Read without a pipeline, and whole: a listing that cannot be read fails the plan as a failed
        # discovery does.
        mapfile -t lines <<<"$out" && [ ${#lines[@]} -gt 0 ] || { say "live-checks: the closure of package $pkg ($ctx) at the $side of the range could not be read; nothing is planned"; return 2; }
        for l in "${lines[@]}"; do PLAN_IN[$key$'\n'$l]=1; done
      done
      for spkg in $pkg ${STACK[$name]-}; do
        [ -d "$PLAN_TMP/base/$spkg" ] || [ -d "$PLAN_TMP/head/$spkg" ] || { say "live-checks: package $spkg exists at neither end of the range; nothing is planned"; return 2; }
      done
    done
  done

  for f in "${changed[@]}"; do
    # The file's directory and name as dirname and basename give them (a file at the root is in "."),
    # without forking.
    case $f in */*) d=${f%/*} ;; *) d=. ;; esac
    b=${f##*/}
    for name in "${NAMES[@]}"; do
      [ "${STATUS[$name]}" = ready ] || continue
      pkg=${PKG[$name]}; reason=""
      case $f in go.mod|go.sum|go.work|go.work.sum) reason="go.mod/go.sum" ;; esac
      if [ -z "$reason" ] && [ "${INPUTS[$name]}" != - ] && input_matches "$f" "${INPUTS[$name]}"; then reason=$f; fi
      if [ -z "$reason" ]; then
        for ctx in ${CONTEXTS[$name]//,/ }; do
          # An embedded file counts wherever it sits and whatever it is called.
          plan_key "$name" "$ctx"
          if plan_has "$PLAN_KEY" "embed:$f"; then reason=$f; break; fi
        done
      fi
      if [ -z "$reason" ]; then
        if [ "$d" = "$pkg" ] || [[ $f == "$pkg"/* ]]; then
          case $b in *.md) ;; *) reason=$pkg ;; esac
        else
          for ctx in ${CONTEXTS[$name]//,/ }; do
            plan_key "$name" "$ctx"
            plan_has "$PLAN_KEY" "$d" || continue
            case $b in
              *_test.go) ;;
              *.go|*.s|*.S|*.c|*.h|*.cc|*.cpp) reason=$d; break ;;
            esac
          done
        fi
      fi
      [ -n "$reason" ] || continue
      hit[$name]=1
      if [ -z "${reason_seen[$name$'\n'$reason]+x}" ]; then
        reason_seen[$name$'\n'$reason]=1
        reasons[$name]="${reasons[$name]:-}$reason"$'\n'
      fi
    done
  done
  local run="" none="" r shown
  for name in "${NAMES[@]}"; do
    [ "${STATUS[$name]}" = ready ] || continue
    if [ -n "${hit[$name]:-}" ]; then
      r=${reasons[$name]}
      shown=$(printf '%s' "$r" | head -6 | paste -sd, - | sed 's/,/, /g')
      [ "$(printf '%s' "$r" | wc -l)" -le 6 ] || shown="$shown, ..."
      say "covered: $name (${KIND[$name]}; gate ${GATES[$name]}): changed $shown"
      run="$run $name"
    else
      none="$none $name"
    fi
  done
  [ -z "$none" ] || say "not covered:${none}"
  for name in "${NAMES[@]}"; do
    [ "${STATUS[$name]}" = pending ] && say "pending: $name (no runnable test on main yet; run it by hand)"
  done
  if [ -n "$run" ]; then say "run:$run"; else say "run: (none) no live test covers this range"; fi
  return 0
}

# ---------------------------------------------------------------- main

MODE=""; RANGE=""; YES=0; PB_ROW=""; PB_DIR=""
declare -a REQUESTED=()
while [ $# -gt 0 ]; do
  case $1 in
    --plan) MODE=plan; RANGE=${2:-}; [ $# -ge 2 ] || usage 2; shift 2 ;;
    --run) MODE=run; shift; while [ $# -gt 0 ] && [[ $1 != -* ]]; do REQUESTED+=("$1"); shift; done ;;
    --list) MODE=list; shift ;;
    --build-prebuilt) MODE=build-prebuilt; [ $# -eq 3 ] || usage 2; PB_ROW=$2; PB_DIR=$3; shift 3 ;;
    --yes) YES=1; shift ;;
    -h|--help) usage 0 ;;
    *) say "live-checks: unknown argument"; usage 2 ;;
  esac
done
[ -n "$MODE" ] || usage 2
load_tables || exit 2

case $MODE in
  list)
    for name in "${NAMES[@]}"; do say "$name  ${KIND[$name]}  ${STATUS[$name]}  gate ${GATES[$name]}"; done
    for name in "${!ALIAS[@]}"; do say "$name  alias  runs ${ALIAS[$name]// /, } in turn"; done | sort
    exit 0 ;;
  plan) plan "$RANGE"; exit $? ;;
  build-prebuilt) build_prebuilt "$PB_ROW" "$PB_DIR"; exit $? ;;
esac

# --run
[ ${#REQUESTED[@]} -gt 0 ] || { say "live-checks: --run needs at least one test name"; exit 2; }
# A bare name for the rows alpha runs (tunnel-hour, gpu-accounting, reach, reach-host-dialed: their Athena rows, and for
# gpu-accounting the one on plgrid-now) stands for them, run one after the other. A Helios row is beta's and runs by its own
# name.
declare -a EXPANDED=()
for name in "${REQUESTED[@]}"; do
  if [ -n "${ALIAS[$name]+x}" ]; then
    # shellcheck disable=SC2206
    EXPANDED+=(${ALIAS[$name]})
  else
    EXPANDED+=("$name")
  fi
done
REQUESTED=("${EXPANDED[@]}")
for name in "${REQUESTED[@]}"; do
  [ -n "${KIND[$name]+x}" ] || { say "live-checks: unknown test (see --list)"; exit 2; }
  [ "${STATUS[$name]}" = ready ] || { say "live-checks: $name is pending and cannot run yet"; exit 2; }
done
# The attach row (issue #735) runs alone: it attaches to a live service deployment, and no cluster row's cleanup, lock or cancel may share its invocation.
if [ ${#REQUESTED[@]} -gt 1 ]; then
  for name in "${REQUESTED[@]}"; do
    [ "$name" != alpha-sano-model-attach ] || { say "live-checks: alpha-sano-model-attach runs alone: it attaches to a live service deployment, and no other row runs with it"; exit 2; }
  done
fi
load_settings || exit 3
# The label comes from the settings, to the rows that post it (export_front_label); one that the caller's shell holds goes to
# no row, so a row that writes no text through the front (the science agent's ruling 1, 2 Nov 2026) never takes one.
unset HPCBURST_FRONT_HOST_LABEL
case " ${REQUESTED[*]} " in *" tunnel-hour-"*) apply_tunnel_lease || exit 3 ;; esac
check_settings "${REQUESTED[@]}" || exit 3
OUT=${S[LIVE_OUT_DIR]}
# Everything private is mode 600 (directories 700), and a tool's own diagnostics, which can name a path,
# go to a log in the output directory, never to the screen. The logs there are raw: the screen is clean,
# the logs are not, and they stay private.
umask 077
mkdir -p "$OUT" 2>/dev/null && chmod 700 "$OUT" 2>/dev/null || { say "live-checks: the output directory could not be made"; exit 3; }
exec 2>>"$OUT/script.log"
: >>"$OUT/remote.log"
CONTROL_DIR=$(mktemp -d "${TMPDIR:-/tmp}/hbl.XXXXXX") || { say "live-checks: no scratch directory for the ssh master"; exit 3; }
trap on_signal INT TERM HUP
trap on_exit EXIT

# worse <a> <b>: the more serious exit code: 1 (failed) over 5 (FINDING) over 3 (refused) over 4 (not run) over 2 over 0.
worse() {
  local c
  for c in 1 5 3 4 2; do { [ "$1" = "$c" ] || [ "$2" = "$c" ]; } && { echo "$c"; return; }; done
  echo 0
}

worst=0
for name in "${REQUESTED[@]}"; do
  rc=0
  if [ "${KIND[$name]}" = cluster ]; then run_cluster "$name" || rc=$?; else run_local "$name" || rc=$?; fi
  worst=$(worse "$worst" "$rc")
  [ "$CLEAN_LEFT" -eq 0 ] || { say "live-checks: a job was left behind; no further test is started"; break; }
  [ -z "$INTERRUPTED" ] || break
done
exit "$worst"
