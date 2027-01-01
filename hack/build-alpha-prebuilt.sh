#!/usr/bin/env bash
# Builds an alpha row's prebuilt set: what hack/live-checks.sh --run <row> would build before the row's run, built here, for a run on a
# host with no room for the builds (LIVE_ALPHA_PREBUILT, in the live settings of that host).
#
#   hack/build-alpha-prebuilt.sh <row> <dir>
#
# <row> is a row that runs the stack (alpha-*, beta-* and tunnel-hour-*, less the pre-staging rows), by its own name, not an alias. <dir> is a
# new or empty directory outside the checkout. It receives <row>.test, bin/ (hpcburst, hpcburst-controller, hpcburst-front), agent-builds/ (hb-agent and frpc for
# each cpuArch, and Envoy's builds for the router rows) and, for the bulk row, test-shim/, and last a MANIFEST of the commit, the row, the Go
# that built it and the sha256 of every file. Build on a host of the running host's kind (the same OS, architecture and C library: the
# host binaries and the test binary run there), with the pinned Go first on PATH (go.mod's go line, pinned in hack/go-pins.txt, on linux/amd64;
# hack/fetch-go.sh installs it; any other go version is refused, exit 3), in a clean checkout of the commit to run (any change, an untracked
# file too, is refused, exit 3), with the network that hack/fetch-frp.sh and hack/fetch-envoy.sh need. Then copy <dir> to the running host with its modes (tar, or
# rsync -a), onto its LIVE_OUT_DIR's file system, and run the row there from a clean checkout of the same commit (docs/alpha-runbook.md,
# "Running a row from a prebuilt set").
#
# It is hack/live-checks.sh --build-prebuilt, which holds the one build that both it and a live run make (alpha_build), so the two
# cannot drift, and the check the live run makes of the set (check_prebuilt). Its own lines name no path; the build tools' output, which it
# passes through as they run, names the set's paths: it is a build's output, not a text to post. Exit: 0 built; 1 a build failed; 2 usage;
# 3 refused.
set -u
exec "$(dirname "${BASH_SOURCE[0]}")/live-checks.sh" --build-prebuilt "$@"
