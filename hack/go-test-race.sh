#!/usr/bin/env bash
# The race job's tests (CI's go race, not a required check): go test -race over the packages whose tests drive the most
# concurrency, so that a data race fails a run instead of waiting for a load that shows it. No other job runs -race: the
# race in TestAFreedSlotGoesToTheOlderFifoWhenTheOrderWentStaleThroughACancel (#869) raced on every run and stayed latent.
#
# The packages are the trees below. hack/go-test.sh's own-timeout groups (its groups=( ) table, read from that file, so
# that one table names them) are left out of the packages' run, as hack/go-test.sh's packages mode leaves them out, and a
# group whose package is in these trees then runs on its own under -race and its own timeout, as run_group runs it: every
# one of its tests must pass, and nothing in it may skip. A group of another package does not run here.
#
# ./cmd/hb-agent/... is the agent binary's own tests: its transport runs the frpc and ssh supervisors on goroutines of
# their own, and the tests drive them from another.
#
# A race this finds is a finding: it gets its own fix, and no package or test leaves this list to make the job pass.
set -euo pipefail
cd "$(dirname "$0")/.."

trees=(./cmd/hb-agent/... ./internal/front/... ./internal/agent/... ./internal/agentcli/... ./internal/slurm/... ./internal/providerctl/...)

# The packages' run takes each package under go test's own 10-minute timeout, as hack/go-test.sh's packages mode does.
# The group rows: "name|package|tests|timeout", one per line, from hack/go-test.sh.
mapfile -t rows < <(sed -n '/^groups=(/,/^)/p' hack/go-test.sh | sed -n 's/^[[:space:]]*"\(.*\)"[[:space:]]*$/\1/p')
if [ "${#rows[@]}" -eq 0 ]; then
  echo "FAIL hack/go-test-race.sh: found no group rows in hack/go-test.sh's groups=( ) table" >&2
  exit 1
fi

field() { local IFS='|'; local -a f; read -r -a f <<<"$1"; printf '%s' "${f[$(($2 - 1))]}"; }
regexp() { local IFS='|'; printf '^(%s)$' "$*"; }

# in_trees <package>: whether a group's package ("./internal/agent") is one of the trees' packages.
in_trees() {
  local t
  for t in "${trees[@]}"; do
    case "$1" in "${t%/...}" | "${t%/...}"/*) return 0 ;; esac
  done
  return 1
}

skip=() ours=()
for r in "${rows[@]}"; do
  read -r -a names <<<"$(field "$r" 3)"
  skip+=("${names[@]}")
  in_trees "$(field "$r" 2)" && ours+=("$r")
done

status=0
log=$(mktemp)
trap 'rm -f "$log"' EXIT

echo "go test -race: ${trees[*]}"
go test -race -count=1 -v -skip "$(regexp "${skip[@]}")" "${trees[@]}" 2>&1 | tee "$log" || status=1

for r in "${ours[@]}"; do
  name=$(field "$r" 1) pkg=$(field "$r" 2) timeout=$(field "$r" 4)
  read -r -a tests <<<"$(field "$r" 3)"
  echo "go test -race, the ${name} group of ${pkg}, under ${timeout}"
  out=$(mktemp)
  if go test -race -count=1 -v -timeout "$timeout" -run "$(regexp "${tests[@]}")" "$pkg" 2>&1 | tee "$out" | tee -a "$log"; then
    for t in "${tests[@]}"; do
      if ! grep -q -E "^--- PASS: ${t} \(" "$out"; then
        echo "FAIL hack/go-test-race.sh: ${t} did not run and pass in ${pkg}: renamed, removed or skipped"
        status=1
      fi
    done
    if grep -q -E '^[[:space:]]*--- SKIP: ' "$out"; then
      echo "FAIL hack/go-test-race.sh: the ${name} group skipped a test or a subtest in ${pkg}, which is coverage that did not run"
      status=1
    fi
  else
    status=1
  fi
  rm -f "$out"
done

# A race reported by the detector fails its test, and so the run; name each one here too, so the job's summary shows it.
races=$(grep -c 'WARNING: DATA RACE' "$log" || true)
skips=$(grep -c -E '^\s*--- SKIP' "$log" || true)
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  {
    echo "### go test -race"
    echo "Data races reported: ${races}. Skipped tests: ${skips} (each one is coverage that did not run)."
    if [ "$races" != "0" ]; then
      echo '```'
      grep -E -- '^--- FAIL: ' "$log" | sort -u | head -50
      echo '```'
    fi
  } >>"$GITHUB_STEP_SUMMARY"
fi
echo "go test -race: ${races} data race report(s), ${skips} skipped test(s), status ${status}"
exit "$status"
