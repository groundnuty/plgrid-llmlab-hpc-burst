#!/usr/bin/env bash
# Mutation check for the CEL admission rules: it neutralises each rule in a copy
# of the CRD manifests, runs the test that covers it against that copy, and
# fails unless the test fails. A rule whose test still passes is not tested.
#
#   hack/mutate-cel.sh
#   hack/mutate-cel.sh --check-mapping-only
#
# --check-mapping-only runs only the table check below (mutate-cel check-mapping): every rule has a row, every row a
# rule, every test a row names exists in api/v1alpha1/e2e, every problem listed in one pass. It builds nothing but the
# helper and starts no control plane, a second or so, so hack/check.sh runs it in every CI run: a new rule can't merge
# without its row.
#
# For every rule in config/crd (hack/mutate-cel lists them) the script
#   1. writes a copy of the manifests with that one rule's expression replaced by
#      "true", which admits everything, and checks that exactly one file changed;
#   2. starts the control plane (the e2e suite's own, from internal/testenv) on
#      the copy and runs the tests named in the table below;
#   3. expects at least one of those tests to fail, and prints which.
# Before any mutant it runs the unmutated, re-serialised copy and expects every
# mapped test to pass, and to have run: "go test -run" with a pattern that
# matches nothing also exits 0. A rule with no row in the table, or a row for a
# rule that no longer exists, fails the script, so a new rule cannot be added
# untested.
#
# TestVerifyGeneratedCatchesDrift is not run: it fails on every mutant by design.
#
# It takes the same environment as hack/check.sh (HPCBURST_TOOLS_CACHE,
# HPCBURST_TOOLS_BIN for the Kubernetes binaries) and runs about 40 control
# planes one after the other, about ten minutes in all. The test binary is compiled
# once. HPCBURST_BUILD_LOCK, when set, names a lock file (the shared Go build
# lock) that the two compiles take; the runs themselves do not need it. Run it
# under nice. It uses the port block 29200-29219 like the e2e suite, so it must
# not run beside it.
set -euo pipefail

mapping_only=0
case "${1:-}" in
  "") ;;
  --check-mapping-only) mapping_only=1 ;;
  *) echo "usage: hack/mutate-cel.sh [--check-mapping-only]" >&2; exit 2 ;;
esac

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$root"

work=$(mktemp -d "${TMPDIR:-/tmp}/mutate-cel.XXXXXX")
trap 'rm -rf "$work"' EXIT

# rule id | tests that cover it (a go test -run pattern). Ids come from
# "go run ./hack/mutate-cel list config/crd".
table=$(cat <<'TABLE'
allocations:$.spec#0|^TestAllocationNamesAProvider$
allocations:$.spec#1|^TestAllocationNamesAProvider$
allocations:$.spec#2|^TestAllocationProviderIsImmutable$
allocations:$.spec#3|^TestAllocationRefusesAConnectionSecretReference$
allocations:$.spec.forProvider#0|^TestAllocationSubmissionParametersAreImmutable$|^TestAllocationKindOfLeaseIsImmutable$
allocations:$.spec.forProvider#1|^TestAllocationIsABatchJobOrACatalogEntry$
allocations:$.spec.forProvider.batch.memory#0|^TestAllocationMemoryIsNotNegative$
allocations:$.spec.forProvider.batch.timeLimit#0|^TestDurationsArePositiveAndFit$
allocations:$.spec.managementPolicies#0|^TestAllocationManagementPolicies$
allocations:$.spec.managementPolicies#1|^TestAllocationManagementPolicies$
allocations:$.spec.retentionPolicy#0|^TestAllocationRetentionPolicyRule$
allocations:$.spec.retentionPolicy#1|^TestAllocationRetentionUntilGoesWithKeep$
allocations:$.spec.retentionPolicy#2|^TestAllocationRetentionUntilGoesWithKeep$
allocations:$.spec.retentionPolicy.idleLimit#0|^TestDurationsArePositiveAndFit$
allocations:$.status.atProvider.submission#0|^TestAllocationPhasesAndSubmissionStates$
approvalpolicies:$#0|^TestApprovalPolicyNameDerivesFromItsScope$
approvalpolicies:$#1|^TestApprovalPolicyOfAScopeWithATooLongNameIsRefused$
approvalpolicies:$.spec.approvers[]#0|^TestApprovalPolicyApproversNameExactlyOneKind$
approvalpolicies:$.spec.scope#0|^TestApprovalPolicyNamesExactlyOneScope$
approvalpolicies:$.spec.scope.global#0|^TestApprovalPolicyGlobalIsTrueWhenSet$
approvals:$.spec#0|^TestApprovalSpecIsImmutable$
instances:$.spec#0|^TestInstanceSpecIsImmutable$
instances:$.spec#1|^TestInstanceIdentityReference$
instances:$.spec.launch#0|^TestInstanceLaunchCommandAgreesWithMaxNumSeqs$
instances:$.status.gate.referenceDate#0|^TestDatesAreRealCalendarDates$
modeldeployments:$.spec#0|^TestServedDeploymentNeedsAWorkload$
modeldeployments:$.spec#1|^TestServingWindowValidation$
modeldeployments:$.spec#2|^TestServingWindowValidation$
modeldeployments:$.spec#3|^TestServingWindowValidation$
modeldeployments:$.spec#4|^TestShareIsForAServedSource$
modeldeployments:$.spec#5|^TestShareNeedsResourcesWithBothValues$
modeldeployments:$.spec#6|^TestShareRefusesACapInTheFlags$
modeldeployments:$.spec#7|^TestShareHasOneGPUPerInstance$
modeldeployments:$.spec#8|^TestShareHasOneWorker$
modeldeployments:$.spec#9|^TestShareHasAtMostOneInstance$
modeldeployments:$.spec#10|^TestShareWritesOverAllocationZero$
modeldeployments:$.spec#11|^TestShareWritesHedgeWidthOne$
modeldeployments:$.spec#12|^TestShareSetsNoServingWindow$
modeldeployments:$.spec#13|^TestShareSetsNoReleaseWhenUnusable$
modeldeployments:$.spec#14|^TestSharePresenceIsFixedAtCreation$
modeldeployments:$.spec#15|^TestShareRefusesCUDAVisibleDevicesInTheEnv$
modeldeployments:$.spec.leaseLimit#0|^TestDurationsArePositiveAndFit$
modeldeployments:$.spec.model#0|^TestModelDeploymentModelNeverContainsAHash$
modeldeployments:$.spec.providers#0|^TestModelDeploymentProvidersAndInstances$
modeldeployments:$.spec.providers.names#0|^TestModelDeploymentProviderNamesAreOrderedAndUnique$
modeldeployments:$.spec.resources#0|^TestHostShareValidation$
modeldeployments:$.spec.resources.memPerGpu#0|^TestHostShareValidation$
modeldeployments:$.spec.retentionPolicy#0|^TestRetentionPolicy$
modeldeployments:$.spec.retentionPolicy#1|^TestRetentionPolicy$
modeldeployments:$.spec.retentionPolicy#2|^TestRetentionPolicy$
modeldeployments:$.spec.retentionPolicy.idleLimit#0|^TestDurationsArePositiveAndFit$
modeldeployments:$.spec.routing.loadBound#0|^TestRoutingLoadBoundIsAtLeastOne$
modeldeployments:$.spec.routing.loadBound.loose#0|^TestRoutingLoadBoundIsAtLeastOne$
modeldeployments:$.spec.routing.loadBound.loose#1|^TestRoutingLoadBoundHasAtMostTwoDecimals$
modeldeployments:$.spec.routing.loadBound.tight#0|^TestRoutingLoadBoundIsAtLeastOne$
modeldeployments:$.spec.routing.loadBound.tight#1|^TestRoutingLoadBoundHasAtMostTwoDecimals$
modeldeployments:$.spec.routing.maxRequestDuration#0|^TestDurationsArePositiveAndFit$
modeldeployments:$.spec.servingWindow#0|^TestServingWindowValidation$
modeldeployments:$.spec.share.gpuMemory#0|^TestShareGPUMemoryIsPositive$
modeldeployments:$.spec.source#0|^TestModelDeploymentSourceIsServedOrManaged$
modeldeployments:$.spec.source.served#0|^TestTokenizerOtherThanTheCheckpointsIsPinned$
modeldeployments:$.spec.source.served#1|^TestTokenizerOtherThanTheCheckpointsIsPinned$
modeldeployments:$.spec.source.served.checkpoint.hubTokenRef#0|^TestCheckpointHubTokenReferenceNamesExactlyOneSource$
modeldeployments:$.spec.source.served.checkpoint.revision#0|^TestCheckpointRevisionIsAFullCommitID$
modeldeployments:$.spec.source.served.engine.image#0|^TestEngineImageIsARepositoryWithoutATag$
modeldeployments:$.spec.source.served.engine.imageDigest#0|^TestEngineImageDigest$
modeldeployments:$.spec.source.served.env[]#0|^TestEngineEnvironment$
modeldeployments:$.spec.source.served.env[]#1|^TestEngineEnvironment$|^TestEngineEnvironmentCredentialsAreRefusedOnUpdate$
modeldeployments:$.spec.source.served.flags[]#0|^TestEngineFlagsUseLongNamesAndCarryNoKeys$
modeldeployments:$.spec.source.served.flags[]#1|^TestEngineFlagsUseLongNamesAndCarryNoKeys$
modeldeployments:$.spec.source.served.flags[]#2|^TestEngineFlagsUseLongNamesAndCarryNoKeys$
modeldeployments:$.spec.source.served.flags[]#3|^TestEngineFlagsUseLongNamesAndCarryNoKeys$
modeldeployments:$.spec.source.served.flags[]#4|^TestBooleanEngineFlagsTakeTrueOrFalse$
modeldeployments:$.spec.source.served.flags[]#5|^TestBooleanEngineFlagsTakeTrueOrFalse$
modeldeployments:$.spec.source.served.flags[]#6|^TestEngineFlagsRefuseAbbreviationsOfRefusedNames$
modeldeployments:$.spec.source.served.flags[]#7|^TestEngineFlagsRefuseAbbreviationsOfRefusedNames$
modeldeployments:$.spec.source.served.flags[]#8|^TestEngineFlagsRefuseAbbreviationsOfRefusedNames$
modeldeployments:$.spec.source.served.flags[]#9|^TestEngineFlagsRefuseAbbreviationsOfRefusedNames$
modeldeployments:$.spec.source.served.flags[]#10|^TestEngineFlagsThatNameOtherCheckpointsAreRefused$
modeldeployments:$.spec.source.served.flags[]#11|^TestEngineFlagsRefuseEveryPrefixOfAKnownFlag$
modeldeployments:$.spec.source.served.flags[]#12|^TestMaxModelLenIsAPlainPositiveInteger$
modeldeployments:$.spec.source.served.flags[]#13|^TestParallelSizesArePlainPositiveIntegers$
modeldeployments:$.spec.workload.contextTokens#0|^TestContextTokensTypicalIsAtMostLongest$
modeldeployments:$.spec.workloads#0|^TestModelDeploymentWorkloadsListsEachOnce$
modeldeployments:$.status.referenceMisses[].capacityFlags#0|^TestCapacityFlagsAlwaysHoldMaxNumSeqs$
modeldeployments:$.status.referenceMisses[].capacityFlags#1|^TestCapacityFlagNamesAreOneTo64Characters$
modeldeployments:$.status.referenceMisses[].date#0|^TestDatesAreRealCalendarDates$
modeldeployments:$.status.referenceMisses[].share#0|^TestReferenceKeyShareIsAPositiveQuantity$
modeldeployments:$.status.startOutcomes[]#0|^TestStartOutcomesCountsAgree$
modeldeployments:$.status.startOutcomes[]#1|^TestStartOutcomesCountsAgree$
modeldeployments:$.status.startOutcomes[]#2|^TestQualificationFailuresAgree$
modeldeployments:$.status.startOutcomes[].outcomes[]#0|^TestStartOutcomeReasonOnlyForAFailure$
modeldeployments:$.status.startOutcomes[].outcomes[].referenceDate#0|^TestDatesAreRealCalendarDates$
modeldeployments:$.status.suspendedReferences[].capacityFlags#0|^TestCapacityFlagsAlwaysHoldMaxNumSeqs$
modeldeployments:$.status.suspendedReferences[].capacityFlags#1|^TestCapacityFlagNamesAreOneTo64Characters$
modeldeployments:$.status.suspendedReferences[].date#0|^TestDatesAreRealCalendarDates$
modeldeployments:$.status.suspendedReferences[].share#0|^TestReferenceKeyShareIsAPositiveQuantity$
operations:$#0|^TestOperationStatusRemovalDoesNotBypassTheCountGivenBackRules$
operations:$.spec#0|^TestOperationConfirmIsSetOnce$
operations:$.spec#1|^TestOperationSpecIsImmutable$
operations:$.spec#2|^TestOperationSpecIsImmutable$
operations:$.spec#3|^TestOperationSpecIsImmutable$
operations:$.spec#4|^TestScaleOperationSetsScaleAndNothingElse$
operations:$.spec#5|^TestEndOperationSetsEndOrNothingElse$
operations:$.spec#6|^TestReleaseOperationSetsReleaseAndNothingElse$
operations:$.spec#7|^TestOperationConfirmIsRefusedAtCreate$
operations:$.spec.action#0|^TestOperationSpecIsImmutable$
operations:$.spec.end#0|^TestOperationSpecIsImmutable$
operations:$.spec.modelDeploymentRef#0|^TestOperationSpecIsImmutable$
operations:$.spec.owner#0|^TestOperationSpecIsImmutable$
operations:$.spec.release#0|^TestOperationSpecIsImmutable$
operations:$.spec.release#1|^TestReleaseNamesAllocationsOrASelector$
operations:$.spec.release#2|^TestReleaseSelectorIsNotEmpty$
operations:$.spec.scale#0|^TestOperationSpecIsImmutable$
operations:$.status#0|^TestOperationCountGivenBackIsSetOnce$
operations:$.status.countGivenBack#0|^TestOperationCountGivenBackIsSetOnce$
platformprofiles:$.spec#0|^TestPlatformProfileTypedFields$
platformprofiles:$.spec#1|^TestPartitionQOSIsListed$
platformprofiles:$.spec#2|^TestExpectedPerformanceKeyIsUnique$|^TestExpectedPerformanceKeyIsUniqueWithShares$
platformprofiles:$.spec#3|^TestGatewayOnlyOnAManagedProfile$
platformprofiles:$.spec#4|^TestQOSByGPUsQOSIsListed$
platformprofiles:$.spec.drainMargin#0|^TestDurationsArePositiveAndFit$
platformprofiles:$.spec.drainWindow#0|^TestDurationsArePositiveAndFit$
platformprofiles:$.spec.expectedPerformance[].capacityFlags#0|^TestCapacityFlagsAlwaysHoldMaxNumSeqs$
platformprofiles:$.spec.expectedPerformance[].capacityFlags#1|^TestCapacityFlagNamesAreOneTo64Characters$
platformprofiles:$.spec.expectedPerformance[].date#0|^TestDatesAreRealCalendarDates$
platformprofiles:$.spec.expectedPerformance[].share#0|^TestReferenceKeyShareIsAPositiveQuantity$
platformprofiles:$.spec.expectedPerformance[].timePerOutputToken#0|^TestDurationsArePositiveAndFit$
platformprofiles:$.spec.expectedPerformance[].timeToFirstToken#0|^TestDurationsArePositiveAndFit$
platformprofiles:$.spec.handoverMargin#0|^TestDurationsArePositiveAndFit$
platformprofiles:$.spec.health.agentTimeout#0|^TestDurationsArePositiveAndFit$
platformprofiles:$.spec.health.errorOnlyWindow#0|^TestDurationsArePositiveAndFit$
platformprofiles:$.spec.health.kvSkewTimeout#0|^TestDurationsArePositiveAndFit$
platformprofiles:$.spec.health.noProgressTimeout#0|^TestDurationsArePositiveAndFit$
platformprofiles:$.spec.health.probeInterval#0|^TestDurationsArePositiveAndFit$
platformprofiles:$.spec.health.registrationTimeout#0|^TestDurationsArePositiveAndFit$
platformprofiles:$.spec.health.startTimeout#0|^TestDurationsArePositiveAndFit$
platformprofiles:$.spec.inflightWindow#0|^TestDurationsArePositiveAndFit$
platformprofiles:$.spec.lostGrace#0|^TestDurationsArePositiveAndFit$
platformprofiles:$.spec.maxIdle#0|^TestDurationsArePositiveAndFit$
platformprofiles:$.spec.minJobAge#0|^TestDurationsArePositiveAndFit$
platformprofiles:$.spec.partitions[]#0|^TestPartitionTmpDirFeatureNeedsTmpDir$
platformprofiles:$.spec.partitions[]#1|^TestQOSByGPUsIsStrictlyIncreasing$
platformprofiles:$.spec.partitions[].maxTime#0|^TestDurationsArePositiveAndFit$
platformprofiles:$.spec.partitions[].tmpDir#0|^TestPartitionTmpDirRefusesDotDotSegments$
platformprofiles:$.spec.qos[].maxCpusPerJob#0|^TestQOSMaxPerJobCapsArePositive$
platformprofiles:$.spec.qos[].maxCpusPerUser#0|^TestQOSMaxCpusPerUserIsPositive$
platformprofiles:$.spec.qos[].maxGpusPerJob#0|^TestQOSMaxPerJobCapsArePositive$
platformprofiles:$.spec.qos[].maxMemPerJob#0|^TestQOSMaxPerJobCapsArePositive$
platformprofiles:$.spec.qos[].maxMemPerUser#0|^TestQOSMaxMemPerUserIsPositive$
platformprofiles:$.spec.qos[].maxWall#0|^TestDurationsArePositiveAndFit$
platformprofiles:$.spec.restart.backoff#0|^TestDurationsArePositiveAndFit$
platformprofiles:$.spec.restart.stopGrace#0|^TestDurationsArePositiveAndFit$
platformprofiles:$.spec.restart.window#0|^TestDurationsArePositiveAndFit$
platformprofiles:$.spec.stagingDir#0|^TestStagingDirRefusesDotDotSegments$
platformprofiles:$.spec.transport.loginHostBudget#0|^TestLoginHostBudgetBounds$
platformprofiles:$.spec.transport.loginHostBudget#1|^TestLoginHostBudgetBounds$
platformprofiles:$.spec.unknownBound#0|^TestDurationsArePositiveAndFit$
providers:$#0|^TestProviderNamesAreDNS1123Labels$
providers:$.spec.credentialsRef#0|^TestProviderCredentialsReferenceNamesExactlyOneSource$
providers:$.spec.fairShare.earlyHandoverWithin#0|^TestDurationsArePositiveAndFit$
providers:$.spec.fairShare.othersWaitAfter#0|^TestDurationsArePositiveAndFit$
providers:$.spec.keepOnFailure.idleLimit#0|^TestDurationsArePositiveAndFit$
providers:$.spec.stagingDir#0|^TestProviderStagingDirRefusesDotDotSegments$
workloads:$#0|^TestWorkloadNameIsADNS1123Label$
workloads:$.spec#0|^TestWorkloadManagedFirstNeedsManagedSessions$
workloads:$.spec#1|^TestWorkloadSessionAffinityIsImmutable$
workloads:$.spec.model#0|^TestWorkloadModelNeverContainsAHash$
workloads:$.spec.model#1|^TestWorkloadModelIsImmutable$
workloads:$.spec.pinTTL#0|^TestWorkloadPinTTLIsBetween1hAnd7Days$
workloads:$.spec.shape.contextTokens#0|^TestWorkloadShapeTypicalContextIsAtMostLongest$
TABLE
)

lock() {
  if [ -n "${HPCBURST_BUILD_LOCK:-}" ]; then flock "$HPCBURST_BUILD_LOCK" "$@"; else "$@"; fi
}

lock go build -o "$work/mutate-cel" ./hack/mutate-cel
# The table check first: every rule has a row, every row a rule, every named test exists, every problem in one pass.
"$work/mutate-cel" check-mapping config/crd hack/mutate-cel.sh api/v1alpha1/e2e
if [ "$mapping_only" = 1 ]; then exit 0; fi

echo "mutate-cel: compiling the e2e test binary" >&2
lock go test -c -o "$work/e2e.test" ./api/v1alpha1/e2e

# A tree laid out as the test binary expects: it reads ../../../config relative
# to its working directory and finds the repository root by go.mod.
tree=$work/tree
mkdir -p "$tree/hack" "$tree/api/v1alpha1/e2e" "$tree/config"
cp go.mod "$tree/"
cp hack/test-binaries.sh "$tree/hack/"
cp -R config/admission "$tree/config/"
# One test reads HBEP-3's flag table, so the known flag names it checks the
# rules against come from the specification.
mkdir -p "$tree/hbep/0003-resource-model-and-naming"
cp hbep/0003-resource-model-and-naming/README.md "$tree/hbep/0003-resource-model-and-naming/"

# patterns_of "a|b|c" with ^ and $ anchors: the test names, one per line.
test_names() { tr '|' '\n' <<<"$1" | sed -e 's/^\^//' -e 's/\$$//'; }

# run_suite PATTERN LOG: the e2e tests matching PATTERN against $tree/config/crd.
# The host is always the assembled stack, whatever the caller exported.
run_suite() {
  (cd "$tree/api/v1alpha1/e2e" &&
    env -u HPCBURST_TEST_HOST -u HPCBURST_TEST_BARE -u HPCBURST_KUBECONFIG \
      "$work/e2e.test" -test.v -test.count=1 -test.timeout=5m -test.run "$1") >"$2" 2>&1
}

# The rules, in the helper's order; the table check above has matched them to the rows.
mapfile -t listed < <("$work/mutate-cel" list config/crd | cut -f1)
declare -A pattern
# The first "|" ends the id; the rest of the line, further "|" included, is the pattern.
while IFS='|' read -r id rest; do
  [ -n "$id" ] || continue
  pattern["$id"]=$rest
done <<<"$table"

# Baseline: the re-serialised, unmutated manifests pass every mapped test, and
# each of those tests ran.
"$work/mutate-cel" neutralise config/crd "$work/base" -
rm -rf "$tree/config/crd"; cp -R "$work/base" "$tree/config/crd"
all=$(for id in "${listed[@]}"; do test_names "${pattern["$id"]}"; done | sort -u)
union=$(sed -e 's/^/^/' -e 's/$/$/' <<<"$all" | paste -sd'|')
echo "mutate-cel: baseline, $(wc -l <<<"$all") tests on the unmutated manifests" >&2
if ! run_suite "$union" "$work/baseline.log"; then
  echo "BASELINE FAILED: the unmutated manifests do not pass; the log follows" >&2
  tail -40 "$work/baseline.log" >&2
  exit 1
fi
fail=0
while read -r name; do
  if ! grep -q -- "^--- PASS: $name " "$work/baseline.log"; then
    echo "BASELINE: $name did not run and pass" >&2
    fail=1
  fi
done <<<"$all"
if [ "$fail" != 0 ]; then exit 1; fi

killed=0
survived=0
for id in "${listed[@]}"; do
  rm -rf "$work/mutant"
  "$work/mutate-cel" neutralise config/crd "$work/mutant" "$id"
  # diff exits 1 when the trees differ, which is the expected case.
  changed=$( (diff -rq "$work/base" "$work/mutant" || true) | wc -l)
  if [ "$changed" != 1 ]; then
    echo "MUTANT   $id changed $changed files, want exactly 1" >&2
    exit 1
  fi
  rm -rf "$tree/config/crd"; cp -R "$work/mutant" "$tree/config/crd"

  log=$work/run.log
  status=0
  run_suite "${pattern["$id"]}" "$log" || status=$?
  # Failing top-level tests of the mapped set.
  mapfile -t failing < <(grep -E -- '^--- FAIL: ' "$log" | sed -E 's/^--- FAIL: ([^ ]+).*/\1/' | sort -u)
  hit=()
  for name in "${failing[@]}"; do
    while read -r want; do
      if [ "$name" = "$want" ]; then hit+=("$name"); fi
    done < <(test_names "${pattern["$id"]}")
  done
  if [ "$status" != 0 ] && [ "${#hit[@]}" -gt 0 ]; then
    n=$(grep -c -E -- '^\s+--- FAIL: ' "$log" || true)
    printf 'KILLED    %-62s by %s (%s failing subtests)\n' "$id" "${hit[*]}" "$n"
    killed=$((killed + 1))
  else
    printf 'SURVIVED  %-62s tests %s still pass (exit %s)\n' "$id" "${pattern["$id"]}" "$status"
    if [ "$status" != 0 ]; then tail -15 "$log" >&2; fi
    survived=$((survived + 1))
  fi
done

echo "mutate-cel: ${#listed[@]} rules, $killed killed, $survived survived" >&2
if [ "$survived" != 0 ]; then exit 1; fi
