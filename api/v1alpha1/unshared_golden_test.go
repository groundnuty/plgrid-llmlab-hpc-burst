package v1alpha1

import (
	"encoding/json"
	"testing"
)

// The unshared path, pinned as main serves it before HBEP-259's phase 1 (amended 2026-12-29): a deployment that
// declares no share runs exactly as today, so its spec, and a profile's, serialise to the same bytes whatever phase 1
// adds. Each expected text below was written by hand from the types on main and checked there before any phase 1
// field existed; nothing here builds it from the code under test. A field phase 1 adds must be omitted when unset, or
// these fail.
func TestUnsharedSpecsSerialiseAsOnMain(t *testing.T) {
	const commit40 = "0123456789abcdef0123456789abcdef01234567"
	const digest = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
	md := ModelDeploymentSpec{
		Model: "example-27b",
		Source: ModelSource{Served: &ServingSpec{
			Checkpoint: CheckpointSpec{Repository: "example-org/example-1b", Revision: commit40},
			Engine:     EngineSpec{Name: "vllm", Version: "0.32.0", ImageDigest: digest, Image: "docker.io/vllm/vllm-openai"},
			Flags:      []EngineFlag{{Name: "max-model-len", Value: "32768"}, {Name: "tensor-parallel-size", Value: "2"}},
		}},
		Instances:          2,
		WorkersPerInstance: i32p(2),
		HedgeWidth:         i32p(2),
		OverAllocation:     i32p(1),
		Providers:          ProviderSelection{Names: []string{"helios-a"}},
		RetentionPolicy:    &RetentionPolicy{Mode: RetentionKeep, ReleaseWhenUnusable: true},
		Resources:          &HostShare{CPUsPerGPU: i32p(8)},
		Workload: &DeploymentWorkload{
			ContextTokens: ContextTokens{Typical: 4096}, OutputTokens: OutputTokens{Typical: 512}, TargetSessions: 4,
		},
	}
	const wantMD = `{"model":"example-27b","source":{"served":{"checkpoint":{"repository":"example-org/example-1b","revision":"0123456789abcdef0123456789abcdef01234567"},` +
		`"engine":{"name":"vllm","version":"0.32.0","imageDigest":"sha256:2222222222222222222222222222222222222222222222222222222222222222","image":"docker.io/vllm/vllm-openai"},` +
		`"flags":[{"name":"max-model-len","value":"32768"},{"name":"tensor-parallel-size","value":"2"}]}},` +
		`"instances":2,"workersPerInstance":2,"hedgeWidth":2,"overAllocation":1,"providers":{"names":["helios-a"]},` +
		`"retentionPolicy":{"mode":"Keep","releaseWhenUnusable":true},"resources":{"cpusPerGpu":8},` +
		`"workload":{"contextTokens":{"typical":4096},"outputTokens":{"typical":512},"targetSessions":4}}`
	requireJSON(t, "an unshared ModelDeployment's spec", md, wantMD)

	prof := PlatformProfileSpec{
		ProviderKind: PlatformBatch,
		Partitions: []PartitionProfile{{
			Name: "example-gpu", AcceleratorClass: AcceleratorClass{GPUModel: "A100", CPUArch: "x86_64"},
			GPUsPerNode: i32p(4), CPUsPerGPU: i32p(16), MemPerGPU: q("120Gi"),
		}},
		ExpectedPerformance: []ExpectedPerformance{{
			ReferenceKey: ReferenceKey{
				DeploymentID: "0123456789ab", CapacityFlags: map[string]FlagValue{"max-num-seqs": "16"},
				Sessions: 8, ContextTokens: 1024, OutputTokens: 128,
			},
			TimePerOutputToken: "20ms", TimeToFirstToken: "400ms",
			Method: "an invented method", Source: "an invented source", Date: "2026-11-10",
		}},
	}
	const wantProfile = `{"providerKind":"batch","partitions":[{"name":"example-gpu","gpuModel":"A100","cpuArch":"x86_64","gpusPerNode":4,"cpusPerGpu":16,"memPerGpu":"120Gi"}],` +
		`"expectedPerformance":[{"deploymentID":"0123456789ab","capacityFlags":{"max-num-seqs":"16"},"sessions":8,"contextTokens":1024,"outputTokens":128,` +
		`"timePerOutputToken":"20ms","timeToFirstToken":"400ms","method":"an invented method","source":"an invented source","date":"2026-11-10"}],` +
		`"holdRelease":false}`
	requireJSON(t, "an unshared PlatformProfile's spec", prof, wantProfile)

	// A deployment's record of a missed whole-GPU reference carries the same key, so its status keeps its bytes too.
	miss := ReferenceMiss{
		PlatformProfile: "example-profile",
		ReferenceKey: ReferenceKey{
			DeploymentID: "0123456789ab", CapacityFlags: map[string]FlagValue{"max-num-seqs": "16"},
			Sessions: 8, ContextTokens: 1024, OutputTokens: 128,
		},
		Date: "2026-11-10", InstanceUID: "uid-1", AllocationUID: "uid-2",
	}
	const wantMiss = `{"platformProfile":"example-profile","deploymentID":"0123456789ab","capacityFlags":{"max-num-seqs":"16"},"sessions":8,"contextTokens":1024,"outputTokens":128,` +
		`"date":"2026-11-10","instanceUID":"uid-1","allocationUID":"uid-2","time":null}`
	requireJSON(t, "a whole-GPU reference miss", miss, wantMiss)
}

// requireJSON fails unless v marshals to exactly want.
func requireJSON(t *testing.T, what string, v any, want string) {
	t.Helper()
	got, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
	if string(got) != want {
		t.Errorf("%s serialises as\n%s\nwant (main's)\n%s", what, got, want)
	}
}
