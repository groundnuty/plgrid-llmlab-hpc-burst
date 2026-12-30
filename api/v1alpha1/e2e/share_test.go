package e2e

// HBEP-259's phase 1 declaration at admission (Phase 1, The declaration, Validation at admission; amended
// 2026-12-29 and 2026-12-30): a deployment with spec.share sets spec.resources with both values; neither
// gpu-memory-utilization nor kv-cache-memory-bytes in its flags; no CUDA_VISIBLE_DEVICES in its env; one GPU per Instance; workersPerInstance 1 and instances at most 1;
// overAllocation 0 and hedgeWidth 1 written explicitly ("their schema defaults, 1 and the hedge width's, are applied
// before CEL, so a spec that omits them is refused, never silently hedged"); no servingWindow and no
// releaseWhenUnusable; a share is for a served source only, and its presence is fixed at creation (the science
// agent's ruling of 29 Dec 2026). Every fixture is a user's YAML sent as written (unstructured), so the API server
// applies the schema defaults exactly as for kubectl: a case that omits overAllocation or hedgeWidth really omits it.
// Each refusal breaks one rule of a valid shared deployment and names that rule's message, written out here; each
// acceptance is a value the rule must let through. That a deployment without a share is untouched by every rule is
// unshared_golden_test.go's.

import (
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// sharedMDYAML is a valid deployment with a share, as a user writes it for phase 1.
const sharedMDYAML = `
apiVersion: hpcburst.groundnuty.github.io/v1alpha1
kind: ModelDeployment
metadata:
  name: placeholder
spec:
  model: example-3b
  source:
    served:
      checkpoint:
        repository: example-org/example-3b
        revision: "0123456789abcdef0123456789abcdef01234567"
      engine:
        name: vllm
        version: "0.35.0"
        imageDigest: "sha256:2222222222222222222222222222222222222222222222222222222222222222"
        image: docker.io/vllm/vllm-openai
      flags:
      - name: max-model-len
        value: "32768"
  instances: 1
  overAllocation: 0
  hedgeWidth: 1
  providers:
    names: [example-provider]
  resources:
    cpusPerGpu: 4
    memPerGpu: 60Gi
  share:
    gpuMemory: 24Gi
    with: [example-other]
  workload:
    contextTokens:
      typical: 4096
    outputTokens:
      typical: 512
    targetSessions: 4
`

// The messages of phase 1's rules, as the API server returns them.
const (
	msgShareServed       = "spec.share is for a served source only"
	msgShareResources    = "a deployment with spec.share sets spec.resources with both cpusPerGpu and memPerGpu"
	msgShareCap          = "a deployment with spec.share sets neither gpu-memory-utilization nor kv-cache-memory-bytes in its flags"
	msgShareDevices      = "a deployment with spec.share sets no CUDA_VISIBLE_DEVICES in source.served.env"
	msgShareOneGPU       = "a deployment with spec.share has one GPU per Instance"
	msgShareWorkers      = "a deployment with spec.share has workersPerInstance 1"
	msgShareInstances    = "a deployment with spec.share has instances 0 or 1"
	msgShareOverAlloc    = "a deployment with spec.share writes overAllocation: 0"
	msgShareHedge        = "a deployment with spec.share writes hedgeWidth: 1"
	msgShareWindow       = "a deployment with spec.share sets no servingWindow"
	msgShareUnusable     = "a deployment with spec.share sets no retentionPolicy.releaseWhenUnusable"
	msgShareGPUMemory    = "share.gpuMemory must be positive"
	msgRefShareQuantity  = "share is a positive quantity of GPU memory"
	msgSharePresence     = "spec.share can't be added to or removed from an existing deployment: create a new ModelDeployment"
	msgUniqueWithSharing = "and share and coTenancy where set"
)

// shareCase is one edit of sharedMDYAML; want is the refusal's message, empty for an acceptance.
type shareCase struct {
	name string
	edit func(t *testing.T, u *unstructured.Unstructured)
	want string
}

// runShareCases creates sharedMDYAML with each case's edit and expects the case's verdict.
func runShareCases(t *testing.T, cases []shareCase) {
	t.Helper()
	ns := newNamespace(t)
	for _, tc := range cases {
		verdict := "accept "
		if tc.want != "" {
			verdict = "refuse "
		}
		t.Run(verdict+tc.name, func(t *testing.T) {
			u := fromYAML(t, sharedMDYAML, ns, uniq("shared"))
			tc.edit(t, u)
			err := c.Create(bg(), u)
			if tc.want == "" {
				must(t, err, "create a shared deployment with "+tc.name)
				return
			}
			requireRefused(t, err, tc.want)
		})
	}
}

// unset removes a field of a manifest, by its path.
func unset(u *unstructured.Unstructured, path ...string) {
	unstructured.RemoveNestedField(u.Object, path...)
}

// asWritten accepts the valid shared deployment itself.
var asWritten = shareCase{"the valid shared deployment as written", func(*testing.T, *unstructured.Unstructured) {}, ""}

// Rule modeldeployments:$.spec#4: a share is for a served source.
func TestShareIsForAServedSource(t *testing.T) {
	runShareCases(t, []shareCase{
		{"a share on a managed catalog entry", func(t *testing.T, u *unstructured.Unstructured) {
			setField(t, u, map[string]any{"managed": map[string]any{"platform": "example-managed", "catalogName": "example-3b"}}, "spec", "source")
			unset(u, "spec", "workload")
		}, msgShareServed},
		asWritten,
	})
}

// Rule modeldeployments:$.spec#5: spec.resources with both cpusPerGpu and memPerGpu.
func TestShareNeedsResourcesWithBothValues(t *testing.T) {
	runShareCases(t, []shareCase{
		{"no resources", func(t *testing.T, u *unstructured.Unstructured) { unset(u, "spec", "resources") }, msgShareResources},
		{"resources with cpusPerGpu alone", func(t *testing.T, u *unstructured.Unstructured) {
			unset(u, "spec", "resources", "memPerGpu")
		}, msgShareResources},
		{"resources with memPerGpu alone", func(t *testing.T, u *unstructured.Unstructured) {
			unset(u, "spec", "resources", "cpusPerGpu")
		}, msgShareResources},
		asWritten,
	})
}

// Rule modeldeployments:$.spec#6: no cap flag; the framework sets the cap.
func TestShareRefusesACapInTheFlags(t *testing.T) {
	runShareCases(t, []shareCase{
		{"gpu-memory-utilization", func(t *testing.T, u *unstructured.Unstructured) { addFlag(t, u, "gpu-memory-utilization", "0.3") }, msgShareCap},
		{"kv-cache-memory-bytes", func(t *testing.T, u *unstructured.Unstructured) { addFlag(t, u, "kv-cache-memory-bytes", "8589934592") }, msgShareCap},
		{"gpu_memory_utilization, the underscore spelling", func(t *testing.T, u *unstructured.Unstructured) {
			addFlag(t, u, "gpu_memory_utilization", "0.3")
		}, msgShareCap},
		{"kv_cache_memory_bytes, the underscore spelling", func(t *testing.T, u *unstructured.Unstructured) {
			addFlag(t, u, "kv_cache_memory_bytes", "8589934592")
		}, msgShareCap},
		{"another capacity flag, max-num-seqs", func(t *testing.T, u *unstructured.Unstructured) { addFlag(t, u, "max-num-seqs", "16") }, ""},
		asWritten,
	})
}

// Rule modeldeployments:$.spec#7: one GPU per Instance.
func TestShareHasOneGPUPerInstance(t *testing.T) {
	runShareCases(t, []shareCase{
		{"tensor-parallel-size 2", func(t *testing.T, u *unstructured.Unstructured) { addFlag(t, u, "tensor-parallel-size", "2") }, msgShareOneGPU},
		{"pipeline-parallel-size 4", func(t *testing.T, u *unstructured.Unstructured) { addFlag(t, u, "pipeline-parallel-size", "4") }, msgShareOneGPU},
		{"tensor_parallel_size 2, the underscore spelling", func(t *testing.T, u *unstructured.Unstructured) {
			addFlag(t, u, "tensor_parallel_size", "2")
		}, msgShareOneGPU},
		{"tensor-parallel-size 1, then 2", func(t *testing.T, u *unstructured.Unstructured) {
			addFlag(t, u, "tensor-parallel-size", "1")
			addFlag(t, u, "tensor-parallel-size", "2")
		}, msgShareOneGPU},
		{"tensor-parallel-size 1", func(t *testing.T, u *unstructured.Unstructured) { addFlag(t, u, "tensor-parallel-size", "1") }, ""},
		{"both sizes 1", func(t *testing.T, u *unstructured.Unstructured) {
			addFlag(t, u, "tensor-parallel-size", "1")
			addFlag(t, u, "pipeline-parallel-size", "1")
		}, ""},
		asWritten,
	})
}

// Rule modeldeployments:$.spec#8: workersPerInstance 1.
func TestShareHasOneWorker(t *testing.T) {
	runShareCases(t, []shareCase{
		{"workersPerInstance 2", func(t *testing.T, u *unstructured.Unstructured) {
			setField(t, u, int64(2), "spec", "workersPerInstance")
		}, msgShareWorkers},
		{"workersPerInstance 1, written", func(t *testing.T, u *unstructured.Unstructured) {
			setField(t, u, int64(1), "spec", "workersPerInstance")
		}, ""},
		asWritten,
	})
}

// Rule modeldeployments:$.spec#9: instances at most 1.
func TestShareHasAtMostOneInstance(t *testing.T) {
	runShareCases(t, []shareCase{
		{"instances 2", func(t *testing.T, u *unstructured.Unstructured) { setField(t, u, int64(2), "spec", "instances") }, msgShareInstances},
		{"instances 0", func(t *testing.T, u *unstructured.Unstructured) { setField(t, u, int64(0), "spec", "instances") }, ""},
		{"instances left out, so its default 1", func(t *testing.T, u *unstructured.Unstructured) { unset(u, "spec", "instances") }, ""},
		asWritten,
	})
	t.Run("refuse a scale-up of an existing shared deployment to instances 2", func(t *testing.T) {
		u := fromYAML(t, sharedMDYAML, newNamespace(t), uniq("shared"))
		must(t, c.Create(bg(), u), "create the shared deployment")
		got := &unstructured.Unstructured{}
		got.SetGroupVersionKind(u.GroupVersionKind())
		must(t, c.Get(bg(), objKey(u), got), "read it back")
		setField(t, got, int64(2), "spec", "instances")
		requireRefused(t, c.Update(bg(), got), msgShareInstances)
	})
}

// Rule modeldeployments:$.spec#10: overAllocation 0, written; its schema default, 1, is refused.
func TestShareWritesOverAllocationZero(t *testing.T) {
	runShareCases(t, []shareCase{
		{"overAllocation left out, so its default 1", func(t *testing.T, u *unstructured.Unstructured) { unset(u, "spec", "overAllocation") }, msgShareOverAlloc},
		{"overAllocation 1, written", func(t *testing.T, u *unstructured.Unstructured) { setField(t, u, int64(1), "spec", "overAllocation") }, msgShareOverAlloc},
		asWritten,
	})
	t.Run("refuse an existing shared deployment's overAllocation raised to 1", func(t *testing.T) {
		got := createAndRead(t, newNamespace(t), sharedMDYAML, nil)
		setField(t, got, int64(1), "spec", "overAllocation")
		requireRefused(t, c.Update(bg(), got), msgShareOverAlloc)
	})
}

// createAndRead creates a user's manifest, edited by edit when it isn't nil, and returns it as the API server holds it,
// with the resourceVersion an update needs.
func createAndRead(t *testing.T, ns, doc string, edit func(*unstructured.Unstructured)) *unstructured.Unstructured {
	t.Helper()
	u := fromYAML(t, doc, ns, uniq("md"))
	if edit != nil {
		edit(u)
	}
	must(t, c.Create(bg(), u), "create "+u.GetName())
	got := &unstructured.Unstructured{}
	got.SetGroupVersionKind(u.GroupVersionKind())
	must(t, c.Get(bg(), objKey(u), got), "read back "+u.GetName())
	return got
}

// Rule modeldeployments:$.spec#14: a share's presence is fixed at creation, as servingWindow's is (the science agent's
// ruling of 29 Dec 2026: "an edit must not be able to cause an outage at the next drain"). Adding one by update and
// removing one are refused; its values may change. The deployment created without a share keeps every other rule of a
// share, so only this one can refuse the share's addition.
func TestSharePresenceIsFixedAtCreation(t *testing.T) {
	ns := newNamespace(t)
	withoutShare := func(u *unstructured.Unstructured) { unset(u, "spec", "share") }
	t.Run("refuse a share added to a deployment created without one", func(t *testing.T) {
		got := createAndRead(t, ns, sharedMDYAML, withoutShare)
		setField(t, got, map[string]any{"gpuMemory": "24Gi", "with": []any{"example-other"}}, "spec", "share")
		requireRefused(t, c.Update(bg(), got), msgSharePresence)
	})
	t.Run("refuse the share removed from a deployment created with one", func(t *testing.T) {
		got := createAndRead(t, ns, sharedMDYAML, nil)
		unset(got, "spec", "share")
		requireRefused(t, c.Update(bg(), got), msgSharePresence)
	})
	t.Run("accept a share's gpuMemory changed", func(t *testing.T) {
		got := createAndRead(t, ns, sharedMDYAML, nil)
		setField(t, got, "32Gi", "spec", "share", "gpuMemory")
		must(t, c.Update(bg(), got), "change the share's gpuMemory")
	})
	t.Run("accept a share's with changed", func(t *testing.T) {
		got := createAndRead(t, ns, sharedMDYAML, nil)
		setField(t, got, []any{"example-other", "example-third"}, "spec", "share", "with")
		must(t, c.Update(bg(), got), "change the share's with")
	})
	t.Run("accept a deployment without a share updated without one", func(t *testing.T) {
		got := createAndRead(t, ns, sharedMDYAML, withoutShare)
		setField(t, got, int64(0), "spec", "instances")
		must(t, c.Update(bg(), got), "update a deployment without a share")
	})
}

// addEnv appends an environment variable to a manifest's spec.source.served.env.
func addEnv(t *testing.T, u *unstructured.Unstructured, name, value string) {
	t.Helper()
	env, _, err := unstructured.NestedSlice(u.Object, "spec", "source", "served", "env")
	must(t, err, "read the env")
	env = append(env, map[string]any{"name": name, "value": value})
	must(t, unstructured.SetNestedSlice(u.Object, env, "spec", "source", "served", "env"), "set the env")
}

// Rule modeldeployments:$.spec#15: no CUDA_VISIBLE_DEVICES in the engine's env (amended 2026-12-30: "the framework
// names the engine's device, and the agent's replacement of any such value is the second line of defence"). Refused
// with a share, whatever its value and beside other variables, at creation and when an update of a shared deployment
// adds it; another variable, a longer name that only starts with it, and the variable on a deployment without a share
// are accepted (unshared_golden_test.go also admits it on main's unshared fixture).
func TestShareRefusesCUDAVisibleDevicesInTheEnv(t *testing.T) {
	runShareCases(t, []shareCase{
		{"CUDA_VISIBLE_DEVICES 0", func(t *testing.T, u *unstructured.Unstructured) { addEnv(t, u, "CUDA_VISIBLE_DEVICES", "0") }, msgShareDevices},
		{"CUDA_VISIBLE_DEVICES empty", func(t *testing.T, u *unstructured.Unstructured) { addEnv(t, u, "CUDA_VISIBLE_DEVICES", "") }, msgShareDevices},
		{"CUDA_VISIBLE_DEVICES after another variable", func(t *testing.T, u *unstructured.Unstructured) {
			addEnv(t, u, "VLLM_LOGGING_LEVEL", "INFO")
			addEnv(t, u, "CUDA_VISIBLE_DEVICES", "1,2")
		}, msgShareDevices},
		{"another variable, VLLM_LOGGING_LEVEL", func(t *testing.T, u *unstructured.Unstructured) {
			addEnv(t, u, "VLLM_LOGGING_LEVEL", "INFO")
		}, ""},
		{"a longer name, CUDA_VISIBLE_DEVICES_0", func(t *testing.T, u *unstructured.Unstructured) {
			addEnv(t, u, "CUDA_VISIBLE_DEVICES_0", "0")
		}, ""},
		{"CUDA_VISIBLE_DEVICES on the deployment without its share", func(t *testing.T, u *unstructured.Unstructured) {
			unset(u, "spec", "share")
			addEnv(t, u, "CUDA_VISIBLE_DEVICES", "0")
		}, ""},
		asWritten,
	})
	t.Run("refuse CUDA_VISIBLE_DEVICES added by an update of a shared deployment", func(t *testing.T) {
		got := createAndRead(t, newNamespace(t), sharedMDYAML, nil)
		addEnv(t, got, "CUDA_VISIBLE_DEVICES", "0")
		requireRefused(t, c.Update(bg(), got), msgShareDevices)
	})
}

// Rule modeldeployments:$.spec#11: hedgeWidth 1, written; its schema default, 2, is refused.
func TestShareWritesHedgeWidthOne(t *testing.T) {
	runShareCases(t, []shareCase{
		{"hedgeWidth left out, so its default 2", func(t *testing.T, u *unstructured.Unstructured) { unset(u, "spec", "hedgeWidth") }, msgShareHedge},
		{"hedgeWidth 2, written", func(t *testing.T, u *unstructured.Unstructured) { setField(t, u, int64(2), "spec", "hedgeWidth") }, msgShareHedge},
		asWritten,
	})
}

// Rule modeldeployments:$.spec#12: no servingWindow.
func TestShareSetsNoServingWindow(t *testing.T) {
	runShareCases(t, []shareCase{
		{"a serving window", func(t *testing.T, u *unstructured.Unstructured) { setField(t, u, "2h", "spec", "servingWindow") }, msgShareWindow},
		asWritten,
	})
}

// Rule modeldeployments:$.spec#13: no releaseWhenUnusable.
func TestShareSetsNoReleaseWhenUnusable(t *testing.T) {
	runShareCases(t, []shareCase{
		{"releaseWhenUnusable", func(t *testing.T, u *unstructured.Unstructured) {
			setField(t, u, map[string]any{"mode": "Keep", "releaseWhenUnusable": true}, "spec", "retentionPolicy")
		}, msgShareUnusable},
		{"releaseWhenUnusable false, written", func(t *testing.T, u *unstructured.Unstructured) {
			setField(t, u, map[string]any{"mode": "Keep", "releaseWhenUnusable": false}, "spec", "retentionPolicy")
		}, ""},
		{"a retention policy of ReleaseWhenIdle", func(t *testing.T, u *unstructured.Unstructured) {
			setField(t, u, map[string]any{"mode": "ReleaseWhenIdle", "idleLimit": "30m"}, "spec", "retentionPolicy")
		}, ""},
		asWritten,
	})
}

// Rule modeldeployments:$.spec.share.gpuMemory#0: a positive share; and the share's own schema.
func TestShareGPUMemoryIsPositive(t *testing.T) {
	runShareCases(t, []shareCase{
		{"gpuMemory 0", func(t *testing.T, u *unstructured.Unstructured) { setField(t, u, "0", "spec", "share", "gpuMemory") }, msgShareGPUMemory},
		{"gpuMemory -1Gi", func(t *testing.T, u *unstructured.Unstructured) { setField(t, u, "-1Gi", "spec", "share", "gpuMemory") }, msgShareGPUMemory},
		{"no gpuMemory", func(t *testing.T, u *unstructured.Unstructured) { unset(u, "spec", "share", "gpuMemory") }, "gpuMemory"},
		{"a name twice in with", func(t *testing.T, u *unstructured.Unstructured) {
			setField(t, u, []any{"example-other", "example-other"}, "spec", "share", "with")
		}, "with"},
		{"a with name that is no object name", func(t *testing.T, u *unstructured.Unstructured) {
			setField(t, u, []any{"Example_Other"}, "spec", "share", "with")
		}, "with"},
		{"16 names in with", func(t *testing.T, u *unstructured.Unstructured) { setField(t, u, names(16), "spec", "share", "with") }, "with"},
		{"gpuMemory 1, one byte", func(t *testing.T, u *unstructured.Unstructured) { setField(t, u, "1", "spec", "share", "gpuMemory") }, ""},
		{"gpuMemory as an integer of bytes", func(t *testing.T, u *unstructured.Unstructured) {
			setField(t, u, int64(25769803776), "spec", "share", "gpuMemory")
		}, ""},
		{"no with: the deployment runs alone, capped", func(t *testing.T, u *unstructured.Unstructured) { unset(u, "spec", "share", "with") }, ""},
		{"15 names in with", func(t *testing.T, u *unstructured.Unstructured) { setField(t, u, names(15), "spec", "share", "with") }, ""},
		asWritten,
	})
	t.Run("the share is stored as written", func(t *testing.T) {
		u := fromYAML(t, sharedMDYAML, newNamespace(t), uniq("shared"))
		must(t, c.Create(bg(), u), "create the shared deployment")
		spec := storedSpec(t, u)
		share, _, _ := unstructured.NestedMap(spec, "share")
		requireSameJSON(t, "share", share, `{"gpuMemory": "24Gi", "with": ["example-other"]}`)
	})
}

// names is n distinct deployment names.
func names(n int) []any {
	var out []any
	for i := range n {
		out = append(out, "example-"+string(rune('a'+i)))
	}
	return out
}
