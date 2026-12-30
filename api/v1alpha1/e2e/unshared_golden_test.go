package e2e

// The unshared path through admission, pinned as main serves it before HBEP-259's phase 1 (amended 2026-12-29): "Each
// rule below reduces to today's behaviour for a deployment that declares no share". Every fixture is a user's YAML,
// sent as written (unstructured), so the API server's defaults apply to it as they would to kubectl's; no Go struct
// stands between the text and the server. The stored specs below were written by hand from main's CRDs and checked
// against main's API server before any phase 1 field existed: they are main's behaviour, not derived from the code
// under test. The cases of TestUnsharedDeploymentsAreAdmittedAsOnMain each hold one thing that phase 1 refuses for a
// deployment WITH a share, so a phase 1 rule that forgets its share guard fails here.

import (
	"encoding/json"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"
)

// unsharedMDYAML is a served deployment as a user writes it: no share, no resources, no instances, hedgeWidth,
// overAllocation or routing, so every schema default applies.
const unsharedMDYAML = `
apiVersion: hpcburst.groundnuty.github.io/v1alpha1
kind: ModelDeployment
metadata:
  name: placeholder
spec:
  model: example-27b
  source:
    served:
      checkpoint:
        repository: example-org/example-1b
        revision: "0123456789abcdef0123456789abcdef01234567"
      engine:
        name: vllm
        version: "0.32.0"
        imageDigest: "sha256:2222222222222222222222222222222222222222222222222222222222222222"
        image: docker.io/vllm/vllm-openai
      flags:
      - name: max-model-len
        value: "32768"
  providers:
    names: [helios-a]
  workload:
    contextTokens:
      typical: 4096
    outputTokens:
      typical: 512
    targetSessions: 4
`

// wantUnsharedMDSpec is what main's API server stores for unsharedMDYAML's spec: the text as written plus the
// schema defaults (instances 1, hedgeWidth 2, overAllocation 1, routing's two load bounds, the workload's short
// context and longest output).
const wantUnsharedMDSpec = `{
  "model": "example-27b",
  "source": {"served": {
    "checkpoint": {"repository": "example-org/example-1b", "revision": "0123456789abcdef0123456789abcdef01234567"},
    "engine": {"name": "vllm", "version": "0.32.0",
      "imageDigest": "sha256:2222222222222222222222222222222222222222222222222222222222222222",
      "image": "docker.io/vllm/vllm-openai"},
    "flags": [{"name": "max-model-len", "value": "32768"}]}},
  "instances": 1,
  "hedgeWidth": 2,
  "overAllocation": 1,
  "providers": {"names": ["helios-a"]},
  "routing": {"loadBound": {"tight": "1.25", "loose": "2.0"}},
  "workload": {"contextTokens": {"short": 512, "typical": 4096}, "outputTokens": {"typical": 512, "longest": 4096},
    "targetSessions": 4}
}`

// unsharedProfileYAML is a batch profile as a user writes it, with a partition, a QOS and one whole-GPU
// expected-performance entry, and none of the defaulted fields.
const unsharedProfileYAML = `
apiVersion: hpcburst.groundnuty.github.io/v1alpha1
kind: PlatformProfile
metadata:
  name: placeholder
spec:
  providerKind: batch
  partitions:
  - name: example-gpu
    gpuModel: A100
    cpuArch: x86_64
    gpusPerNode: 4
    cpusPerGpu: 16
    memPerGpu: 120Gi
    maxTime: 72h
  qos:
  - name: gpu1
    maxGpusPerJob: 1
  expectedPerformance:
  - deploymentID: "0123456789ab"
    capacityFlags:
      max-num-seqs: "16"
    sessions: 8
    contextTokens: 1024
    outputTokens: 128
    timePerOutputToken: 20ms
    timeToFirstToken: 400ms
    method: an invented method
    source: an invented source
    date: "2026-11-10"
`

// wantUnsharedProfileSpec is what main's API server stores for unsharedProfileYAML's spec: the text plus the
// profile's schema defaults (the drain window and margins, health and restart, holdRelease, lostGrace,
// unknownBound, the entry's tolerancePercent and the QOS's overPartQos).
const wantUnsharedProfileSpec = `{
  "providerKind": "batch",
  "partitions": [{"name": "example-gpu", "gpuModel": "A100", "cpuArch": "x86_64", "gpusPerNode": 4, "cpusPerGpu": 16,
    "memPerGpu": "120Gi", "maxTime": "72h"}],
  "qos": [{"name": "gpu1", "maxGpusPerJob": 1, "overPartQos": false}],
  "expectedPerformance": [{"deploymentID": "0123456789ab", "capacityFlags": {"max-num-seqs": "16"}, "sessions": 8,
    "contextTokens": 1024, "outputTokens": 128, "timePerOutputToken": "20ms", "timeToFirstToken": "400ms",
    "tolerancePercent": 100, "method": "an invented method", "source": "an invented source", "date": "2026-11-10"}],
  "holdRelease": false,
  "lostGrace": "2m",
  "unknownBound": "10m",
  "drainWindow": "2h10m",
  "drainMargin": "10m",
  "handoverMargin": "30m",
  "health": {"probeInterval": "10s", "failureThreshold": 3, "noProgressTimeout": "30m", "errorOnlyWindow": "1m",
    "kvSkewTimeout": "2m", "agentTimeout": "2m", "registrationTimeout": "15m", "startTimeout": "1h"},
  "restart": {"stopGrace": "10s", "attemptsPerRung": 2, "window": "30m", "backoff": "30s"}
}`

// fromYAML is a user's manifest as the object a client sends: the YAML's own fields, nothing added. It is named
// name, in namespace ns when ns is not empty.
func fromYAML(t *testing.T, doc, ns, name string) *unstructured.Unstructured {
	t.Helper()
	obj := map[string]any{}
	must(t, yaml.Unmarshal([]byte(doc), &obj), "parse the manifest")
	u := &unstructured.Unstructured{Object: obj}
	u.SetName(name)
	if ns != "" {
		u.SetNamespace(ns)
	}
	return u
}

// storedSpec reads u back as the API server holds it and returns its spec.
func storedSpec(t *testing.T, u *unstructured.Unstructured) map[string]any {
	t.Helper()
	got := &unstructured.Unstructured{}
	got.SetGroupVersionKind(u.GroupVersionKind())
	must(t, c.Get(bg(), objKey(u), got), "read back "+u.GetName())
	spec, ok, err := unstructured.NestedMap(got.Object, "spec")
	if err != nil || !ok {
		t.Fatalf("%s has no spec: %v", u.GetName(), err)
	}
	return spec
}

// requireSameJSON fails unless got and the JSON text want are the same value (key order and white space aside).
func requireSameJSON(t *testing.T, what string, got map[string]any, want string) {
	t.Helper()
	var w any
	must(t, json.Unmarshal([]byte(want), &w), "parse the expected "+what)
	gb, err := json.Marshal(got)
	must(t, err, "marshal the stored "+what)
	wb, err := json.Marshal(w)
	must(t, err, "marshal the expected "+what)
	if string(gb) != string(wb) {
		t.Errorf("the stored %s is\n%s\nwant (main's)\n%s", what, gb, wb)
	}
}

// TestUnsharedObjectsAreStoredAsOnMain: an unshared ModelDeployment and a PlatformProfile written as a user writes
// them are stored exactly as main stores them, defaults included.
func TestUnsharedObjectsAreStoredAsOnMain(t *testing.T) {
	t.Run("ModelDeployment", func(t *testing.T) {
		u := fromYAML(t, unsharedMDYAML, newNamespace(t), uniq("golden"))
		must(t, c.Create(bg(), u), "create the unshared ModelDeployment")
		requireSameJSON(t, "ModelDeployment spec", storedSpec(t, u), wantUnsharedMDSpec)
	})
	t.Run("PlatformProfile", func(t *testing.T) {
		u := fromYAML(t, unsharedProfileYAML, "", uniq("golden"))
		must(t, c.Create(bg(), u), "create the PlatformProfile")
		cleanup(t, u)
		requireSameJSON(t, "PlatformProfile spec", storedSpec(t, u), wantUnsharedProfileSpec)
	})
}

// addFlag appends an engine flag to a manifest's spec.source.served.flags.
func addFlag(t *testing.T, u *unstructured.Unstructured, name, value string) {
	t.Helper()
	flags, _, err := unstructured.NestedSlice(u.Object, "spec", "source", "served", "flags")
	must(t, err, "read the flags")
	flags = append(flags, map[string]any{"name": name, "value": value})
	must(t, unstructured.SetNestedSlice(u.Object, flags, "spec", "source", "served", "flags"), "set the flags")
}

// setField sets a field of a manifest, by its path.
func setField(t *testing.T, u *unstructured.Unstructured, value any, path ...string) {
	t.Helper()
	must(t, unstructured.SetNestedField(u.Object, value, path...), "set "+path[len(path)-1])
}

// TestUnsharedDeploymentsAreAdmittedAsOnMain: a deployment without a share is admitted with each value that phase 1
// refuses only for a deployment with one (HBEP-259, Phase 1, The declaration, Validation at admission): a cap in its
// flags, more than one GPU per Instance, several workers, several Instances, hedging and over-allocation by their
// defaults or written, a serving window, releaseWhenUnusable, no resources or resources with one value,
// CUDA_VISIBLE_DEVICES in its env (amended 2026-12-30), a managed catalog entry; and an update of a deployment without
// a share. Main admits every one, and so must every build after it.
func TestUnsharedDeploymentsAreAdmittedAsOnMain(t *testing.T) {
	ns := newNamespace(t)
	for _, tc := range []struct {
		name string
		edit func(*unstructured.Unstructured)
	}{
		{"as written, with no resources and hedgeWidth and overAllocation left to their defaults", func(*unstructured.Unstructured) {}},
		{"gpu-memory-utilization in its flags", func(u *unstructured.Unstructured) { addFlag(t, u, "gpu-memory-utilization", "0.9") }},
		{"kv-cache-memory-bytes in its flags", func(u *unstructured.Unstructured) { addFlag(t, u, "kv-cache-memory-bytes", "8589934592") }},
		{"gpu_memory_utilization, the underscore spelling", func(u *unstructured.Unstructured) { addFlag(t, u, "gpu_memory_utilization", "0.5") }},
		{"tensor-parallel-size 2", func(u *unstructured.Unstructured) { addFlag(t, u, "tensor-parallel-size", "2") }},
		{"pipeline-parallel-size 2", func(u *unstructured.Unstructured) { addFlag(t, u, "pipeline-parallel-size", "2") }},
		{"workersPerInstance 2", func(u *unstructured.Unstructured) { setField(t, u, int64(2), "spec", "workersPerInstance") }},
		{"instances 3", func(u *unstructured.Unstructured) { setField(t, u, int64(3), "spec", "instances") }},
		{"overAllocation 1 and hedgeWidth 2, written", func(u *unstructured.Unstructured) {
			setField(t, u, int64(1), "spec", "overAllocation")
			setField(t, u, int64(2), "spec", "hedgeWidth")
		}},
		{"a serving window", func(u *unstructured.Unstructured) {
			setField(t, u, int64(1), "spec", "instances")
			setField(t, u, "2h", "spec", "servingWindow")
		}},
		{"releaseWhenUnusable", func(u *unstructured.Unstructured) {
			setField(t, u, map[string]any{"mode": "Keep", "releaseWhenUnusable": true}, "spec", "retentionPolicy")
		}},
		{"resources with cpusPerGpu alone", func(u *unstructured.Unstructured) {
			setField(t, u, map[string]any{"cpusPerGpu": int64(4)}, "spec", "resources")
		}},
		{"resources with memPerGpu alone", func(u *unstructured.Unstructured) {
			setField(t, u, map[string]any{"memPerGpu": "60Gi"}, "spec", "resources")
		}},
		{"CUDA_VISIBLE_DEVICES in its env", func(u *unstructured.Unstructured) { addEnv(t, u, "CUDA_VISIBLE_DEVICES", "0,1") }},
		{"all of them but the serving window at once", func(u *unstructured.Unstructured) {
			addFlag(t, u, "gpu-memory-utilization", "0.9")
			addFlag(t, u, "kv-cache-memory-bytes", "8589934592")
			addFlag(t, u, "tensor-parallel-size", "2")
			addFlag(t, u, "pipeline-parallel-size", "2")
			setField(t, u, int64(2), "spec", "workersPerInstance")
			setField(t, u, int64(3), "spec", "instances")
			setField(t, u, map[string]any{"mode": "Keep", "releaseWhenUnusable": true}, "spec", "retentionPolicy")
			setField(t, u, map[string]any{"cpusPerGpu": int64(4)}, "spec", "resources")
			addEnv(t, u, "CUDA_VISIBLE_DEVICES", "0,1")
		}},
		{"a managed catalog entry", func(u *unstructured.Unstructured) {
			setField(t, u, map[string]any{"managed": map[string]any{"platform": "example-managed", "catalogName": "example-27b"}}, "spec", "source")
			unstructured.RemoveNestedField(u.Object, "spec", "workload")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u := fromYAML(t, unsharedMDYAML, ns, uniq("unshared"))
			tc.edit(u)
			must(t, c.Create(bg(), u), "create an unshared deployment with "+tc.name)
		})
	}
	t.Run("an update of a deployment without a share: more Instances and workers, a cap flag", func(t *testing.T) {
		u := fromYAML(t, unsharedMDYAML, ns, uniq("unshared"))
		must(t, c.Create(bg(), u), "create an unshared deployment")
		got := &unstructured.Unstructured{}
		got.SetGroupVersionKind(u.GroupVersionKind())
		must(t, c.Get(bg(), objKey(u), got), "read it back")
		setField(t, got, int64(3), "spec", "instances")
		setField(t, got, int64(2), "spec", "workersPerInstance")
		addFlag(t, got, "gpu-memory-utilization", "0.9")
		must(t, c.Update(bg(), got), "update the unshared deployment")
	})
}
