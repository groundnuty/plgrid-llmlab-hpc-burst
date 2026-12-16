package e2e

import (
	"bytes"
	"maps"
	"path/filepath"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// The two models of our own on Sano (issue #735; the science agent's ruling of 16 Dec 2026, comment
// 7765982809, and the owner's constraint on #764, comment 7766061972): each is served under its exact
// Hugging Face ID as the plain model name, at the pinned revision, on the ruled engine, and with every
// engine flag in its one flags list, so that a later move to LLMLab's flags is a change to that list
// alone. Unlike the rest of this package's example checks, this test compares each file with the values
// it was written from: those values are the ruling's, typed here from it, not read from the files.
type ruledModel struct {
	file, hubID, revision, engineVersion, imageDigest string
	flags                                             map[string]string
}

var ruledSanoModels = []ruledModel{
	{
		file:          "modeldeployment-sano-nanbeige43-3b.yaml",
		hubID:         "Nanbeige/Nanbeige4.3-3B",
		revision:      "2840e39d4ab71e0b7fc34c9ee2b3acfcae134a12",
		engineVersion: "0.35.0",
		imageDigest:   "sha256:626d4b152473e627bf5e90e91e4e37a654e9e3701c27926e89acec55a6cc3c56",
		flags: map[string]string{
			"max-model-len": "131072", "tensor-parallel-size": "1", "gpu-memory-utilization": "0.92", "trust-remote-code": "true",
			"enable-auto-tool-choice": "true", "tool-call-parser": "qwen3_coder", "reasoning-parser": "qwen3",
		},
	},
	{
		file:          "modeldeployment-sano-inkling-2-mini.yaml",
		hubID:         "thinkingmachines/Inkling-2-Mini",
		revision:      "5703cc202c340ac1bfcaa761345d5fd4cfc1d21c",
		engineVersion: "0.35.0",
		imageDigest:   "sha256:626d4b152473e627bf5e90e91e4e37a654e9e3701c27926e89acec55a6cc3c56",
		flags: map[string]string{
			"max-model-len": "262144", "tensor-parallel-size": "1", "gpu-memory-utilization": "0.92",
			"enable-auto-tool-choice": "true", "tool-call-parser": "inkling", "reasoning-parser": "inkling",
		},
	},
}

func TestTheSanoModelExamplesAreTheRuledOnes(t *testing.T) {
	byFile := map[string]example{}
	for _, e := range loadExamples(t) {
		if e.kind() == "ModelDeployment" {
			byFile[e.file] = e
		}
	}
	for _, want := range ruledSanoModels {
		e, ok := byFile[want.file]
		if !ok {
			t.Errorf("examples/ has no ModelDeployment in %s", want.file)
			continue
		}
		str := func(path ...string) string {
			s, _, _ := unstructured.NestedString(e.obj, path...)
			return s
		}
		for _, c := range []struct{ what, got, want string }{
			{"spec.model", str("spec", "model"), want.hubID},
			{"the checkpoint's repository", str("spec", "source", "served", "checkpoint", "repository"), want.hubID},
			{"the checkpoint's revision", str("spec", "source", "served", "checkpoint", "revision"), want.revision},
			{"the engine's name", str("spec", "source", "served", "engine", "name"), "vllm"},
			{"the engine's version", str("spec", "source", "served", "engine", "version"), want.engineVersion},
			{"the engine's image", str("spec", "source", "served", "engine", "image"), "docker.io/vllm/vllm-openai"},
			{"the engine's imageDigest", str("spec", "source", "served", "engine", "imageDigest"), want.imageDigest},
		} {
			if c.got != c.want {
				t.Errorf("%s: %s is %q, want %q", want.file, c.what, c.got, c.want)
			}
		}
		raw, _, _ := unstructured.NestedSlice(e.obj, "spec", "source", "served", "flags")
		got := map[string]string{}
		for _, f := range raw {
			m, _ := f.(map[string]any)
			n, _ := m["name"].(string)
			v, _ := m["value"].(string)
			if _, dup := got[n]; dup {
				t.Errorf("%s: flag %s is listed twice", want.file, n)
			}
			got[n] = v
		}
		if !maps.Equal(got, want.flags) {
			t.Errorf("%s: flags %v, want exactly %v", want.file, got, want.flags)
		}
		// One place: the file sets engine flags in one list, and nothing else in it carries a flag.
		text := mustRead(t, filepath.Join(examplesDir(), want.file))
		if n := bytes.Count(text, []byte("\n      flags:\n")); n != 1 {
			t.Errorf("%s: %d flags lists, want exactly one, under spec.source.served", want.file, n)
		}
		if n := bytes.Count(text, []byte("- name: ")); n != len(want.flags) {
			t.Errorf("%s: %d \"- name:\" entries, want only the %d flags", want.file, n, len(want.flags))
		}
	}
}
