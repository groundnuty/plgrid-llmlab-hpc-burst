package v1alpha1

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"
)

// twoClaims is a share record of two deployments on GPU 0 of one Allocation, as phase 1's owner's case declares them
// (HBEP-259, User stories, S0): 24 GiB and 48 GiB.
func twoClaims() []ShareEntry {
	return []ShareEntry{
		{Deployment: "example-small", Instance: "example-small-x7k2p", GPUIndex: 0, GPUMemory: resource.MustParse("24Gi"), CPUsPerGPU: 4, MemPerGPU: resource.MustParse("60Gi")},
		{Deployment: "example-mid", Instance: "example-mid-q2w9z", GPUIndex: 0, GPUMemory: resource.MustParse("48Gi"), CPUsPerGPU: 8, MemPerGPU: resource.MustParse("100Gi")},
	}
}

// The record's wire form, written out by hand from HBEP-259's list of fields: {deployment, Instance name, GPU index,
// gpuMemory, cpusPerGpu, memPerGpu}, quantities as strings.
const twoClaimsJSON = `[{"deployment":"example-small","instance":"example-small-x7k2p","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"60Gi"},` +
	`{"deployment":"example-mid","instance":"example-mid-q2w9z","gpuIndex":0,"gpuMemory":"48Gi","cpusPerGpu":8,"memPerGpu":"100Gi"}]`

// TestShareRecordRoundTrips: a record encodes as the documented list, and that text decodes back to the same claims;
// no claim is "[]" both ways.
func TestShareRecordRoundTrips(t *testing.T) {
	got, err := EncodeShares(twoClaims())
	if err != nil || got != twoClaimsJSON {
		t.Fatalf("EncodeShares = %s, %v; want\n%s", got, err, twoClaimsJSON)
	}
	back, err := DecodeShares(twoClaimsJSON)
	if err != nil {
		t.Fatalf("DecodeShares: %v", err)
	}
	want := twoClaims()
	if len(back) != len(want) {
		t.Fatalf("%d claims decoded, want %d", len(back), len(want))
	}
	for i := range want {
		b, w := back[i], want[i]
		if b.Deployment != w.Deployment || b.Instance != w.Instance || b.GPUIndex != w.GPUIndex || b.CPUsPerGPU != w.CPUsPerGPU ||
			b.GPUMemory.Cmp(w.GPUMemory) != 0 || b.MemPerGPU.Cmp(w.MemPerGPU) != 0 {
			t.Errorf("claim %d decodes as %+v, want %+v", i, b, w)
		}
	}
	// White space around and inside the list is JSON's, and reads the same.
	if spaced, err := DecodeShares(" \n" + strings.ReplaceAll(twoClaimsJSON, ",", ", ") + "\n"); err != nil || len(spaced) != 2 {
		t.Errorf("the record with white space: %d claims, %v", len(spaced), err)
	}
	for _, none := range [][]ShareEntry{nil, {}} {
		if s, err := EncodeShares(none); err != nil || s != "[]" {
			t.Errorf("EncodeShares(%#v) = %q, %v; want []", none, s, err)
		}
	}
	if empty, err := DecodeShares("[]"); err != nil || empty == nil || len(empty) != 0 {
		t.Errorf(`DecodeShares("[]") = %#v, %v; want an empty, non-nil list`, empty, err)
	}
}

// TestShareRecordRefusesUnknownFieldsAndMalformedInput: anything EncodeShares doesn't write is an error, never an
// empty or partial record, since an unreadable record must not read as free room.
func TestShareRecordRefusesUnknownFieldsAndMalformedInput(t *testing.T) {
	const claim = `"deployment":"example-small","instance":"example-small-x7k2p","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"60Gi"`
	for _, tc := range []struct {
		name, value, why string
	}{
		{"an empty value", ``, "EOF"},
		{"null", `null`, "not a JSON list"},
		{"an object, not a list", `{` + claim + `}`, "not a JSON list"},
		{"a list of numbers", `[1]`, "not an object"},
		{"a list of lists", `[[]]`, "not an object"},
		{"an unknown field", `[{` + claim + `,"note":"x"}]`, `unknown field "note"`},
		{"a field in another case", `[{"Deployment":"example-small","instance":"example-small-x7k2p","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"60Gi"}]`, `unknown field "Deployment"`},
		{"a field twice", `[{` + claim + `,"gpuIndex":1}]`, `"gpuIndex" twice`},
		{"a missing field", `[{"deployment":"example-small","instance":"example-small-x7k2p","gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"60Gi"}]`, "no gpuIndex"},
		{"a quantity as a number", `[{"deployment":"example-small","instance":"example-small-x7k2p","gpuIndex":0,"gpuMemory":25769803776,"cpusPerGpu":4,"memPerGpu":"60Gi"}]`, "gpuMemory"},
		{"a null value", `[{"deployment":"example-small","instance":"example-small-x7k2p","gpuIndex":0,"gpuMemory":null,"cpusPerGpu":4,"memPerGpu":"60Gi"}]`, "gpuMemory"},
		{"an index as a string", `[{"deployment":"example-small","instance":"example-small-x7k2p","gpuIndex":"0","gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"60Gi"}]`, "gpuIndex"},
		{"a fractional index", `[{"deployment":"example-small","instance":"example-small-x7k2p","gpuIndex":0.5,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"60Gi"}]`, "gpuIndex"},
		{"an object as a value", `[{"deployment":{"name":"example-small"},"instance":"example-small-x7k2p","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"60Gi"}]`, "deployment"},
		{"a quantity that doesn't parse", `[{"deployment":"example-small","instance":"example-small-x7k2p","gpuIndex":0,"gpuMemory":"24GB","cpusPerGpu":4,"memPerGpu":"60Gi"}]`, "quantit"},
		{"something after the list", `[{` + claim + `}] x`, ""},
		{"a second list", `[{` + claim + `}][]`, "something follows the list"},
		{"a cut record", `[{` + claim, ""},
		{"no deployment name", `[{"deployment":"","instance":"example-small-x7k2p","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"60Gi"}]`, "deployment"},
		{"a deployment name that is no object name", `[{"deployment":"Example_Small","instance":"example-small-x7k2p","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"60Gi"}]`, "not an object name"},
		{"no Instance name", `[{"deployment":"example-small","instance":"","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"60Gi"}]`, "instance"},
		{"a negative GPU index", `[{"deployment":"example-small","instance":"example-small-x7k2p","gpuIndex":-1,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"60Gi"}]`, "negative"},
		{"a share of 0", `[{"deployment":"example-small","instance":"example-small-x7k2p","gpuIndex":0,"gpuMemory":"0","cpusPerGpu":4,"memPerGpu":"60Gi"}]`, "gpuMemory 0 is not positive"},
		{"no CPUs", `[{"deployment":"example-small","instance":"example-small-x7k2p","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":0,"memPerGpu":"60Gi"}]`, "cpusPerGpu 0 is not positive"},
		{"a negative memory", `[{"deployment":"example-small","instance":"example-small-x7k2p","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"-1Gi"}]`, "memPerGpu -1Gi is not positive"},
		{"two claims for one Instance", `[{` + claim + `},{` + claim + `}]`, "a second claim for Instance example-small-x7k2p"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := DecodeShares(tc.value)
			if err == nil {
				t.Fatalf("DecodeShares(%s) = %+v, want an error", tc.value, got)
			}
			if got != nil {
				t.Errorf("DecodeShares(%s) returned %+v beside its error, want nothing", tc.value, got)
			}
			if !strings.Contains(err.Error(), AnnotationShares) || !strings.Contains(err.Error(), tc.why) {
				t.Errorf("DecodeShares(%s): %v, want an error naming %s and %q", tc.value, err, AnnotationShares, tc.why)
			}
		})
	}
}

// TestEncodeSharesRefusesWhatDecodeRefuses: a writer can't record a claim the reader would refuse, so every record
// written reads back.
func TestEncodeSharesRefusesWhatDecodeRefuses(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*ShareEntry)
		why  string
	}{
		{"no deployment name", func(e *ShareEntry) { e.Deployment = "" }, "deployment"},
		{"an Instance name that is no object name", func(e *ShareEntry) { e.Instance = "Example Small" }, "not an object name"},
		{"a negative GPU index", func(e *ShareEntry) { e.GPUIndex = -1 }, "negative"},
		{"a share of 0", func(e *ShareEntry) { e.GPUMemory = resource.Quantity{} }, "not positive"},
		{"no CPUs", func(e *ShareEntry) { e.CPUsPerGPU = 0 }, "not positive"},
		{"a negative memory", func(e *ShareEntry) { e.MemPerGPU = resource.MustParse("-60Gi") }, "not positive"},
		{"the second claim for the first's Instance", func(e *ShareEntry) { e.Instance = "example-small-x7k2p" }, "a second claim"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			claims := twoClaims()
			tc.edit(&claims[1])
			if s, err := EncodeShares(claims); err == nil || !strings.Contains(err.Error(), tc.why) {
				t.Errorf("EncodeShares = %q, %v; want an error naming %q", s, err, tc.why)
			}
		})
	}
}
