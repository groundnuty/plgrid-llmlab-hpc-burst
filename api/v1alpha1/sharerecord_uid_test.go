package v1alpha1

// The share record's optional uid (HBEP-259, phase 1, The share record; The confirm; amended 2026-12-30): once a claim's
// Instance is confirmed, its claim carries the Instance's UID, the one field a claim may leave out. Every record here is
// written out by hand as its JSON, with every field, never built by the codec under test.

import (
	"strings"
	"testing"
)

const (
	uidClaimNone = `{"deployment":"example-small","instance":"example-small-x7k2p","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"60Gi"}`
	uidClaimSet  = `{"deployment":"example-mid","instance":"example-mid-q2w9z","gpuIndex":0,"gpuMemory":"48Gi","cpusPerGpu":8,"memPerGpu":"100Gi","uid":"0a1b2c3d-0000-4000-8000-00000000000a"}`
)

// TestShareRecordUIDIsOptionalAndRoundTrips: a record of one confirmed and one unconfirmed claim decodes, the confirmed
// one with its uid and the other with none, and encodes back to the same text, the unconfirmed claim with no uid key.
func TestShareRecordUIDIsOptionalAndRoundTrips(t *testing.T) {
	const record = `[` + uidClaimNone + `,` + uidClaimSet + `]`
	got, err := DecodeShares(record)
	if err != nil {
		t.Fatalf("DecodeShares: %v", err)
	}
	if len(got) != 2 || got[0].UID != "" || got[1].UID != "0a1b2c3d-0000-4000-8000-00000000000a" {
		t.Fatalf("decoded %+v, want the first claim with no uid and the second with 0a1b2c3d-0000-4000-8000-00000000000a", got)
	}
	back, err := EncodeShares(got)
	if err != nil || back != record {
		t.Fatalf("EncodeShares = %s, %v; want\n%s", back, err, record)
	}
}

// TestShareRecordRefusesABadUID: a uid twice in a claim, a uid that is no string, an empty uid, a uid in another case,
// and one uid held by two claims are refused, never read as a record.
func TestShareRecordRefusesABadUID(t *testing.T) {
	const base = `"deployment":"example-small","instance":"example-small-x7k2p","gpuIndex":0,"gpuMemory":"24Gi","cpusPerGpu":4,"memPerGpu":"60Gi"`
	const other = `"deployment":"example-mid","instance":"example-mid-q2w9z","gpuIndex":0,"gpuMemory":"48Gi","cpusPerGpu":8,"memPerGpu":"100Gi"`
	for _, tc := range []struct {
		name, value, why string
	}{
		{"a uid twice", `[{` + base + `,"uid":"u-1","uid":"u-2"}]`, `"uid" twice`},
		{"a uid as a number", `[{` + base + `,"uid":7}]`, "uid"},
		{"a null uid", `[{` + base + `,"uid":null}]`, "uid"},
		{"an empty uid", `[{` + base + `,"uid":""}]`, "uid is empty"},
		{"a uid in another case", `[{` + base + `,"UID":"u-1"}]`, `unknown field "UID"`},
		{"one uid on two claims", `[{` + base + `,"uid":"u-1"},{` + other + `,"uid":"u-1"}]`, "uid u-1 is another claim's"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := DecodeShares(tc.value)
			if err == nil || got != nil {
				t.Fatalf("DecodeShares(%s) = %+v, %v; want an error and nothing", tc.value, got, err)
			}
			if !strings.Contains(err.Error(), tc.why) {
				t.Errorf("DecodeShares(%s): %v, want an error naming %q", tc.value, err, tc.why)
			}
		})
	}
	// The writer refuses the same duplicate, so no record it writes holds one.
	claims := twoClaims()
	claims[0].UID, claims[1].UID = "u-1", "u-1"
	if s, err := EncodeShares(claims); err == nil || !strings.Contains(err.Error(), "uid u-1 is another claim's") {
		t.Errorf("EncodeShares with one uid on two claims = %q, %v; want the refusal", s, err)
	}
}
