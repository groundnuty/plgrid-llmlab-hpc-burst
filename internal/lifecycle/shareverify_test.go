package lifecycle

// The pure parts of a shared Instance's verification and gate key (HBEP-259, phase 1, The cap: Verification; The
// throughput gate). Every record is JSON written here under the annotation's literal key (shKey), every expected value
// written out; none comes from the code under test.

import (
	"errors"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// The engine's reported cap is compared with the injected one as numbers: 0.2511 and 0.25110 are the cap 0.2511, and
// 0.2512 (the cap rounded up) and 0.9 are not. An engine that reports none, and a cap the controller can't compute,
// fail too. Each failure is capMismatch, and each record, failed or passed, carries the share and the injected cap. A
// verification that has already failed keeps its cause: a contradiction still stops the class, a failed rehash still
// restages.
func TestJudgeCapComparesTheReportedCapWithTheInjectedOneAsNumbers(t *testing.T) {
	passed := func() verificationData { return verificationData{Verdict: v1alpha1.VerdictPass} }
	reports := func(c string) *agentapi.VerifyResult {
		s := map[string]string{"max-model-len": "32768"}
		if c != "" {
			s["gpu-memory-utilization"] = c
		}
		return &agentapi.VerifyResult{Settings: s}
	}
	for _, tc := range []struct {
		name     string
		data     verificationData
		reported string
		capErr   error
		verdict  v1alpha1.Verdict
		cause    string
		message  string
	}{
		{"the injected cap", passed(), "0.2511", nil, v1alpha1.VerdictPass, "", ""},
		{"0.25110 is 0.2511", passed(), "0.25110", nil, v1alpha1.VerdictPass, "", ""},
		{"the cap rounded up", passed(), "0.2512", nil, v1alpha1.VerdictFail, "capMismatch",
			`the engine reports gpu-memory-utilization "0.2512", not the cap 0.2511 injected for its share 24Gi`},
		{"a whole GPU's 0.9", passed(), "0.9", nil, v1alpha1.VerdictFail, "capMismatch",
			`the engine reports gpu-memory-utilization "0.9", not the cap 0.2511 injected for its share 24Gi`},
		{"no cap reported", passed(), "", nil, v1alpha1.VerdictFail, "capMismatch",
			"the engine did not report gpu-memory-utilization, so its cap can't be verified against the cap 0.2511 injected for its share 24Gi"},
		{"a cap the controller can't compute", passed(), "0.2511", errors.New("its agent registered no GPU of index 3"), v1alpha1.VerdictFail, "capMismatch",
			"the cap of its share 24Gi can't be verified: its agent registered no GPU of index 3"},
		{"a contradiction stays one", verificationData{Verdict: v1alpha1.VerdictFail, Cause: "contradiction", Message: "m"}, "0.9", nil,
			v1alpha1.VerdictFail, "contradiction", "m"},
		{"a failed rehash stays one", verificationData{Verdict: v1alpha1.VerdictFail, Cause: "rehash", Message: "r"}, "0.9", nil,
			v1alpha1.VerdictFail, "rehash", "r"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := judgeCap(tc.data, reports(tc.reported), "24Gi", "0.2511", tc.capErr)
			if got.Verdict != tc.verdict || got.Cause != tc.cause || got.Message != tc.message || got.Share != "24Gi" || got.Cap != "0.2511" {
				t.Errorf("verdict %q, cause %q, message %q, share %q, cap %q;\nwant %q, %q, %q, share 24Gi, cap 0.2511",
					got.Verdict, got.Cause, got.Message, got.Share, got.Cap, tc.verdict, tc.cause, tc.message)
			}
		})
	}
}

// svAlloc is an Allocation named "a" carrying record under the share record's literal key; "" carries none.
func svAlloc(record string) *v1alpha1.Allocation {
	a := &v1alpha1.Allocation{ObjectMeta: metav1.ObjectMeta{Name: "a", Namespace: rigNS, Annotations: map[string]string{}}}
	if record != "" {
		a.Annotations[shKey] = record
	}
	return a
}

// svInst is the Instance name of deployment md, on Allocation "a".
func svInst(name, md string) *v1alpha1.Instance {
	return &v1alpha1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: rigNS, OwnerReferences: []metav1.OwnerReference{{
			APIVersion: v1alpha1.GroupVersion.String(), Kind: "ModelDeployment", Name: md, Controller: ptrTo(true)}}},
		Spec: v1alpha1.InstanceSpec{AllocationRef: v1alpha1.ObjectReference{Name: "a"}},
	}
}

// An Instance's claim is the one of its own name and deployment; its co-tenancy counts the claims on its device, its
// own included, and no other device's. No record, a record without its claim, and a claim of its name under another
// deployment leave it unshared; a record that doesn't decode is an error, never an unshared Instance.
func TestShareOfReadsTheInstancesClaimAndItsDevicesCoTenancy(t *testing.T) {
	record := shRecord(svClaim("md-b", "md-b-0001", 1, "16Gi"), svClaim("md", "md-0001", 1, "24Gi"), svClaim("md-c", "md-c-0001", 0, "40Gi"),
		svClaim("md-d", "md-d-0001", 1, "8Gi"))
	s, found, err := shareOf(svInst("md-0001", "md"), svAlloc(record))
	if err != nil || !found || s.gpuIndex != 1 || s.gpuMemory.Cmp(resource.MustParse("24Gi")) != 0 || s.coTenancy != 3 {
		t.Errorf("share %+v found %v (%v), want GPU 1, 24Gi, co-tenancy 3 (md-b, md and md-d on GPU 1; md-c is on GPU 0)", s, found, err)
	}
	for _, tc := range []struct {
		name, record, md string
	}{
		{"no record", "", "md"},
		{"no claim of it", shRecord(svClaim("md-b", "md-b-0001", 0, "24Gi")), "md"},
		{"its name claimed by another deployment", shRecord(svClaim("md-b", "md-0001", 0, "24Gi")), "md"},
	} {
		if s, found, err := shareOf(svInst("md-0001", tc.md), svAlloc(tc.record)); err != nil || found {
			t.Errorf("%s: share %+v found %v (%v), want unshared", tc.name, s, found, err)
		}
	}
	if _, found, err := shareOf(svInst("md-0001", "md"), svAlloc(`[{"deployment":"md","instance":"md-0001","gpuIndex":0,"gpuMemory":24}]`)); err == nil || found {
		t.Errorf("an undecodable record: found %v, error %v; want an error", found, err)
	}
	if _, found, err := shareOf(svInst("md-0001", "md"), nil); err != nil || found {
		t.Errorf("no Allocation: found %v (%v), want unshared", found, err)
	}
}

// An Instance of a deployment that declares a share but has no claim (a state placement never makes) is never treated
// as unshared: its gate records only, saying why, and its verification fails as a cap that can't be verified, with
// the deployment's share recorded. One of a deployment without a share keeps today's key and verification.
func TestAnInstanceOfADeploymentWithAShareButNoClaimIsNeverUnshared(t *testing.T) {
	withShare := mdSpec("md")
	withShare.Spec.Share = &v1alpha1.GPUShare{GPUMemory: resource.MustParse("24Gi")}
	for _, tc := range []struct {
		name   string
		md     *v1alpha1.ModelDeployment
		why    string
		cause  string
		share  string
		record string
	}{
		{"a deployment with a share", withShare, "its deployment declares a share, and its Allocation's share record holds no claim for it, so its share and co-tenancy are not known",
			"capMismatch", "24Gi", ""},
		{"the same with another deployment's claim on its Allocation", withShare,
			"its deployment declares a share, and its Allocation's share record holds no claim for it, so its share and co-tenancy are not known",
			"capMismatch", "24Gi", shRecord(svClaim("md-b", "md-b-0001", 0, "24Gi"))},
		{"a deployment without a share", mdSpec("md"), "", "", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &pass{md: tc.md, allocs: map[string]*v1alpha1.Allocation{"a": svAlloc(tc.record)}}
			in := svInst("md-0001", "md")
			key := gateKey()
			why, err := p.keyShare(in, &key)
			if err != nil || why != tc.why || key.Share != nil || key.CoTenancy != nil {
				t.Errorf("keyShare: why %q (%v), key share %v co-tenancy %v; want why %q and no share or co-tenancy", why, err, key.Share, key.CoTenancy, tc.why)
			}
			data, wait, err := p.shareVerification(in, p.allocs["a"], verificationData{Verdict: v1alpha1.VerdictPass},
				&agentapi.VerifyResult{Settings: map[string]string{"gpu-memory-utilization": "0.2511"}})
			if err != nil || wait || data.Cause != tc.cause || data.Share != tc.share || data.Cap != "" {
				t.Errorf("shareVerification: cause %q, share %q, cap %q, wait %v (%v); want cause %q, share %q, no cap", data.Cause, data.Share, data.Cap, wait, err, tc.cause, tc.share)
			}
			if tc.cause != "" && !strings.Contains(data.Message, "its deployment declares a share, and its Allocation's share record holds no claim for it") {
				t.Errorf("message %q, want it to say the deployment's share has no claim", data.Message)
			}
		})
	}
}
