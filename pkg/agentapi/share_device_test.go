package agentapi

import (
	"encoding/json"
	"strings"
	"testing"
)

// B2's two wire fields (HBEP-259, phase 1, The cap; The agent: Devices): an Instance's share in bytes in its launch,
// and its device by index. The golden test leaves them unset in its full population, so this pins their names and
// forms: each travels under its own name when set, the device even as GPU 0 (a pointer, so index 0 is not "no
// device"), and neither appears when unset, so an unshared Instance's desired state keeps its bytes. The expected
// JSON is written out here, never produced by the code under test.
func TestTheShareAndTheDeviceTravelUnderTheirNames(t *testing.T) {
	zero := int32(0)
	set := DesiredInstance{Name: "i", UID: "u", GPUIndex: &zero, Launch: Launch{GPUs: 1, ShareBytes: 32212254720}}
	b, err := json.Marshal(set)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"shareBytes":32212254720`, `"gpuIndex":0`} {
		if !strings.Contains(string(b), want) {
			t.Errorf("a desired Instance with a share and device 0 encodes as %s, without %s", b, want)
		}
	}
	var back DesiredInstance
	if err := json.Unmarshal(b, &back); err != nil || back.GPUIndex == nil || *back.GPUIndex != 0 || back.Launch.ShareBytes != 32212254720 {
		t.Errorf("it decodes as %+v (%v); want device 0 and the share back", back, err)
	}
	b, err = json.Marshal(DesiredInstance{Name: "i", UID: "u", Launch: Launch{GPUs: 1}})
	if err != nil {
		t.Fatal(err)
	}
	for _, absent := range []string{"shareBytes", "gpuIndex"} {
		if strings.Contains(string(b), absent) {
			t.Errorf("a desired Instance without a share or device encodes as %s, with %s", b, absent)
		}
	}
	// The control: the encoding read above is the Instance's, with its launch's GPUs.
	if !strings.Contains(string(b), `"gpus":1`) {
		t.Errorf("a desired Instance encodes as %s, without its launch", b)
	}
}
