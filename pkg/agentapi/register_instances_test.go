package agentapi

import (
	"encoding/json"
	"testing"
)

// The registration's instances capability (HBEP-259, phase 1, The agent: Shareable, and mixed versions): an agent
// says whether it runs several Instances, and an absent field means today's single Instance. So a registration
// without it, an older agent's, keeps its bytes and its meaning: the body below is what main's agent sends (the same
// text TestEncodeBodyRefusesAboveTheLimit pins), and it decodes to an agent of one Instance.
func TestRegisterInstancesCapabilityIsAbsentForOneInstance(t *testing.T) {
	const older = `{"node":"n","cpuArch":"x86_64"}`
	b, err := EncodeBody(RegisterRequest{Node: "n", CPUArch: "x86_64"})
	if err != nil || string(b) != older {
		t.Errorf("a registration without the capability encodes as %s, %v; want main's %s", b, err, older)
	}
	var got RegisterRequest
	if err := json.Unmarshal([]byte(older), &got); err != nil || got.Instances {
		t.Errorf("main's registration decodes as %+v, %v; want instances false, one Instance", got, err)
	}
	b, err = json.Marshal(RegisterRequest{Node: "n", CPUArch: "x86_64", Instances: true})
	if err != nil || string(b) != `{"node":"n","cpuArch":"x86_64","instances":true}` {
		t.Errorf("a registration with the capability encodes as %s, %v", b, err)
	}
	var several RegisterRequest
	if err := json.Unmarshal(b, &several); err != nil || !several.Instances {
		t.Errorf("a registration with the capability decodes as %+v, %v; want instances true", several, err)
	}
}
