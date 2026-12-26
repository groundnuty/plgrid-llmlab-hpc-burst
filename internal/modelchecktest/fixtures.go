package modelchecktest

// The fixtures of a deployment that is served: the ModelDeployment, an Instance of it, its identity record and its verification record, as a controller leaves them.
//
// Every expected value is typed here by hand, never taken from the code under test. The deployment ID in particular is not computed by the code that checks it: DeployID
// is the SHA-256 of the RFC 8785 serialisation of the canonical object that CanonicalJSON writes out, which an independent implementation computed (golden.py in this
// directory, which checks itself against the repository's own vector 06 of pkg/deploymentid/testdata/vectors, which Python and Node cross-check, before it prints
// anything), and StaleID is the same for the template the deployment held before StaleTemplate went. A test that recomputes the ID through the controller's own functions therefore compares them to a value that
// neither shares code with.

import (
	"fmt"
	"slices"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	kptr "k8s.io/utils/ptr"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// The names of the fixtures.
const (
	Namespace      = "example-ns"
	DeploymentName = "example-deployment"
	// Model is the deployment's spec.model: the name a request asks for, before it is pinned.
	Model = "example-org/example-model-mini"
	// Provider is the Provider the Instance runs on.
	Provider     = "example-provider"
	InstanceName = "example-deployment-aaaaa"
	InstanceUID  = types.UID("00000000-0000-4000-8000-0000000000a1")
	DeploymentID = types.UID("00000000-0000-4000-8000-0000000000b1")
	// RecordName is the verification record the Instance's status names.
	RecordName = "ver-00000000-0000-4000-8000-0000000000a1-1"
	// Key is the front's client key.
	Key = "example-client-key-0001"
	// MaxModelLen is the deployment's max-model-len flag.
	MaxModelLen = 262144
	// Repository and Revision are the checkpoint the deployment pins.
	Repository = "example-org/example-model-mini-ckpt"
	Revision   = "0123456789abcdef0123456789abcdef01234567"
	// EngineDigest is the engine image the deployment pins.
	EngineDigest = "sha256:ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34"
)

// The golden deployment ID (see the package's header): its full form, its display form, the pinned name every request must ask for and the identity record's name.
const (
	DeployID   = "00fd653a115422e10a167f14f9ec3c5f40916e1aa20d7c98c1c51a6595b10d04"
	Display    = "00fd653a1154"
	Pinned     = Model + "@" + Provider + "/" + Display
	IdentityID = "id-" + Display
	// OtherDisplay is the display form of another deployment's ID, as a managed overflow's or another deployment's replies name it.
	OtherDisplay = "ffffffffffff"
)

// Template is the chat template the deployment's spec holds; its SHA-256 is in CanonicalJSON.
const Template = "{% for m in messages %}{{ m.role }}: {{ m.content }}\n{% endfor %}"

// CanonicalJSON is the canonical object of DeployID, as the identity record holds it (HBEP-3, scheme v1), typed out: its accelerator class and its file list are what a
// recompute reads of the record. Its chat_template_sha256 is the hash of Template.
const CanonicalJSON = `{"accelerator":{"cpu_arch":"x86_64","gpu_model":"A100"},"chat_template_sha256":"cf14acc896c31b582fbd6f104509255474ff40bdfec27148375b825db10a6585","checkpoint":{"repository":"example-org/example-model-mini-ckpt","revision":"0123456789abcdef0123456789abcdef01234567"},"engine":{"image_digest":"sha256:ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34","name":"vllm","version":"0.35.0"},"env":{},"files":[{"path":"config.json","sha256":"3333333333333333333333333333333333333333333333333333333333333333"},{"path":"model.safetensors","sha256":"4444444444444444444444444444444444444444444444444444444444444444"}],"flags":{"enable-auto-tool-choice":"true","max-model-len":"262144","tool-call-parser":"qwen3_coder"},"kind":"served","scheme":"v1"}`

// The deployment as it was when an earlier Instance started: with StaleTemplate as its chat template, which the spec has since dropped. StaleID is that deployment's
// golden ID and StaleCanonicalJSON the identity record it wrote. A record that holds the template's hash of that time is the one a recompute must NOT reuse.
const (
	StaleTemplate      = "{{ messages }} (the template the spec had when the Instance started)"
	StaleID            = "a0efd15968ad4816886b69245f59a47525407c7d776b03926c09902836a3189b"
	StaleCanonicalJSON = `{"accelerator":{"cpu_arch":"x86_64","gpu_model":"A100"},"chat_template_sha256":"edc43f84f82165047de91f39cea16ad9f74a4204cd3a666d76bd7cebb582ffed","checkpoint":{"repository":"example-org/example-model-mini-ckpt","revision":"0123456789abcdef0123456789abcdef01234567"},"engine":{"image_digest":"sha256:ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34","name":"vllm","version":"0.35.0"},"env":{},"files":[{"path":"config.json","sha256":"3333333333333333333333333333333333333333333333333333333333333333"},{"path":"model.safetensors","sha256":"4444444444444444444444444444444444444444444444444444444444444444"}],"flags":{"enable-auto-tool-choice":"true","max-model-len":"262144","tool-call-parser":"qwen3_coder"},"kind":"served","scheme":"v1"}`
)

// Deployment is the ModelDeployment the service holds: a vLLM engine pinned by version and digest, the three flags that matter to the checks (max-model-len, and
// the two that turn on auto tool choice), and its own chat template.
func Deployment() *v1alpha1.ModelDeployment {
	return &v1alpha1.ModelDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: DeploymentName, Namespace: Namespace, UID: DeploymentID},
		Spec: v1alpha1.ModelDeploymentSpec{Model: Model, Source: v1alpha1.ModelSource{Served: &v1alpha1.ServingSpec{
			Checkpoint: v1alpha1.CheckpointSpec{Repository: Repository, Revision: Revision},
			Engine:     v1alpha1.EngineSpec{Name: "vllm", Version: "0.35.0", ImageDigest: EngineDigest},
			Flags: []v1alpha1.EngineFlag{
				{Name: "max-model-len", Value: fmt.Sprint(MaxModelLen)},
				{Name: "enable-auto-tool-choice", Value: "true"},
				{Name: "tool-call-parser", Value: "qwen3_coder"},
			},
			ChatTemplate: kptr.To(Template),
		}}},
	}
}

// Instance is an Instance of the deployment: owned by it as the controller owns one, labelled as it labels one, with the status the checks read. phase is its
// phase; the healthy one is v1alpha1.InstanceReady.
func Instance(name string, uid types.UID, phase v1alpha1.InstancePhase) *v1alpha1.Instance {
	return &v1alpha1.Instance{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: Namespace, UID: uid,
			Labels: map[string]string{v1alpha1.LabelModelDeployment: DeploymentName, v1alpha1.LabelProvider: Provider, v1alpha1.LabelDeploymentID: Display},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: v1alpha1.GroupVersion.String(), Kind: "ModelDeployment", Name: DeploymentName, UID: DeploymentID,
				Controller: kptr.To(true)}},
		},
		Spec: v1alpha1.InstanceSpec{DeploymentID: DeployID, IdentityRecord: IdentityID},
		Status: v1alpha1.InstanceStatus{
			Phase: phase, ReadyTime: &metav1.Time{Time: time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)},
			KVCacheTokens:      kptr.To(int64(MaxModelLen + 4096)),
			VerificationRecord: RecordName,
			Throughput:         &v1alpha1.Throughput{TimePerOutputToken: "21ms", TimeToFirstToken: "310ms", TargetSessions: 8},
		},
	}
}

// IdentityRecord is the identity record the Instance names: a ControllerRevision labelled with the deployment ID's display form and as an identity record, whose
// data is the canonical object of the ID, as the controller writes one.
func IdentityRecord() *appsv1.ControllerRevision {
	return IdentityRecordOf(Display, IdentityID, DeployID, CanonicalJSON)
}

// IdentityRecordOf is an identity record named name, labelled with display, holding the canonical object canonical of the full ID id.
func IdentityRecordOf(display, name, id, canonical string) *appsv1.ControllerRevision {
	data := fmt.Sprintf(`{"scheme":"v1","sha256":%q,"canonical":%s}`, id, canonical)
	return &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: Namespace,
		Labels: map[string]string{v1alpha1.LabelDeploymentID: display, v1alpha1.LabelRecord: v1alpha1.RecordIdentity}},
		Data: runtime.RawExtension{Raw: []byte(data)}, Revision: 1}
}

// VerificationRecord is the Instance's verification record, as the controller writes one: the fingerprint, the engine's version and the max-model-len the
// engine serves.
func VerificationRecord(maxLen int64) *appsv1.ControllerRevision {
	data := fmt.Sprintf(`{"fingerprint":"fp-dry-0001","engineVersion":"0.35.0","maxModelLen":%d}`, maxLen)
	return &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: RecordName, Namespace: Namespace}, Data: runtime.RawExtension{Raw: []byte(data)}, Revision: 1}
}

// Variant is a deployment of the fixtures' family with its golden ID: the flags it holds (flags are inputs of the deployment ID, so each set is another ID, computed
// by the same independent implementation) and the canonical object of that ID. The rig builds the deployment, an Instance and the identity record from one.
type Variant struct {
	Flags     []v1alpha1.EngineFlag
	ID        string
	Canonical string
}

// Display is the display form of the variant's ID.
func (v Variant) Display() string { return v.ID[:12] }

// Pinned is the name every request to the variant's Instance must ask for.
func (v Variant) Pinned() string { return Model + "@" + Provider + "/" + v.Display() }

// Deployment is the variant's ModelDeployment.
func (v Variant) Deployment() *v1alpha1.ModelDeployment {
	md := Deployment()
	md.Spec.Source.Served.Flags = slices.Clone(v.Flags)
	return md
}

// Instance is an Instance of the variant's deployment.
func (v Variant) Instance(name string, uid types.UID, phase v1alpha1.InstancePhase) *v1alpha1.Instance {
	in := Instance(name, uid, phase)
	in.Spec.DeploymentID = v1alpha1.FullDeploymentID(v.ID)
	in.Spec.IdentityRecord = "id-" + v.Display()
	in.Labels[v1alpha1.LabelDeploymentID] = v.Display()
	return in
}

// IdentityRecord is the variant's identity record.
func (v Variant) IdentityRecord() *appsv1.ControllerRevision {
	return IdentityRecordOf(v.Display(), "id-"+v.Display(), v.ID, v.Canonical)
}

var (
	toolFlags = []v1alpha1.EngineFlag{{Name: "enable-auto-tool-choice", Value: "true"}, {Name: "tool-call-parser", Value: "qwen3_coder"}}
	lenFlag   = v1alpha1.EngineFlag{Name: "max-model-len", Value: fmt.Sprint(MaxModelLen)}

	// Standard is the deployment of Deployment: max-model-len and the two flags that turn on auto tool choice.
	Standard = Variant{Flags: append([]v1alpha1.EngineFlag{lenFlag}, toolFlags...), ID: DeployID, Canonical: CanonicalJSON}
	// NoTool has no tool flags, so the tool check does not apply to it.
	NoTool = Variant{Flags: []v1alpha1.EngineFlag{lenFlag}, ID: "59115234030a65bde7ed5c8694e55ba07f4233a1d7da76c1a706f0554a5ab7af",
		Canonical: `{"accelerator":{"cpu_arch":"x86_64","gpu_model":"A100"},"chat_template_sha256":"cf14acc896c31b582fbd6f104509255474ff40bdfec27148375b825db10a6585","checkpoint":{"repository":"example-org/example-model-mini-ckpt","revision":"0123456789abcdef0123456789abcdef01234567"},"engine":{"image_digest":"sha256:ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34","name":"vllm","version":"0.35.0"},"env":{},"files":[{"path":"config.json","sha256":"3333333333333333333333333333333333333333333333333333333333333333"},{"path":"model.safetensors","sha256":"4444444444444444444444444444444444444444444444444444444444444444"}],"flags":{"max-model-len":"262144"},"kind":"served","scheme":"v1"}`}
	// NoLen has no max-model-len flag: the KV check holds the cache to the verification record's maxModelLen.
	NoLen = Variant{Flags: slices.Clone(toolFlags), ID: "45a751ddc067caece59dec074e50cb8307eaa3c082b90a74924aea89fa857c4f",
		Canonical: `{"accelerator":{"cpu_arch":"x86_64","gpu_model":"A100"},"chat_template_sha256":"cf14acc896c31b582fbd6f104509255474ff40bdfec27148375b825db10a6585","checkpoint":{"repository":"example-org/example-model-mini-ckpt","revision":"0123456789abcdef0123456789abcdef01234567"},"engine":{"image_digest":"sha256:ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34ab12cd34","name":"vllm","version":"0.35.0"},"env":{},"files":[{"path":"config.json","sha256":"3333333333333333333333333333333333333333333333333333333333333333"},{"path":"model.safetensors","sha256":"4444444444444444444444444444444444444444444444444444444444444444"}],"flags":{"enable-auto-tool-choice":"true","tool-call-parser":"qwen3_coder"},"kind":"served","scheme":"v1"}`}
	// Stale is the family as it was when an earlier Instance started, with StaleTemplate as its chat template (see StaleID): the Instance and the identity record of
	// that time. The deployment the rig holds beside them is the current one, which no longer holds that template: a test sets its ChatTemplate to nil and gives a
	// Hub that serves the template the checkpoint holds.
	Stale = Variant{Flags: Standard.Flags, ID: StaleID, Canonical: StaleCanonicalJSON}
)
