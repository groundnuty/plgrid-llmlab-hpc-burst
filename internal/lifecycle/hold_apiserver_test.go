package lifecycle

// The crash-loop hold's record on a real API server, written and lifted under the lifecycle controller's own identity
// (HBEP-7, Health and restarts, The crash-loop hold; #834). The scenario rows of hold_test.go run on
// controller-runtime's fake client, which enforces neither RBAC nor a ControllerRevision's rules; this test starts
// internal/testenv's control plane, installs the controllers' roles and tokens with the launcher's own function
// (internal/launcher.PrepareControllerIdentities, as cmd/hpcburst-controller's harness does), and runs the pass's
// recordHold and applyHolds through a client of the lifecycle identity. What it reads back comes from another client,
// the administrator's: what the API server stored. A refused create or patch fails the pass, and so the test. It uses
// #61's envtest block, 29204-29207, as TestVerificationRecordRoundTripsThroughTheAPIServer does, so run it under
// envtest.lock.

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/testenv"
	pfake "github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider/fake"
)

func TestCrashLoopHoldRecordIsWrittenAndLiftedUnderTheLifecycleIdentity(t *testing.T) {
	t.Setenv("HPCBURST_TESTENV_PORT_BASE", managerPortBase)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	cp, err := testenv.Start(ctx, t.TempDir(), testenv.Options{})
	if err != nil {
		t.Fatalf("start the control plane: %v", err)
	}
	defer func() {
		if err := cp.Stop(); err != nil {
			t.Errorf("stop the control plane: %v", err)
		}
		if err := cp.AssertAllDead(); err != nil {
			t.Errorf("leftover process: %v", err)
		}
	}()
	s, err := Scheme()
	if err != nil {
		t.Fatal(err)
	}
	admin, err := client.New(cp.Config, client.Options{Scheme: s})
	if err != nil {
		t.Fatal(err)
	}
	if err := admin.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: rigNS}}); err != nil {
		t.Fatal(err)
	}
	state := t.TempDir()
	if _, err := launcher.PrepareControllerIdentities(ctx, cp.Config, state, io.Discard); err != nil {
		t.Fatalf("install the controllers' roles and identities: %v", err)
	}
	cfg, err := clientcmd.BuildConfigFromFlags("", launcher.ControllerKubeconfig(state, launcher.ControllerLifecycleIdentity))
	if err != nil {
		t.Fatal(err)
	}
	lc, err := client.New(cfg, client.Options{Scheme: s})
	if err != nil {
		t.Fatal(err)
	}
	// The identity must be the lifecycle controller's, or a pass could succeed as someone with more rights.
	var probe appsv1.ControllerRevisionList
	if err := lc.List(ctx, &probe, client.InNamespace(rigNS)); err != nil {
		t.Fatalf("the lifecycle identity cannot list ControllerRevisions: %v", err)
	}
	if err := lc.List(ctx, &corev1.SecretList{}, client.InNamespace("kube-system")); err == nil || !strings.Contains(err.Error(), "forbidden") {
		t.Fatalf("the lifecycle identity listed kube-system's Secrets (err %v): the client is not the narrow identity", err)
	}

	rec := &MemoryRecorder{}
	r := &Reconciler{Client: lc, Reader: lc, Recorder: rec, Clock: pfake.NewClock(time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC))}
	class := v1alpha1.AcceleratorClass{GPUModel: rigGPU, CPUArch: rigArch}
	id := v1alpha1.FullDeploymentID(strings.Repeat("d", 64))
	md := mdSpec("md")
	start := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	in := &v1alpha1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: "md-abcde", Namespace: rigNS, UID: types.UID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")},
		Spec:       v1alpha1.InstanceSpec{DeploymentID: id},
		Status:     v1alpha1.InstanceStatus{Phase: v1alpha1.InstanceVerifying},
	}
	pass := func(now time.Time) *pass {
		return &pass{r: r, ctx: ctx, md: md, now: now, mem: r.memory(),
			ids: map[v1alpha1.AcceleratorClass]*classID{class: {class: class, id: id}}, insts: []*v1alpha1.Instance{in}}
	}

	// The failed first start writes the record, through the lifecycle identity.
	p := pass(start)
	if err := p.recordHold(in, v1alpha1.ReasonQualificationFailed, "the Instance's qualification failed"); err != nil {
		t.Fatalf("recordHold under the lifecycle identity: %v", err)
	}
	name := "crash-loop-hold-" + string(in.UID)
	var got appsv1.ControllerRevision
	if err := admin.Get(ctx, client.ObjectKey{Namespace: rigNS, Name: name}, &got); err != nil {
		t.Fatalf("the record %s as the API server stored it: %v", name, err)
	}
	if got.Labels[v1alpha1.LabelRecord] != "crash-loop-hold" || got.Labels[v1alpha1.LabelDeploymentID] != strings.Repeat("d", 12) {
		t.Errorf("record labels %v, want record=crash-loop-hold and the ID's display form", got.Labels)
	}
	var d struct {
		Trigger    string `json:"trigger"`
		Instance   string `json:"instance"`
		FirstStart bool   `json:"firstStart"`
		Shapes     *struct {
			OutputTypical int32 `json:"outputTypical"`
		} `json:"shapes"`
	}
	if err := json.Unmarshal(got.Data.Raw, &d); err != nil {
		t.Fatal(err)
	}
	if d.Trigger != v1alpha1.ReasonQualificationFailed || d.Instance != "md-abcde" || !d.FirstStart || d.Shapes == nil || d.Shapes.OutputTypical != 512 {
		t.Errorf("record data %s, want QualificationFailed of md-abcde, a first start, output typical 512 (mdSpec's)", got.Data.Raw)
	}

	// A later pass reads the record through the lifecycle identity and holds the class.
	p = pass(start.Add(time.Minute))
	if err := p.applyHolds(); err != nil {
		t.Fatalf("applyHolds under the lifecycle identity: %v", err)
	}
	if p.ids[class].held == "" {
		t.Fatalf("the class is not held after its record was read back")
	}

	// The operator's annotation names the record: the pass marks it lifted, a patch of the record's metadata, which the
	// lifecycle identity's role must allow, and leaves its data as it was.
	md.Annotations = map[string]string{v1alpha1.Group + "/lift-crash-loop-hold": name}
	p = pass(start.Add(2 * time.Minute))
	if err := p.applyHolds(); err != nil {
		t.Fatalf("the lift under the lifecycle identity: %v", err)
	}
	if p.ids[class].held != "" {
		t.Errorf("the class is still held after the lift")
	}
	var lifted appsv1.ControllerRevision
	if err := admin.Get(ctx, client.ObjectKey{Namespace: rigNS, Name: name}, &lifted); err != nil {
		t.Fatal(err)
	}
	if mark := lifted.Annotations[v1alpha1.Group+"/crash-loop-hold-lifted"]; !strings.Contains(mark, "operator") || !strings.Contains(mark, "2026-12-26T12:02:00Z") {
		t.Errorf("the lifted mark is %q, want the operator's lift and its time", mark)
	}
	if string(lifted.Data.Raw) != string(got.Data.Raw) {
		t.Errorf("the record's data changed with the lift: %s, was %s", lifted.Data.Raw, got.Data.Raw)
	}
	if n := len(rec.Find(eventReady, "CrashLoopHoldLifted")); n != 1 {
		t.Errorf("%d CrashLoopHoldLifted events, want 1", n)
	}
}
