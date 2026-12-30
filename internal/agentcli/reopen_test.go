package agentcli

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// reopenMD is a ModelDeployment whose end was recorded at endedAt with reason, with the given spec.endTime (nil for
// none).
func reopenMD(reason string, endedAt time.Time, end *time.Time) *v1alpha1.ModelDeployment {
	md := endNowMD(end)
	md.Status.Ended = &v1alpha1.EndRecord{Time: metav1.NewTime(endedAt), Reason: reason}
	return md
}

// hpcburst reopen (beta; HBEP-7, The named reopen): on an EndTime end whose spec.endTime is unset or ahead, it writes
// the reopen annotation, the recorded end's time exactly, in one update and no Operation.
func TestReopenWritesTheRecordedEndsTime(t *testing.T) {
	endedAt := t0.Add(-2*time.Hour + 500*time.Millisecond) // the annotation names it to the second
	ahead := t0.Add(24 * time.Hour)
	for _, c := range []struct {
		name string
		end  *time.Time
	}{{"no end time", nil}, {"an end time a day ahead", &ahead}} {
		t.Run(c.name, func(t *testing.T) {
			w := newWorld(t, []client.Object{reopenMD(v1alpha1.EndRecordEndTime, endedAt, c.end)})
			if code := w.run("", "reopen", "m", "-n", testNS); code != exitOK {
				t.Fatalf("exit %d, stderr %q", code, w.errs.String())
			}
			want := endedAt.UTC().Truncate(time.Second).Format(time.RFC3339)
			if got := w.md("m").Annotations[v1alpha1.AnnotationReopen]; got != want {
				t.Errorf("the reopen annotation %q, want %q", got, want)
			}
			if got := w.writes(); len(got) != 1 || got[0] != "update *v1alpha1.ModelDeployment" {
				t.Errorf("writes %v, want the one update", got)
			}
			if ops := w.operations(); len(ops) != 0 {
				t.Errorf("Operations %v, want none", ops)
			}
		})
	}
}

// It writes nothing, and says why, when there is nothing to reopen; and it refuses, with exit 1 and the fix, a serving
// window's end (final) and an EndTime end whose spec.endTime has passed (a reopen would record a new end at once).
func TestReopenWritesNothingOrRefuses(t *testing.T) {
	endedAt := t0.Add(-2 * time.Hour)
	past := t0.Add(-time.Hour)
	reopened := reopenMD(v1alpha1.EndRecordEndTime, endedAt, nil)
	at := metav1.NewTime(endedAt)
	reopened.Status.LastReopen = &at
	annotated := reopenMD(v1alpha1.EndRecordEndTime, endedAt, nil)
	annotated.Annotations = map[string]string{v1alpha1.AnnotationReopen: endedAt.UTC().Format(time.RFC3339)}
	for _, c := range []struct {
		name string
		md   *v1alpha1.ModelDeployment
		exit int
		want string
	}{
		{"not ended", endNowMD(nil), exitOK, "its end is not recorded"},
		{"already reopened", reopened, exitOK, "was already reopened"},
		{"already annotated", annotated, exitOK, "already names its recorded end"},
		{"a serving window's end", reopenMD(v1alpha1.EndRecordServingWindow, endedAt, nil), exitFail, "which is final"},
		{"a past spec.endTime", reopenMD(v1alpha1.EndRecordEndTime, endedAt, &past), exitFail, "would record a new end at once: set spec.endTime later, or remove it"},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newWorld(t, []client.Object{c.md})
			if code := w.run("", "reopen", "m", "-n", testNS); code != c.exit {
				t.Fatalf("exit %d, want %d; stderr %q", code, c.exit, w.errs.String())
			}
			if got := w.writes(); len(got) != 0 {
				t.Errorf("writes %v, want none", got)
			}
			// A refusal's reason is on stderr, as every refusal of these commands is; a no-op's is on stdout.
			got := w.out.String()
			if c.exit != exitOK {
				got = w.errs.String()
				if w.out.Len() != 0 {
					t.Errorf("a refusal printed on stdout: %q", w.out.String())
				}
			}
			if !strings.Contains(got, c.want) {
				t.Errorf("output %q, want %q", got, c.want)
			}
		})
	}
}

// An agent identity's write is refused by the capacity guard (an agent may edit only the purpose annotation): the
// command says that reopening needs a caller who may edit the deployment directly.
func TestReopenByAnAgentNamesTheCapacityGuard(t *testing.T) {
	w := newWorld(t, []client.Object{reopenMD(v1alpha1.EndRecordEndTime, t0.Add(-2*time.Hour), nil)}, interceptor.Funcs{
		Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error {
			return errors.New(`ValidatingAdmissionPolicy 'hpcburst-capacity-guard' denied request: an agent may edit only the purpose annotation of a ModelDeployment: every other annotation must stay as it is (HBEP-10, The capacity guard)`)
		},
	})
	if code := w.run("", "reopen", "m", "-n", testNS); code != exitFail {
		t.Fatalf("exit %d, want 1", code)
	}
	if !strings.Contains(w.errs.String(), "reopening needs the host's operator identity") || !strings.Contains(w.errs.String(), "run it with the host's admin kubeconfig") {
		t.Errorf("stderr %q", w.errs.String())
	}
}

// reopen recognises the capacity guard's refusal by the guard's own words (capacityGuardEditRefusal), and nothing else ties
// the two: reword the guard's message and reopen would stop giving its refusal, silently. So the message is READ from
// config/admission/capacity-guard.yaml, the file the launcher installs (config/admission/embed.go), and found by what the
// validation does, never by what it says: the one validation whose expression tests the annotations against
// variables.editableAnnotations. Then the command is driven with that very message.
func TestReopenRecognisesTheCapacityGuardsOwnMessage(t *testing.T) {
	f, err := os.Open(filepath.Join("..", "..", "config", "admission", "capacity-guard.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{}
	if err := utilyaml.NewYAMLOrJSONDecoder(f, 4096).Decode(policy); err != nil {
		t.Fatalf("decode config/admission/capacity-guard.yaml: %v", err)
	}
	if policy.Kind != "ValidatingAdmissionPolicy" || len(policy.Spec.Validations) == 0 {
		t.Fatalf("the first document of config/admission/capacity-guard.yaml is a %q with %d validations, want a ValidatingAdmissionPolicy with some", policy.Kind, len(policy.Spec.Validations))
	}
	var messages []string
	for _, v := range policy.Spec.Validations {
		if strings.Contains(v.Expression, "variables.editableAnnotations") {
			messages = append(messages, v.Message)
		}
	}
	if len(messages) != 1 {
		t.Fatalf("config/admission/capacity-guard.yaml has %d validations on variables.editableAnnotations (messages %q), want exactly one: update this test to say which one answers a write of another annotation, and capacityGuardEditRefusal in reopen.go to its message", len(messages), messages)
	}
	guard := messages[0]
	if !strings.Contains(guard, capacityGuardEditRefusal) {
		t.Fatalf("the capacity guard's message for an annotation edit is %q, which no longer contains %q, the text hpcburst reopen recognises it by: update capacityGuardEditRefusal in internal/agentcli/reopen.go (and the guard's other pins, api/v1alpha1/e2e/admission_capacity_test.go) together with the message", guard, capacityGuardEditRefusal)
	}
	w := newWorld(t, []client.Object{reopenMD(v1alpha1.EndRecordEndTime, t0.Add(-2*time.Hour), nil)}, interceptor.Funcs{
		Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error {
			return errors.New("ValidatingAdmissionPolicy '" + policy.Name + "' denied request: " + guard)
		},
	})
	if code := w.run("", "reopen", "m", "-n", testNS); code != exitFail {
		t.Fatalf("exit %d, want 1", code)
	}
	if !strings.Contains(w.errs.String(), "reopening needs the host's operator identity") {
		t.Errorf("with the guard's own message %q, stderr %q: want the refusal that says reopening needs the host's operator identity", guard, w.errs.String())
	}
}
