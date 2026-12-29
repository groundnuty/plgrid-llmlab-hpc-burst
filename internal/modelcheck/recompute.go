package modelcheck

// The deployment ID, recomputed (HBEP-10, Operator checks, check 1): the ID of the deployment's CURRENT serving spec, by the one function the lifecycle
// controller also builds it with (internal/deploymentspec's ServingSpec) and pkg/deploymentid's Compute, from the checkpoint's file list and the accelerator
// class that the Instance's identity record holds, and the chat template's hash from the spec's own template when it has one, else from the checkpoint's
// template files as the controller resolves them. The record's own template hash is NEVER reused: it may be that of a template the spec has since removed, and
// then an Instance from before the change would pass under the deployment's name.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/deploymentspec"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/deploymentid"
)

// TemplateReader reads a checkpoint's chat-template files, for deploymentid.ResolveChatTemplate: what the controller's source (internal/lifecycle's
// HubSource.TemplateSources) gives. HubTemplates (hub.go) is the real one, and a test gives a fake Hub's.
type TemplateReader interface {
	TemplateSources(ctx context.Context, cp v1alpha1.CheckpointSpec) (deploymentid.TemplateSources, error)
}

// The ways a recompute cannot be made. Each is UNKNOWN (never a failure and never a pass): the Instance may be right, and it cannot be said.
var (
	// ErrRecord is an identity record that cannot give the file list and the accelerator class.
	ErrRecord = errors.New("the identity record does not hold the checkpoint's file list and accelerator class")
	// ErrTemplate is a chat template that cannot be read from the Hub.
	ErrTemplate = errors.New("the chat template could not be read")
)

// recordCanonical is the part of an identity record's canonical object that a recompute reads (HBEP-3, the canonical v1 object): the accelerator class and the
// per-file list of the checkpoint.
type recordCanonical struct {
	Accelerator struct {
		GPUModel string `json:"gpu_model"`
		CPUArch  string `json:"cpu_arch"`
	} `json:"accelerator"`
	Files []struct {
		Path   string `json:"path"`
		SHA256 string `json:"sha256"`
	} `json:"files"`
}

// canonicalOf reads the canonical object from an identity record's data ({"scheme", "sha256", "canonical"}; internal/lifecycle's identityData).
func canonicalOf(data []byte) (accel deploymentid.Accelerator, files []deploymentid.File, err error) {
	var d struct {
		Canonical json.RawMessage `json:"canonical"`
	}
	if json.Unmarshal(data, &d) != nil || len(d.Canonical) == 0 {
		return accel, nil, ErrRecord
	}
	var c recordCanonical
	if json.Unmarshal(d.Canonical, &c) != nil || len(c.Files) == 0 || c.Accelerator.GPUModel == "" {
		return accel, nil, ErrRecord
	}
	for _, f := range c.Files {
		files = append(files, deploymentid.File{Path: f.Path, SHA256: f.SHA256})
	}
	return deploymentid.Accelerator{GPUModel: c.Accelerator.GPUModel, CPUArch: c.Accelerator.CPUArch}, files, nil
}

// templateSHA is the hash of the chat template that scheme v1 hashes (HBEP-3): the spec's own template, else the checkpoint's, as the controller resolves it.
func templateSHA(ctx context.Context, s *v1alpha1.ServingSpec, tr TemplateReader) (string, error) {
	src := deploymentid.TemplateSources{Spec: s.ChatTemplate}
	if s.ChatTemplate == nil {
		if tr == nil {
			return "", fmt.Errorf("%w: no reader of the checkpoint's template files was given", ErrTemplate)
		}
		ts, err := tr.TemplateSources(ctx, s.Checkpoint)
		if err != nil {
			return "", fmt.Errorf("%w: %v", ErrTemplate, err)
		}
		src = ts
		src.Spec = nil
	}
	text, err := deploymentid.ResolveChatTemplate(src)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrTemplate, err)
	}
	return deploymentid.ChatTemplateSHA256(text)
}

// RecomputeID is the full deployment ID (64 hex) of the serving spec s as it stands now, with the file list and accelerator class of the identity record's data.
func RecomputeID(ctx context.Context, s *v1alpha1.ServingSpec, record []byte, tr TemplateReader) (string, error) {
	return recomputeWith(s, record, func() (string, error) { return templateSHA(ctx, s, tr) })
}

// recomputeWith is RecomputeID with the chat template's hash given by template, which a run that recomputes the ID of several Instances resolves once (the Hub is read
// once per run, whatever the number of Instances, and HubReadCap bounds that one read). template is asked only once the record has given its file list and accelerator
// class, as RecomputeID asks the Hub.
func recomputeWith(s *v1alpha1.ServingSpec, record []byte, template func() (string, error)) (string, error) {
	accel, files, err := canonicalOf(record)
	if err != nil {
		return "", err
	}
	tmpl, err := template()
	if err != nil {
		return "", err
	}
	id, err := deploymentid.Compute(deploymentspec.ServingSpec(s, tmpl), accel, files)
	if err != nil {
		return "", fmt.Errorf("the deployment ID of the current spec cannot be computed: %w", err)
	}
	return id.SHA256, nil
}

// flagValue is the last value given for an engine flag, by its name with "_" read as "-", and whether it was given: as the controller reads one
// (internal/lifecycle's flagValue; HBEP-3, the API's EngineFlag; a flag given twice takes the last, as argparse does).
func flagValue(s *v1alpha1.ServingSpec, name string) (string, bool) {
	v, ok := "", false
	for _, f := range s.Flags {
		if strings.ReplaceAll(f.Name, "_", "-") == name {
			v, ok = f.Value, true
		}
	}
	return v, ok
}

// toolFlagsOn says the deployment's flags turn on auto tool choice: enable-auto-tool-choice true (as the controller reads it, internal/lifecycle's
// resolveShapes) with a tool-call-parser. Without both the tool check is not applicable: the engine takes no tool_choice "auto".
func toolFlagsOn(s *v1alpha1.ServingSpec) bool {
	on, _ := flagValue(s, "enable-auto-tool-choice")
	parser, _ := flagValue(s, "tool-call-parser")
	return on == "true" && strings.TrimSpace(parser) != ""
}
