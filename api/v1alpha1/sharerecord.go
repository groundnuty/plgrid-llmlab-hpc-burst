package v1alpha1

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
)

// The share record of an Allocation (HBEP-259, phase 1, The share record): the room claimed on it, kept in its
// annotation AnnotationShares as a JSON list of claims, one per Instance. The lifecycle controller is its one writer
// and writes it by compare-and-swap. EncodeShares and DecodeShares are its one codec, so a writer and a reader can't
// drift. Both are strict: a record holds exactly the fields below, each once, spelled exactly, with the value kinds
// EncodeShares writes, uid the one field a claim may leave out (HBEP-259, phase 1, The share record: "the one optional
// field"), and a claim that names no deployment or Instance, a negative GPU index, a share that isn't positive, an
// empty uid or a uid another claim holds is refused. A record that doesn't decode is an error, never an empty one: an
// unreadable record must not read as free room.

// ShareEntry is one claim in an Allocation's share record: the room one Instance of one deployment holds on one GPU
// of the Allocation.
//
// +kubebuilder:object:generate=false
type ShareEntry struct {
	// Deployment is the ModelDeployment's name, in the Allocation's namespace.
	Deployment string `json:"deployment"`
	// Instance is the name of the Instance the claim is for, which the claimant chooses before it creates the
	// Instance, so a retry reuses the claim and never places twice.
	Instance string `json:"instance"`
	// GPUIndex is the GPU's position among the GPUs the Allocation's agent registers, in index order, counted from 0
	// (HBEP-259, phase 1, The agent: Devices; amended 2026-12-30): not the registered index itself, which isn't known
	// when the claim is written, before the job starts. The controller maps the position to the registered index in
	// the desired state and in the cap it verifies against, so a claim never changes once written. Always 0 in phase
	// 1, whose Allocations hold one GPU.
	GPUIndex int32 `json:"gpuIndex"`
	// GPUMemory is the deployment's spec.share.gpuMemory.
	GPUMemory resource.Quantity `json:"gpuMemory"`
	// CPUsPerGPU and MemPerGPU are the deployment's spec.resources: what its Instance needs inside the job.
	CPUsPerGPU int32             `json:"cpusPerGpu"`
	MemPerGPU  resource.Quantity `json:"memPerGpu"`
	// UID is the claimed Instance's UID, once its placement is confirmed (HBEP-259, phase 1, The share record: The
	// confirm): absent on a claim whose Instance isn't confirmed yet, which the claimant creates and then confirms by a
	// second compare-and-swap that writes it, and set in the create request on the claim of the deployment that creates
	// the Allocation. Written once, never changed: a claim that carries it is spent once its Instance is gone.
	UID types.UID `json:"uid,omitempty"`
}

// shareEntryKinds is each field of a claim, by its JSON name, with the kind of JSON value it holds: a quantity is a
// string, as EncodeShares writes it, and so is a UID.
var shareEntryKinds = map[string]string{
	"deployment": "string", "instance": "string", "gpuIndex": "number",
	"gpuMemory": "string", "cpusPerGpu": "number", "memPerGpu": "string", "uid": "string",
}

// shareEntryOptional names the one field of shareEntryKinds a claim may leave out (ShareEntry.UID). Every other field
// is required.
const shareEntryOptional = "uid"

// EncodeShares returns the annotation value of a share record. It refuses a claim that DecodeShares would refuse, so
// a record it writes always reads back. No claim encodes as "[]".
func EncodeShares(entries []ShareEntry) (string, error) {
	if err := checkShares(entries); err != nil {
		return "", err
	}
	if len(entries) == 0 {
		return "[]", nil
	}
	b, err := json.Marshal(entries)
	if err != nil {
		return "", fmt.Errorf("annotation %s: %w", AnnotationShares, err)
	}
	return string(b), nil
}

// DecodeShares reads a share record. It refuses anything EncodeShares does not write: a value that is not one JSON
// list of objects, an unknown, misspelled, repeated or missing field, a value of the wrong kind (a quantity as a
// number, a null), anything after the list, and a claim that checkShares refuses.
func DecodeShares(value string) ([]ShareEntry, error) {
	fail := func(err error) ([]ShareEntry, error) {
		return nil, fmt.Errorf("annotation %s %q: %w", AnnotationShares, value, err)
	}
	if err := shareRecordShape([]byte(value)); err != nil {
		return fail(err)
	}
	d := json.NewDecoder(strings.NewReader(value))
	d.DisallowUnknownFields()
	var entries []ShareEntry
	if err := d.Decode(&entries); err != nil {
		return fail(err)
	}
	if _, err := d.Token(); !errors.Is(err, io.EOF) {
		return fail(errors.New("something follows the list"))
	}
	if err := checkShares(entries); err != nil {
		return fail(err)
	}
	if entries == nil {
		entries = []ShareEntry{}
	}
	return entries, nil
}

// shareRecordShape checks a record's JSON before it is decoded: one list, of flat objects, each holding every field
// of shareEntryKinds exactly once, by its exact name (encoding/json would match a name in any case, and keep the last
// of a repeated one), with a value of its kind; the optional uid at most once.
func shareRecordShape(b []byte) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	if tok, err := d.Token(); err != nil {
		return err
	} else if tok != json.Delim('[') {
		return fmt.Errorf("the record is %v, not a JSON list", tok)
	}
	for i := 0; d.More(); i++ {
		if tok, err := d.Token(); err != nil {
			return err
		} else if tok != json.Delim('{') {
			return fmt.Errorf("claim %d is %v, not an object", i, tok)
		}
		seen := map[string]bool{}
		for d.More() {
			tok, err := d.Token()
			if err != nil {
				return err
			}
			key, _ := tok.(string)
			kind, known := shareEntryKinds[key]
			switch {
			case !known:
				return fmt.Errorf("claim %d has the unknown field %q", i, key)
			case seen[key]:
				return fmt.Errorf("claim %d has the field %q twice", i, key)
			}
			seen[key] = true
			val, err := d.Token()
			if err != nil {
				return err
			}
			got := ""
			switch val.(type) {
			case string:
				got = "string"
			case json.Number:
				got = "number"
			}
			if got != kind {
				return fmt.Errorf("claim %d's %s is %v, want a JSON %s", i, key, val, kind)
			}
			if key == shareEntryOptional && val == "" {
				return fmt.Errorf("claim %d's uid is empty", i)
			}
		}
		if _, err := d.Token(); err != nil { // '}'
			return err
		}
		for key := range shareEntryKinds {
			if !seen[key] && key != shareEntryOptional {
				return fmt.Errorf("claim %d has no %s", i, key)
			}
		}
	}
	_, err := d.Token() // ']'
	return err
}

// checkShares refuses a claim no writer may record: one that names no deployment or Instance, or one whose name is not
// a DNS subdomain, as an object's name is; a negative GPU index; a share, CPUs or memory that isn't positive; two
// claims for one Instance; and a uid another claim holds. A uid given as "" is refused before decoding
// (shareRecordShape), since a decoded empty uid can't be told from an absent one; EncodeShares leaves an empty uid out.
func checkShares(entries []ShareEntry) error {
	instances := map[string]bool{}
	uids := map[types.UID]bool{}
	for i, e := range entries {
		for _, n := range []struct{ field, name string }{{"deployment", e.Deployment}, {"instance", e.Instance}} {
			if errs := validation.IsDNS1123Subdomain(n.name); len(errs) != 0 {
				return fmt.Errorf("claim %d's %s %q is not an object name: %s", i, n.field, n.name, strings.Join(errs, "; "))
			}
		}
		switch {
		case instances[e.Instance]:
			return fmt.Errorf("claim %d is a second claim for Instance %s", i, e.Instance)
		case e.GPUIndex < 0:
			return fmt.Errorf("claim %d's gpuIndex %d is negative", i, e.GPUIndex)
		case e.GPUMemory.Sign() <= 0:
			return fmt.Errorf("claim %d's gpuMemory %s is not positive", i, e.GPUMemory.String())
		case e.CPUsPerGPU < 1:
			return fmt.Errorf("claim %d's cpusPerGpu %d is not positive", i, e.CPUsPerGPU)
		case e.MemPerGPU.Sign() <= 0:
			return fmt.Errorf("claim %d's memPerGpu %s is not positive", i, e.MemPerGPU.String())
		}
		instances[e.Instance] = true
		if e.UID != "" {
			if uids[e.UID] {
				return fmt.Errorf("claim %d's uid %s is another claim's", i, e.UID)
			}
			uids[e.UID] = true
		}
	}
	return nil
}
