package staging

// The prune's plan (HBEP-11, What is staged, The prune): the items prunable at the dry run, each bound to its copy
// (the whole listed item: its typed key, size, staged-at time and stamp), for the state directories and Providers
// that were named. Its ID is a hash of all of it; the plan is kept beside the first state directory, mode 600, and
// records each item done; a plan that completes is consumed.

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
)

// PlanItem is one item of a plan: its directory and the item as listed at the dry run.
type PlanItem struct {
	Directory string              `json:"directory"`
	Item      provider.StagedItem `json:"item"`
	Done      bool                `json:"done,omitempty"`
}

// Plan is a prune's plan.
type Plan struct {
	SchemaVersion int        `json:"schemaVersion"`
	ID            string     `json:"id"`
	StateDirs     []string   `json:"stateDirs"`
	Providers     []string   `json:"providers"`
	Items         []PlanItem `json:"items"`
}

const planSchema = 1

// planIDForm is a plan ID: the hex of a SHA-256. It is checked before it names a file.
var planIDForm = regexp.MustCompile(`^[0-9a-f]{64}$`)

// NewPlan makes a plan of the items, for the state directories and Providers named, with its ID. An item whose size
// wasn't read is never in a plan: its copy can't be bound.
func NewPlan(stateDirs, providers []string, items []PlanItem) (Plan, error) {
	p := Plan{SchemaVersion: planSchema, StateDirs: sortedCopy(stateDirs), Providers: sortedCopy(providers)}
	for _, it := range items {
		if it.Item.SizeKiB < 0 {
			return Plan{}, fmt.Errorf("item %s: its size wasn't read", it.Item.Path)
		}
		it.Done = false
		p.Items = append(p.Items, it)
	}
	sort.Slice(p.Items, func(i, j int) bool {
		a, b := p.Items[i], p.Items[j]
		if a.Directory != b.Directory {
			return a.Directory < b.Directory
		}
		return a.Item.Path < b.Item.Path
	})
	id, err := planID(p)
	if err != nil {
		return Plan{}, err
	}
	p.ID = id
	return p, nil
}

// planID hashes the plan's state directories, Providers and items, never its ID or what is done.
func planID(p Plan) (string, error) {
	q := Plan{SchemaVersion: p.SchemaVersion, StateDirs: p.StateDirs, Providers: p.Providers}
	for _, it := range p.Items {
		it.Done = false
		q.Items = append(q.Items, it)
	}
	b, err := json.Marshal(q)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

func sortedCopy(s []string) []string {
	out := append([]string(nil), s...)
	sort.Strings(out)
	return out
}

// PlanDir is where plans are kept: staging-plans/ in the first state directory.
func PlanDir(stateDir string) string { return filepath.Join(stateDir, "staging-plans") }

// Save keeps the plan, mode 600, in a directory of mode 700, replacing any copy of it by a rename.
func Save(stateDir string, p Plan) error {
	if !planIDForm.MatchString(p.ID) {
		return fmt.Errorf("plan ID %q is not a SHA-256", p.ID)
	}
	dir := PlanDir(stateDir)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	b, err := json.MarshalIndent(p, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".plan-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.Write(append(b, '\n')); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), filepath.Join(dir, p.ID+".json"))
}

// ErrNoPlan says no kept plan has the ID: a usage error.
var ErrNoPlan = errors.New("no kept plan has that ID")

// Load reads a kept plan, checking that its content is the plan its ID names.
func Load(stateDir, id string) (Plan, error) {
	if !planIDForm.MatchString(id) {
		return Plan{}, fmt.Errorf("%w: %q is not a plan ID", ErrNoPlan, id)
	}
	b, err := os.ReadFile(filepath.Join(PlanDir(stateDir), id+".json"))
	if errors.Is(err, os.ErrNotExist) {
		return Plan{}, ErrNoPlan
	}
	if err != nil {
		return Plan{}, err
	}
	var p Plan
	if err := json.Unmarshal(b, &p); err != nil {
		return Plan{}, fmt.Errorf("plan %s: %w", id, err)
	}
	if got, err := planID(p); err != nil || got != id || p.ID != id || p.SchemaVersion != planSchema {
		return Plan{}, fmt.Errorf("plan %s: its content is not the plan its ID names", id)
	}
	return p, nil
}

// Consume removes a completed plan, so it can't be confirmed again.
func Consume(stateDir, id string) error {
	if !planIDForm.MatchString(id) {
		return fmt.Errorf("%q is not a plan ID", id)
	}
	err := os.Remove(filepath.Join(PlanDir(stateDir), id+".json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// Matches reports whether the plan was made for these state directories and Providers.
func (p Plan) Matches(stateDirs, providers []string) bool {
	return equal(p.StateDirs, sortedCopy(stateDirs)) && equal(p.Providers, sortedCopy(providers))
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Complete reports whether every item is done.
func (p Plan) Complete() bool {
	for _, it := range p.Items {
		if !it.Done {
			return false
		}
	}
	return true
}
