// Package staging decides what a staging directory's items are to the given stacks (HBEP-11, What is staged): in
// use, and by what; unused; prunable; or unrecognised. It reads snapshots of the stacks' APIs and one directory's
// listing, and decides nothing from a timestamp. It also keeps the prune's plan (plan.go). It runs no command: the
// listing and the removals are the Provider's (HBEP-4, ListStaged and RemoveStaged), and the command is
// cmd/hpcburst's.
package staging

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	appsv1 "k8s.io/api/apps/v1"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/deploymentspec"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
)

// Stack is one given stack's read: its API's objects in every namespace, and its current builds.
type Stack struct {
	// Name names the stack in the output: its state directory.
	Name string
	// Err is why its API, or a part of it, was not read: every directory is then not read.
	Err                error
	ModelDeployments   []v1alpha1.ModelDeployment
	Instances          []v1alpha1.Instance
	Allocations        []v1alpha1.Allocation
	Providers          []v1alpha1.Provider
	IdentityRecords    []appsv1.ControllerRevision
	AccountingRecords  []appsv1.ControllerRevision
	CurrentBuilds      map[string]bool
	CurrentBuildsError error // the current builds weren't read: every build is in use
}

// ProviderRef is one Provider of a given stack.
type ProviderRef struct {
	Stack    int // index into the stacks
	Provider string
}

// Directory is one staging directory: one login and one resolved stagingDir, and every given stack's Provider on
// it (HBEP-11, One directory, several Providers).
type Directory struct {
	// Name names it in the output: its Providers, never its path, which is account data.
	Name      string
	Providers []ProviderRef
	// ReadErr is why it was not read: its listing, its queue, or a Provider on its login that couldn't be resolved.
	ReadErr error
	Items   []provider.StagedItem
	// LiveTags are the tags of the live jobs of the calling user in the login's queue.
	LiveTags map[string]bool
}

// State is a directory's state.
type State string

const (
	StateRead     State = "read"
	StateNotRead  State = "not read"
	StateUnknown  State = "unknown"
	StateShared   State = "shared"
	StateFastPath State = "beside a fast path"
)

// ItemState is an item's state.
type ItemState string

const (
	ItemInUse        ItemState = "in use"
	ItemUnused       ItemState = "unused"
	ItemUnusedShared ItemState = "unused here (shared)"
	ItemPrunable     ItemState = "prunable"
	ItemUnrecognised ItemState = "unrecognised"
)

// ItemVerdict is one item and what it is.
type ItemVerdict struct {
	Item  provider.StagedItem
	State ItemState
	// UsedBy names what uses it: a deployment and ID, an Allocation, or a current build.
	UsedBy []string
}

// Verdict is one directory's decision.
type Verdict struct {
	Directory string
	// States are every state that applies, most serious first; [read] when none does.
	States []State
	// Why says why for each state but read.
	Why   []string
	Items []ItemVerdict
}

// Prunable reports whether the directory's prunable items may go: it is read, not unknown, not shared and not beside
// a fast path.
func (v Verdict) Prunable() bool { return len(v.States) == 1 && v.States[0] == StateRead }

// uses is what the stacks name, keyed as the items are.
type uses map[string][]string

func (u uses) add(key, by string) {
	for _, b := range u[key] {
		if b == by {
			return
		}
	}
	u[key] = append(u[key], by)
}

// identity is the part of an identity record the inventory reads: its full hash and its canonical object.
type identity struct {
	SHA256    string `json:"sha256"`
	Canonical struct {
		Kind       string `json:"kind"`
		Checkpoint struct {
			Repository string `json:"repository"`
			Revision   string `json:"revision"`
		} `json:"checkpoint"`
		Engine struct {
			ImageDigest string `json:"image_digest"`
		} `json:"engine"`
	} `json:"canonical"`
}

func checkpointKey(repo, rev string) string { return repo + "@" + rev }

// Classify decides one directory for the given stacks.
func Classify(stacks []Stack, d Directory) Verdict {
	v := Verdict{Directory: d.Name}
	state := func(s State, why string) {
		v.States = append(v.States, s)
		v.Why = append(v.Why, why)
	}
	if d.ReadErr != nil {
		state(StateNotRead, d.ReadErr.Error())
	}
	images, checkpoints := uses{}, uses{}
	for _, st := range stacks {
		if st.Err != nil {
			state(StateNotRead, fmt.Sprintf("stack %s: %v", st.Name, st.Err))
		}
	}

	// The deployments whose end isn't recorded, instances 0 included, by their current served spec.
	for _, st := range stacks {
		for i := range st.ModelDeployments {
			md := &st.ModelDeployments[i]
			if deploymentspec.Ended(md) || md.Spec.Source.Served == nil {
				continue
			}
			by := fmt.Sprintf("ModelDeployment %s/%s (stack %s)", md.Namespace, md.Name, st.Name)
			s := md.Spec.Source.Served
			images.add(s.Engine.ImageDigest, by)
			checkpoints.add(checkpointKey(s.Checkpoint.Repository, s.Checkpoint.Revision), by)
		}
	}
	// The live Instances, by their deployment ID's identity record: an old ID still serving after a spec change too.
	// A live Instance whose record can't be read is a part not read: nothing can be pruned on the guess.
	for _, st := range stacks {
		records := map[string][]*appsv1.ControllerRevision{} // by name, in any namespace: a managed ID's is in the system's
		for i := range st.IdentityRecords {
			r := &st.IdentityRecords[i]
			records[r.Name] = append(records[r.Name], r)
		}
		for i := range st.Instances {
			in := &st.Instances[i]
			if in.Status.Phase == v1alpha1.InstanceEnded {
				continue
			}
			id, ok := identityOf(records, in)
			switch {
			case !ok:
				state(StateNotRead, fmt.Sprintf("stack %s: the identity record of live Instance %s/%s was not read", st.Name, in.Namespace, in.Name))
				continue
			case id.Canonical.Kind == "managed":
				continue // a managed catalog entry stages nothing on a batch platform
			}
			by := fmt.Sprintf("Instance %s/%s, deployment ID %s (stack %s)", in.Namespace, in.Name, displayID(string(in.Spec.DeploymentID)), st.Name)
			images.add(id.Canonical.Engine.ImageDigest, by)
			checkpoints.add(checkpointKey(id.Canonical.Checkpoint.Repository, id.Canonical.Checkpoint.Revision), by)
		}
	}

	// The Allocations: their directories by tag, whatever their phase; the Providers of this directory; the fast path.
	onDir := map[string]bool{} // "<stack>/<provider>"
	shared := false
	for _, p := range d.Providers {
		onDir[fmt.Sprint(p.Stack)+"/"+p.Provider] = true
		for _, pr := range stacks[p.Stack].Providers {
			if pr.Name == p.Provider && pr.Spec.StagingShared {
				shared = true
			}
		}
	}
	allocs, recorded := uses{}, map[string]bool{}
	allocOnDir := false
	var blocking []string
	for si, st := range stacks {
		known := map[string]bool{} // the stack's Providers now
		for i := range st.Providers {
			known[st.Providers[i].Name] = true
		}
		hosted := map[string]bool{} // Allocations a live Instance runs on
		for i := range st.Instances {
			if in := &st.Instances[i]; in.Status.Phase != v1alpha1.InstanceEnded {
				hosted[in.Namespace+"/"+in.Spec.AllocationRef.Name] = true
			}
		}
		for i := range st.Allocations {
			a := &st.Allocations[i]
			tag := v1alpha1.JobTag(a.Namespace, a.Name, a.UID)
			allocs.add(tag, fmt.Sprintf("Allocation %s/%s (stack %s)", a.Namespace, a.Name, st.Name))
			// Its Provider by the reference the Provider's controller reconciles on, never a label; one with no
			// reference, or naming a Provider the stack no longer has (deleted while its Allocations finish), counts
			// on every directory.
			if ref := a.Spec.ProviderConfigReference; ref != nil && known[ref.Name] && !onDir[fmt.Sprint(si)+"/"+ref.Name] {
				continue
			}
			allocOnDir = true
			if a.Status.AtProvider.Phase == v1alpha1.AllocationRunning && !hosted[a.Namespace+"/"+a.Name] {
				blocking = append(blocking, fmt.Sprintf("Allocation %s/%s of %s (stack %s): its job runs and hosts no live Instance",
					a.Namespace, a.Name, deploymentOf(a), st.Name))
			}
		}
		for i := range st.AccountingRecords {
			var data v1alpha1.AccountingRecordData
			if json.Unmarshal(st.AccountingRecords[i].Data.Raw, &data) == nil && data.Tag != "" {
				recorded[data.Tag] = true
			}
		}
	}

	// The builds: every build while a given stack has an Allocation on this directory; else the current ones.
	buildsUnknown := ""
	for _, st := range stacks {
		if st.CurrentBuildsError != nil {
			buildsUnknown = fmt.Sprintf("stack %s's current builds weren't read (%v)", st.Name, st.CurrentBuildsError)
		}
	}

	var foreign []string
	for _, it := range d.Items {
		iv := ItemVerdict{Item: it}
		switch it.Kind {
		case provider.StagedImage:
			iv.UsedBy = images[it.Digest]
		case provider.StagedCheckpoint:
			iv.UsedBy = checkpoints[checkpointKey(it.Repository, it.Revision)]
		case provider.StagedBuild:
			switch {
			case allocOnDir:
				iv.UsedBy = []string{"a given stack's Allocation on this directory (a pending job runs its agent at its start; a relay reconnects through it)"}
			case buildsUnknown != "":
				iv.UsedBy = []string{buildsUnknown}
			default:
				for _, st := range stacks {
					if st.CurrentBuilds[it.Key] {
						iv.UsedBy = append(iv.UsedBy, "a current build of stack "+st.Name)
					}
				}
			}
		case provider.StagedAllocation:
			iv.UsedBy = allocs[it.Tag]
			if len(iv.UsedBy) == 0 && !recorded[it.Tag] {
				foreign = append(foreign, it.Tag)
			}
			if len(iv.UsedBy) == 0 && recorded[it.Tag] && d.LiveTags[it.Tag] {
				iv.UsedBy = []string{"a live job in the queue"}
			}
		}
		switch {
		case it.Kind == provider.StagedUnrecognised:
			iv.State = ItemUnrecognised
		case len(iv.UsedBy) > 0:
			iv.State = ItemInUse
		case it.Kind == provider.StagedAllocation && !recorded[it.Tag]:
			iv.State = ItemUnused // another stack's, or no stack's: the directory is unknown
		default:
			iv.State = ItemPrunable // decided below once the directory's states are known
		}
		v.Items = append(v.Items, iv)
	}
	if len(foreign) > 0 {
		sort.Strings(foreign)
		state(StateUnknown, "Allocation directories no given stack has or recorded: "+strings.Join(foreign, ", "))
	}
	if shared {
		state(StateShared, "a Provider on it sets stagingShared")
	}
	if len(blocking) > 0 {
		sort.Strings(blocking)
		state(StateFastPath, strings.Join(blocking, "; "))
	}
	if len(v.States) == 0 {
		v.States, v.Why = []State{StateRead}, []string{""}
	}
	if !v.Prunable() {
		for i := range v.Items {
			if v.Items[i].State == ItemPrunable {
				v.Items[i].State = ItemUnused
				if shared {
					v.Items[i].State = ItemUnusedShared
				}
			}
		}
	}
	for i := range v.Items {
		if v.Items[i].State == ItemPrunable && v.Items[i].Item.SizeKiB < 0 {
			v.Items[i].State = ItemUnused // its size wasn't read, so its copy can't be bound in a plan
		}
	}
	return v
}

func deploymentOf(a *v1alpha1.Allocation) string {
	if md := a.Labels[v1alpha1.LabelModelDeployment]; md != "" {
		return "ModelDeployment " + a.Namespace + "/" + md
	}
	return "no ModelDeployment"
}

// displayID is a deployment ID's display form, its first DisplayIDLength characters.
func displayID(id string) string {
	if len(id) > v1alpha1.DisplayIDLength {
		return id[:v1alpha1.DisplayIDLength]
	}
	return id
}

// identityOf is a live Instance's identity record, read whole: the record named for its deployment ID (in its
// namespace, else the one other namespace that has it), whose full hash is the Instance's ID, of a known kind, and,
// for a served ID, naming an image digest and a checkpoint. Anything else is not read: nothing is pruned on a guess.
func identityOf(records map[string][]*appsv1.ControllerRevision, in *v1alpha1.Instance) (identity, bool) {
	name, err := v1alpha1.IdentityRecordName(string(in.Spec.DeploymentID))
	if err != nil {
		return identity{}, false
	}
	var rec *appsv1.ControllerRevision
	for _, r := range records[name] {
		if r.Namespace == in.Namespace {
			rec = r
		}
	}
	if rec == nil && len(records[name]) == 1 {
		rec = records[name][0]
	}
	var id identity
	if rec == nil || json.Unmarshal(rec.Data.Raw, &id) != nil || id.SHA256 != string(in.Spec.DeploymentID) {
		return identity{}, false
	}
	switch c := id.Canonical; c.Kind {
	case "managed":
		return id, true
	case "served":
		return id, c.Engine.ImageDigest != "" && c.Checkpoint.Repository != "" && c.Checkpoint.Revision != ""
	}
	return identity{}, false
}
