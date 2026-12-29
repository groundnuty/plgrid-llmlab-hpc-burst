package main

// hpcburst staging list|prune (HBEP-11, What is staged; beta): what each cluster Provider's staging directory holds,
// and the removal of what no given stack uses, under an explicit confirm. The rules are internal/staging's; the
// listing and the removals the Provider's (HBEP-4, ListStaged, ListStagedAllocations and RemoveStaged), through
// the Provider's own batch connection and credentials file, as can-submit reads queues.

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm/sshrun"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/staging"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
)

const stagingUsage = `usage:
  hpcburst staging list  [--state-dir DIR]... [--provider NAME] [--json]
  hpcburst staging prune [--state-dir DIR]... [--provider NAME] [--confirm PLAN-ID] [--json]

list shows what each cluster Provider's staging directory holds and what uses it; prune lists what no given
stack uses and keeps that as a plan (a dry run), and with --confirm PLAN-ID removes exactly the plan's items.
Give --state-dir once for every stack that shares a login and its staging directory. Each listing and removal
command can block up to provider.StagingCommandTimeout (10 min). An agent operator takes its human's go before
--confirm: it deletes files on shared HPC storage. Exit: 0 done; 1 a removal failed; 3 a directory not read,
unknown, shared, beside warm capacity, or stopped; 2 usage, or a plan ID that names no kept plan.`

// stagingBatch is what the command needs of a Provider's batch connection.
type stagingBatch interface {
	ListStaged(ctx context.Context) ([]provider.StagedItem, error)
	ListStagedAllocations(ctx context.Context) ([]provider.StagedItem, error)
	RemoveStaged(ctx context.Context, item provider.StagedItem) error
	Paths(ctx context.Context) (slurm.Paths, error)
	QueueStates(ctx context.Context) ([]slurm.QueueState, error)
}

// stagingOpener makes one cluster Provider's batch from its validated profile and credentials: the command's one
// seam to a cluster. Production builds the controller's ssh batch; a test hands it slurm.NewBatch over a fakeslurm
// session.
type stagingOpener func(v slurm.Validated) (stagingBatch, io.Closer, error)

func sshStagingOpener() (open stagingOpener, done func()) {
	dir := ""
	open = func(v slurm.Validated) (stagingBatch, io.Closer, error) {
		if dir == "" {
			base := os.Getenv("XDG_RUNTIME_DIR")
			if !filepath.IsAbs(base) {
				base = os.TempDir()
			}
			d, err := os.MkdirTemp(base, "hpcburst-st-")
			if err != nil {
				return nil, nil, fmt.Errorf("make the ssh control directory: %w", err)
			}
			dir = d
		}
		t, err := sshrun.New(sshrun.Options{Name: "staging-" + v.Settings.Provider, Config: v.SSH, ControlDir: dir, MaxConcurrent: 1})
		if err != nil {
			return nil, nil, fmt.Errorf("the ssh transport: %w", err)
		}
		fresh := slurm.Options{PollInterval: time.Nanosecond, BusyInterval: time.Nanosecond}
		return slurm.NewBatch(t, v.Profile, v.Settings, fresh), t, nil
	}
	done = func() {
		if dir != "" {
			_ = os.RemoveAll(dir)
		}
	}
	return open, done
}

// stagingStack is one given stack: its state directory, its API client (or why there is none) and its current
// builds.
type stagingStack struct {
	StateDir  string
	Client    client.Reader
	ClientErr error
	Builds    func() (map[string]bool, error)
}

type stagingInput struct {
	Stacks   []stagingStack
	Open     stagingOpener
	Provider string // --provider: the directories read are those this Provider is on
	Confirm  string // --confirm PLAN-ID
	Prune    bool
	Now      time.Time
}

func cmdStaging(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) > 0 && (args[0] == "-h" || args[0] == "-help" || args[0] == "--help") {
		// The flags of both subcommands, as each lists them (prune adds --confirm).
		fs := flag.NewFlagSet("staging", flag.ContinueOnError)
		fs.SetOutput(stdout)
		var sl stringList
		fs.Var(&sl, "state-dir", stateDirUsage+" (repeat it for every stack on the login)")
		fs.String("provider", "", "read only the staging directory this Provider is on")
		fs.Bool("json", false, "print the result as JSON")
		fs.String("confirm", "", "prune only: remove exactly the items of this kept plan (the dry run prints its ID)")
		fmt.Fprintln(stdout, stagingUsage)
		fs.PrintDefaults()
		return exitOK
	}
	if len(args) == 0 || (args[0] != "list" && args[0] != "prune") {
		fmt.Fprintln(stderr, stagingUsage)
		return exitUsage
	}
	sub := args[0]
	fs := flags("staging "+sub, stderr)
	fs.Usage = func() { fmt.Fprintln(stderr, stagingUsage); fs.PrintDefaults() }
	var dirs stringList
	var prov, confirm string
	var asJSON bool
	fs.Var(&dirs, "state-dir", stateDirUsage+" (repeat it for every stack on the login)")
	fs.StringVar(&prov, "provider", "", "read only the staging directory this Provider is on")
	fs.BoolVar(&asJSON, "json", false, "print the result as JSON")
	if sub == "prune" {
		fs.StringVar(&confirm, "confirm", "", "remove exactly the items of this kept plan (the dry run prints its ID)")
	}
	if code, done := parse(fs, args[1:]); done {
		return code
	}
	given := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { given[f.Name] = true })
	if (given["provider"] && prov == "") || (given["confirm"] && confirm == "") {
		fmt.Fprintln(stderr, "hpcburst staging: an empty --provider or --confirm; give a value, or leave the flag out")
		return exitUsage
	}
	if len(dirs) == 0 {
		dirs = stringList{""}
	}
	in := stagingInput{Provider: prov, Confirm: confirm, Prune: sub == "prune", Now: time.Now()}
	seen := map[string]bool{}
	for _, d := range dirs {
		dir, err := stateDir(d)
		if err == nil {
			dir, err = filepath.Abs(dir) // one state directory, however it was written
		}
		st := stagingStack{StateDir: dir, ClientErr: err}
		if err == nil {
			if seen[dir] {
				fmt.Fprintln(stderr, "hpcburst staging: a --state-dir is given twice")
				return exitUsage
			}
			seen[dir] = true
			st.Client, st.ClientErr = canSubmitClient(filepath.Join(dir, "kubeconfig"))
			dir := dir
			st.Builds = func() (map[string]bool, error) { return launcher.CurrentBuilds(dir) }
		}
		in.Stacks = append(in.Stacks, st)
	}
	open, done := sshStagingOpener()
	defer done()
	in.Open = open
	return runStaging(ctx, in, asJSON, stdout, stderr)
}

// stringList is a repeatable string flag.
type stringList []string

func (s *stringList) String() string     { return strings.Join(*s, ",") }
func (s *stringList) Set(v string) error { *s = append(*s, v); return nil }

// stagingProvider is one given stack's cluster Provider, resolved to its directory or not.
type stagingProvider struct {
	stack   int
	name    string
	managed bool   // a managed Provider: no staging directory, kept only so a re-read knows it
	login   string // HostName, User and Port of its credentials file; "" when its profile wasn't read
	dir     string // login and the resolved stagingDir; "" when it wasn't resolved
	batch   stagingBatch
	closer  io.Closer
	readErr error
}

// readStacks reads every given stack's API, whole: a list that fails is the stack not read.
func readStacks(ctx context.Context, in stagingInput) []staging.Stack {
	out := make([]staging.Stack, len(in.Stacks))
	for i, s := range in.Stacks {
		// A stack is named by its place among the --state-dir flags, never by its path: no path outside the staging
		// directory is printed.
		st := staging.Stack{Name: fmt.Sprintf("#%d", i+1)}
		out[i] = st
		if s.ClientErr != nil || s.Client == nil {
			err := s.ClientErr
			if err == nil {
				err = errors.New("no API client")
			}
			out[i].Err = fmt.Errorf("the API was not read: %s", withoutPaths(err.Error()))
			continue
		}
		c := s.Client
		var mds v1alpha1.ModelDeploymentList
		var ins v1alpha1.InstanceList
		var as v1alpha1.AllocationList
		var ps v1alpha1.ProviderList
		var ids, accts appsv1.ControllerRevisionList
		for _, l := range []struct {
			what string
			err  error
		}{
			{"ModelDeployments", c.List(ctx, &mds)},
			{"Instances", c.List(ctx, &ins)},
			{"Allocations", c.List(ctx, &as)},
			{"Providers", c.List(ctx, &ps)},
			{"identity records", c.List(ctx, &ids, client.MatchingLabels{v1alpha1.LabelRecord: v1alpha1.RecordIdentity})},
			{"accounting records", c.List(ctx, &accts, client.MatchingLabels{v1alpha1.LabelRecord: v1alpha1.RecordAccounting})},
		} {
			if l.err != nil && out[i].Err == nil {
				out[i].Err = fmt.Errorf("the %s were not read: %s", l.what, withoutPaths(l.err.Error()))
			}
		}
		out[i].ModelDeployments, out[i].Instances, out[i].Allocations = mds.Items, ins.Items, as.Items
		out[i].Providers, out[i].IdentityRecords, out[i].AccountingRecords = ps.Items, ids.Items, accts.Items
		if s.Builds == nil {
			out[i].CurrentBuildsError = errors.New("no state directory")
		} else if out[i].CurrentBuilds, out[i].CurrentBuildsError = s.Builds(); out[i].CurrentBuildsError != nil {
			out[i].CurrentBuildsError = errors.New(withoutPaths(out[i].CurrentBuildsError.Error()))
		}
	}
	return out
}

// loginOf is a Provider's login: its credentials file's HostName, User and Port. Two names of one login node, or two
// login nodes onto one file system, are two logins (a stated limit).
func loginOf(c slurm.SSHConfig) string {
	port := c.Port
	if port == 0 {
		port = 22 // ssh's default, so an omitted Port and Port 22 are one login
	}
	return fmt.Sprintf("%s@%s:%d", c.User, strings.ToLower(c.HostName), port)
}

// resolveProviders reads each given stack's cluster Providers and resolves each to its directory: its login and its
// resolved stagingDir. A Provider whose profile or credentials can't be read, or whose stagingDir can't be resolved,
// is kept unresolved with why.
func resolveProviders(ctx context.Context, in stagingInput, stacks []staging.Stack) []*stagingProvider {
	var out []*stagingProvider
	for si, st := range stacks {
		c := in.Stacks[si].Client
		if c == nil || st.Err != nil {
			continue
		}
		var profiles v1alpha1.PlatformProfileList
		profErr := c.List(ctx, &profiles)
		kinds := map[string]v1alpha1.PlatformKind{}
		for i := range profiles.Items {
			kinds[profiles.Items[i].Name] = profiles.Items[i].Spec.ProviderKind
		}
		for i := range st.Providers {
			p := &st.Providers[i]
			if profErr == nil && kinds[p.Spec.PlatformProfileRef.Name] == v1alpha1.PlatformManaged {
				out = append(out, &stagingProvider{stack: si, name: p.Name, managed: true}) // no staging directory
				continue
			}
			sp := &stagingProvider{stack: si, name: p.Name}
			out = append(out, sp)
			if p.Spec.CredentialsRef != nil {
				knowPath(p.Spec.CredentialsRef.File)
			}
			v, err := (&slurm.ProfileReader{Reader: c}).Read(ctx, p.Name)
			if err != nil {
				sp.readErr = fmt.Errorf("Provider %s: its profile and credentials: %s", p.Name, withoutPaths(err.Error()))
				continue
			}
			sp.login = loginOf(v.SSH)
			knowLogin(v.SSH)
			if in.Open == nil {
				sp.readErr = fmt.Errorf("Provider %s: no way to reach the cluster", p.Name)
				continue
			}
			b, closer, err := in.Open(v)
			if err != nil {
				sp.readErr = fmt.Errorf("Provider %s: %s", p.Name, withoutPaths(err.Error()))
				continue
			}
			sp.batch, sp.closer = b, closer
			paths, err := b.Paths(ctx)
			if err != nil {
				sp.readErr = fmt.Errorf("Provider %s: its staging directory wasn't resolved: %s", p.Name, withoutPaths(err.Error()))
				continue
			}
			knowPath(paths.Staging)
			sp.dir = sp.login + "\x00" + paths.Staging
		}
	}
	return out
}

// stagingDirectory is one directory and the Providers on it.
type stagingDirectory struct {
	key       string
	name      string
	login     string
	providers []*stagingProvider
}

// directoriesOf groups the resolved Providers by directory (HBEP-11, One directory, several Providers).
func directoriesOf(in stagingInput, stacks []staging.Stack, provs []*stagingProvider) []*stagingDirectory {
	byKey := map[string]*stagingDirectory{}
	for _, p := range provs {
		if p.dir == "" {
			continue
		}
		d := byKey[p.dir]
		if d == nil {
			d = &stagingDirectory{key: p.dir, login: p.login}
			byKey[p.dir] = d
		}
		d.providers = append(d.providers, p)
	}
	var out []*stagingDirectory
	for _, d := range byKey {
		var names []string
		for _, p := range d.providers {
			names = append(names, providerRef(stacks, p))
		}
		sort.Strings(names)
		d.name = strings.Join(names, ", ")
		if in.Provider != "" {
			keep := false
			for _, p := range d.providers {
				keep = keep || p.name == in.Provider
			}
			if !keep {
				continue
			}
		}
		out = append(out, d)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

func providerRef(stacks []staging.Stack, p *stagingProvider) string {
	return p.name + "@" + stacks[p.stack].Name
}

// directoryRead lists a directory and its login's queue, and decides it.
func directoryRead(ctx context.Context, stacks []staging.Stack, provs []*stagingProvider, d *stagingDirectory, allocsOnly bool) (staging.Directory, error) {
	sd := staging.Directory{Name: d.name}
	for _, p := range d.providers {
		sd.Providers = append(sd.Providers, staging.ProviderRef{Stack: p.stack, Provider: p.name})
	}
	// A Provider of a given stack that wasn't resolved may be on this directory: on its login, or on any login when
	// its own login isn't known.
	for _, p := range provs {
		if !p.managed && p.dir == "" && (p.login == "" || p.login == d.login) {
			sd.ReadErr = fmt.Errorf("%v: it may share this directory", p.readErr)
		}
	}
	b := d.providers[0].batch
	var err error
	if allocsOnly {
		sd.Items, err = b.ListStagedAllocations(ctx)
	} else {
		sd.Items, err = b.ListStaged(ctx)
	}
	if err != nil && sd.ReadErr == nil {
		sd.ReadErr = fmt.Errorf("the listing: %s", withoutPaths(err.Error()))
	}
	jobs, err := b.QueueStates(ctx)
	if err != nil {
		if sd.ReadErr == nil {
			sd.ReadErr = fmt.Errorf("the queue listing: %s", withoutPaths(err.Error()))
		}
	} else {
		sd.LiveTags = map[string]bool{}
		for _, j := range jobs {
			if jobIsLive(j.State) {
				sd.LiveTags[j.Name] = true
			}
		}
	}
	return sd, nil
}

// stagingReport is the command's result.
type stagingReport struct {
	SchemaVersion int                `json:"schemaVersion"`
	Directories   []stagingDirReport `json:"directories"`
	// Unresolved are the given stacks' Providers whose directory wasn't resolved, and why.
	Unresolved []string `json:"unresolved,omitempty"`
	// Stacks not read, and why.
	StacksNotRead []string `json:"stacksNotRead,omitempty"`
	// PlanID is a prune's plan, kept for --confirm; empty when nothing is prunable.
	PlanID string `json:"planID,omitempty"`
	// Removed, Skipped and Failed are a confirmed prune's outcomes.
	Removed []string `json:"removed,omitempty"`
	Skipped []string `json:"skipped,omitempty"`
	Failed  []string `json:"failed,omitempty"`
}

type stagingDirReport struct {
	Providers   string              `json:"providers"`
	States      []string            `json:"states"`
	Why         []string            `json:"why,omitempty"`
	Items       []stagingItemReport `json:"items"`
	TotalKiB    int64               `json:"totalKiB"`
	PrunableKiB int64               `json:"prunableKiB"`
}

type stagingItemReport struct {
	Kind     string   `json:"kind"`
	Key      string   `json:"key"`
	SizeKiB  int64    `json:"sizeKiB"`
	StagedAt string   `json:"stagedAt"`
	State    string   `json:"state"`
	UsedBy   []string `json:"usedBy,omitempty"`
}

func dirReport(v staging.Verdict) stagingDirReport {
	r := stagingDirReport{Providers: v.Directory, Items: []stagingItemReport{}}
	for i, s := range v.States {
		r.States = append(r.States, string(s))
		if v.Why[i] != "" {
			r.Why = append(r.Why, v.Why[i])
		}
	}
	for _, iv := range v.Items {
		r.Items = append(r.Items, stagingItemReport{Kind: string(iv.Item.Kind), Key: iv.Item.Key, SizeKiB: iv.Item.SizeKiB,
			StagedAt: iv.Item.StagedAt.UTC().Format(time.RFC3339), State: string(iv.State), UsedBy: iv.UsedBy})
		if iv.Item.SizeKiB > 0 {
			r.TotalKiB += iv.Item.SizeKiB
			if iv.State == staging.ItemPrunable {
				r.PrunableKiB += iv.Item.SizeKiB
			}
		}
	}
	return r
}

// runStaging reads, decides, prints and returns the exit code; a prune without --confirm keeps a plan.
func runStaging(ctx context.Context, in stagingInput, asJSON bool, stdout, stderr io.Writer) int {
	knownMu.Lock()
	knownPaths, knownLogins = nil, nil
	knownMu.Unlock()
	for _, s := range in.Stacks {
		knowPath(s.StateDir)
	}
	stacks := readStacks(ctx, in)
	provs := resolveProviders(ctx, in, stacks)
	defer func() { closeProviders(provs) }() // provs may be replaced by a confirm's re-resolution
	rep := &stagingReport{SchemaVersion: 1, Directories: []stagingDirReport{}}
	refused := false
	for _, st := range stacks {
		if st.Err != nil {
			rep.StacksNotRead = append(rep.StacksNotRead, fmt.Sprintf("stack %s: %v", st.Name, st.Err))
			refused = true
		}
	}
	for _, p := range provs {
		if !p.managed && p.dir == "" {
			rep.Unresolved = append(rep.Unresolved, p.readErr.Error())
			refused = true
		}
	}
	if in.Provider != "" && !providerGiven(provs, in.Provider) {
		if len(rep.StacksNotRead) > 0 {
			printStaging(stdout, rep, asJSON, in.Prune)
			return exitStopped // a stack not read may have it
		}
		fmt.Fprintf(stderr, "hpcburst staging: no given stack has a cluster Provider %q\n", in.Provider)
		return exitUsage
	}
	dirs := directoriesOf(in, stacks, provs)
	if in.Prune && in.Confirm != "" {
		return confirmPrune(ctx, in, stacks, &provs, rep, refused, asJSON, stdout, stderr)
	}
	var planItems []staging.PlanItem
	for _, d := range dirs {
		sd, _ := directoryRead(ctx, stacks, provs, d, false)
		v := staging.Classify(stacks, sd)
		rep.Directories = append(rep.Directories, dirReport(v))
		if !v.Prunable() {
			if !in.Prune && onlyFastPath(v) {
				continue // list: beside warm capacity is not a part unknown
			}
			refused = true
			continue
		}
		for _, iv := range v.Items {
			if iv.State == staging.ItemPrunable {
				planItems = append(planItems, staging.PlanItem{Directory: d.key, Item: iv.Item})
			}
		}
	}
	if in.Prune && len(planItems) > 0 {
		p, err := staging.NewPlan(stateDirs(in), providerNames(stacks, provs), planItems)
		if err == nil {
			err = staging.Save(in.Stacks[0].StateDir, p)
		}
		if err != nil {
			fmt.Fprintf(stderr, "hpcburst staging: keep the plan: %s\n", withoutPaths(err.Error()))
			return exitFail
		}
		rep.PlanID = p.ID
	}
	printStaging(stdout, rep, asJSON, in.Prune)
	if refused {
		return exitStopped
	}
	return exitOK
}

func onlyFastPath(v staging.Verdict) bool {
	for _, s := range v.States {
		if s != staging.StateFastPath {
			return false
		}
	}
	return true
}

func providerGiven(provs []*stagingProvider, name string) bool {
	for _, p := range provs {
		if p.name == name && !p.managed {
			return true
		}
	}
	return false
}

func stateDirs(in stagingInput) []string {
	var out []string
	for _, s := range in.Stacks {
		out = append(out, s.StateDir)
	}
	return out
}

func providerNames(stacks []staging.Stack, provs []*stagingProvider) []string {
	var out []string
	for _, p := range provs {
		if !p.managed {
			out = append(out, providerRef(stacks, p))
		}
	}
	return out
}

// confirmPrune removes the kept plan's items: leftover Allocation directories first, each item after a re-read of
// every given stack's API, its Providers (a Provider added or changed since is resolved again), of alloc/ and of the
// queue, and only when it is still prunable; each removal under the agent's lock, on the plan's copy. Each item done
// is recorded; an item now in use is done for this plan, which never removes it later; a completed plan is consumed.
func confirmPrune(ctx context.Context, in stagingInput, stacks []staging.Stack, provsp *[]*stagingProvider,
	rep *stagingReport, refused, asJSON bool, stdout, stderr io.Writer) int {
	p, err := staging.Load(in.Stacks[0].StateDir, in.Confirm)
	if err != nil {
		fmt.Fprintf(stderr, "hpcburst staging prune: --confirm %s: %s\n", in.Confirm, withoutPaths(err.Error()))
		return exitUsage
	}
	if !p.Matches(stateDirs(in), providerNames(stacks, *provsp)) {
		if len(rep.StacksNotRead) > 0 {
			printStaging(stdout, rep, asJSON, true)
			return exitStopped // a stack not read: its Providers can't be compared
		}
		fmt.Fprintf(stderr, "hpcburst staging prune: plan %s was made for other state directories or Providers\n", in.Confirm)
		return exitUsage
	}
	order := make([]int, len(p.Items))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(a, b int) bool {
		return p.Items[order[a]].Item.Kind == provider.StagedAllocation && p.Items[order[b]].Item.Kind != provider.StagedAllocation
	})
	failed, stopped := false, refused
	stoppedDir := map[string]bool{}
	for _, i := range order {
		pi := &p.Items[i]
		if pi.Done || stoppedDir[pi.Directory] {
			continue
		}
		// The re-read before each item: every stack's API, every Provider resolved afresh (a Provider added, changed
		// or removed since is seen), alloc/ and the queue.
		fresh := readStacks(ctx, in)
		closeProviders(*provsp)
		*provsp = resolveProviders(ctx, in, fresh)
		provs := *provsp
		for _, sp := range provs {
			if !sp.managed && sp.dir == "" {
				stopped = true // a Provider not resolved now: its own login's directories are refused below
				rep.Unresolved = appendOnce(rep.Unresolved, sp.readErr.Error())
			}
		}
		var d *stagingDirectory
		for _, x := range directoriesOf(stagingInput{}, fresh, provs) {
			if x.key == pi.Directory {
				d = x
			}
		}
		if d == nil {
			rep.Skipped = append(rep.Skipped, pi.Item.Key+": its directory wasn't resolved now")
			stopped, stoppedDir[pi.Directory] = true, true
			continue
		}
		sd, _ := directoryRead(ctx, fresh, provs, d, true)
		sd.Items = append(sd.Items, pi.Item)
		v := staging.Classify(fresh, sd)
		if !v.Prunable() {
			rep.Skipped = append(rep.Skipped, fmt.Sprintf("%s: the directory is %s now (%s)", pi.Item.Key, joinStates(v.States), strings.Join(v.Why, "; ")))
			stopped, stoppedDir[pi.Directory] = true, true
			continue
		}
		if st := v.Items[len(v.Items)-1]; st.State != staging.ItemPrunable {
			pi.Done = true // in use now: this plan never removes it, a later one decides again
			rep.Skipped = append(rep.Skipped, fmt.Sprintf("%s: %s now (%s)", pi.Item.Key, st.State, strings.Join(st.UsedBy, "; ")))
		} else {
			err := d.providers[0].batch.RemoveStaged(ctx, pi.Item)
			switch {
			case err == nil:
				pi.Done = true
				rep.Removed = append(rep.Removed, pi.Item.Key)
			case errors.Is(err, provider.ErrStagedChanged):
				pi.Done = true // the plan's copy is gone or another: nothing of the plan's is left to remove
				rep.Skipped = append(rep.Skipped, pi.Item.Key+": "+withoutPaths(err.Error()))
			case errors.Is(err, provider.ErrStagedLocked):
				rep.Skipped = append(rep.Skipped, pi.Item.Key+": an agent holds its lock (staging it now)")
				stopped = true
			case errors.Is(err, provider.ErrStagedNoLock):
				rep.Skipped = append(rep.Skipped, pi.Item.Key+": the directory has no flock support, so the agent stages there without a lock: refused")
				stopped, stoppedDir[pi.Directory] = true, true
			default:
				rep.Failed = append(rep.Failed, pi.Item.Key+": "+withoutPaths(err.Error()))
				failed = true
			}
		}
		if err := staging.Save(in.Stacks[0].StateDir, p); err != nil {
			fmt.Fprintf(stderr, "hpcburst staging prune: record the plan's progress: %s\n", withoutPaths(err.Error()))
			failed = true
		}
	}
	if p.Complete() {
		if err := staging.Consume(in.Stacks[0].StateDir, p.ID); err != nil {
			fmt.Fprintf(stderr, "hpcburst staging prune: consume the plan: %s\n", withoutPaths(err.Error()))
		}
	} else {
		rep.PlanID = p.ID
	}
	printStaging(stdout, rep, asJSON, true)
	switch {
	case failed:
		return exitFail
	case stopped:
		return exitStopped
	}
	return exitOK
}

// closeProviders closes the Providers' connections.
func closeProviders(provs []*stagingProvider) {
	for _, p := range provs {
		if p.closer != nil {
			_ = p.closer.Close()
			p.closer = nil
		}
	}
}

func appendOnce(list []string, s string) []string {
	for _, x := range list {
		if x == s {
			return list
		}
	}
	return append(list, s)
}

// absPath is an absolute path in an error's text, which the report never prints (HBEP-11, What is staged, Output):
// from a slash after the line's start, a space, a quote, a parenthesis or an equals sign, to the next space or quote.
var absPath = regexp.MustCompile(`(^|[\s'"(=])/[^\s'"]+`)

// knownPaths are the paths a run knows (the state directories, the Providers' credentials files and resolved staging
// directories), replaced whole first, so a path with a space in it goes too. knownLogins are the logins' user names
// and host names, replaced as whole words: an ssh error can carry "user@host:port" or "connect to host <host>", and
// an operator may post the output.
var (
	knownMu     sync.Mutex
	knownPaths  []string
	knownLogins []*regexp.Regexp
)

// ipAddress is an IPv4 address, or an IPv6 one in brackets, as a dial error prints them ("dial tcp 192.0.2.1:22").
// A bare IPv6 address isn't matched: its form is also a clock time's.
var ipAddress = regexp.MustCompile(`\b(?:[0-9]{1,3}\.){3}[0-9]{1,3}\b|\[[0-9A-Fa-f:.]*:[0-9A-Fa-f:.]*\]`)

// knowLogin records a login's user and host names for withoutPaths.
func knowLogin(c slurm.SSHConfig) {
	knownMu.Lock()
	defer knownMu.Unlock()
	for _, w := range []string{c.User, c.HostName} {
		if w != "" {
			knownLogins = append(knownLogins, regexp.MustCompile(`(?i)(^|[^A-Za-z0-9._-])`+regexp.QuoteMeta(w)+`($|[^A-Za-z0-9_-])`))
		}
	}
}

func knowPath(p string) {
	if p == "" {
		return
	}
	knownMu.Lock()
	defer knownMu.Unlock()
	knownPaths = append(knownPaths, p)
	sort.Slice(knownPaths, func(i, j int) bool { return len(knownPaths[i]) > len(knownPaths[j]) })
}

// withoutPaths is an error's text with every known path, then every other absolute path, replaced by <path>, and
// every known login's user and host names and any IP address by <login>.
func withoutPaths(s string) string {
	knownMu.Lock()
	for _, p := range knownPaths {
		s = strings.ReplaceAll(s, p, "<path>")
	}
	for _, re := range knownLogins {
		for re.MatchString(s) { // each match keeps its neighbours; repeat for adjacent ones
			s = re.ReplaceAllString(s, "${1}<login>${2}")
		}
	}
	knownMu.Unlock()
	s = absPath.ReplaceAllString(s, "${1}<path>")
	return ipAddress.ReplaceAllString(s, "<login>")
}

func joinStates(ss []staging.State) string {
	var out []string
	for _, s := range ss {
		out = append(out, string(s))
	}
	return strings.Join(out, ", ")
}

func printStaging(w io.Writer, rep *stagingReport, asJSON, prune bool) {
	if asJSON {
		emitJSON(w, rep)
		return
	}
	for _, s := range rep.StacksNotRead {
		fmt.Fprintf(w, "stack not read: %s\n", s)
	}
	for _, u := range rep.Unresolved {
		fmt.Fprintf(w, "not resolved: %s\n", u)
	}
	for _, d := range rep.Directories {
		fmt.Fprintf(w, "directory of %s: %s\n", d.Providers, strings.Join(d.States, ", "))
		for _, why := range d.Why {
			fmt.Fprintf(w, "  why: %s\n", why)
		}
		for _, it := range d.Items {
			line := fmt.Sprintf("  %-12s %-9s %s  staged %s  %s", it.Kind, kib(it.SizeKiB), it.Key, it.StagedAt, it.State)
			if len(it.UsedBy) > 0 {
				line += ": " + strings.Join(it.UsedBy, "; ")
			}
			fmt.Fprintln(w, line)
		}
		fmt.Fprintf(w, "  total %s, prunable %s\n", kib(d.TotalKiB), kib(d.PrunableKiB))
	}
	for _, r := range rep.Removed {
		fmt.Fprintf(w, "removed: %s\n", r)
	}
	for _, s := range rep.Skipped {
		fmt.Fprintf(w, "skipped: %s\n", s)
	}
	for _, f := range rep.Failed {
		fmt.Fprintf(w, "failed: %s\n", f)
	}
	if prune && rep.PlanID != "" {
		fmt.Fprintf(w, "plan %s: confirm with hpcburst staging prune --confirm %s (take your human's go first)\n", rep.PlanID, rep.PlanID)
	}
}

func kib(n int64) string {
	switch {
	case n < 0:
		return "?"
	case n >= 1024*1024:
		return fmt.Sprintf("%.1fG", float64(n)/(1024*1024))
	case n >= 1024:
		return fmt.Sprintf("%.1fM", float64(n)/1024)
	}
	return fmt.Sprintf("%dK", n)
}
