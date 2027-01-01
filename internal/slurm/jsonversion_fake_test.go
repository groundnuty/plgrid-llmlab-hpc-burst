package slurm_test

// The JSON version every read names (HBEP-4, The Slurm dialect; amended 2027-01-01), through the real Batch over the
// fake Slurm. Team-lead's read-only check of 1 Jan 2027: Slurm 26.05 answers a bare --json in data_parser v0.0.45, its
// own default, so a read that does not name the profile's version is refused on it; --json=<v> answers in v, named
// without the "data_parser/" prefix by Slurm 23.11 and with it by 26.05. The fake models both forms (Config.
// NamedWithoutPrefix) and answers a bare --json in v0.0.45. Every expected line and version is written out by hand.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm/fakeslurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider/fake"
)

const jsonTag = "hb-example-0123456789ab"

type jsonRig struct {
	plat  *fakeslurm.Platform
	clock *fake.Clock
	batch *slurm.Batch
}

// newJSONRig is a Batch whose profile names version, over a fake configured as cfg, through wrap when it is set. The
// fake holds one running job of the Provider's login, 4242, named jsonTag, in the Provider's partition.
func newJSONRig(t *testing.T, cfg fakeslurm.Config, version string, wrap func(slurm.Runner) slurm.Runner) *jsonRig {
	t.Helper()
	clock := fake.NewClock(fakeStart)
	cfg.Partitions = []fakeslurm.Partition{{Name: fakePart}}
	cfg.FirstJobID = 4242
	plat := fakeslurm.New(clock, cfg)
	sess := plat.Login(fakeslurm.Login{User: "example-user", Env: map[string]string{"HOME": fakeHome, "SCRATCH": fakeScratch}})
	res, err := sess.Run(context.Background(), slurm.Command{Line: "sbatch --parsable --job-name=" + jsonTag + " --partition=" + fakePart + " --gres=gpu:1 '--wrap=true'"})
	if err != nil || res.ExitCode != 0 || strings.TrimSpace(string(res.Stdout)) != "4242" {
		t.Fatalf("sbatch: %v, exit %d, stdout %q, stderr %q; want job 4242", err, res.ExitCode, res.Stdout, res.Stderr)
	}
	if err := plat.Start(4242); err != nil {
		t.Fatal(err)
	}
	var runner slurm.Runner = sess
	if wrap != nil {
		runner = wrap(sess)
	}
	profile := exampleProfile("")
	profile.Spec.JSONDataParser = version
	settings := provider.Settings{Provider: "example", Account: "example-account", Partition: fakePart}
	return &jsonRig{plat: plat, clock: clock, batch: slurm.NewBatch(runner, profile, settings, slurm.Options{Clock: clock, Login: "example-user"})}
}

// jsonCalls are the squeue and sacct lines the fake ran, in order.
func (r *jsonRig) jsonCalls() []string {
	var out []string
	for _, c := range r.plat.Calls() {
		if c.Words[0] == "squeue" || c.Words[0] == "sacct" {
			out = append(out, strings.Join(c.Words, " "))
		}
	}
	return out
}

// jsonReads are the Batch's five reads of JSON, one per line family, each of which must read job 4242.
var jsonReads = []struct {
	name string
	read func(ctx context.Context, r *jsonRig) error
}{
	{"the queue listing", func(ctx context.Context, r *jsonRig) error { return r.batch.Poll(ctx) }},
	{"one job from the queue", func(ctx context.Context, r *jsonRig) error {
		j, listed, err := r.batch.QueueJob(ctx, "4242")
		if err == nil && (!listed || j.ID != "4242") {
			err = fmt.Errorf("job %+v, listed %v; want job 4242 listed", j, listed)
		}
		return err
	}},
	{"the partition's pending queue", func(ctx context.Context, r *jsonRig) error {
		_, err := r.batch.ReadWaiting(ctx)
		return err
	}},
	{"accounting by tag", func(ctx context.Context, r *jsonRig) error {
		jobs, err := r.batch.FindByTag(ctx, jsonTag, r.clock.Now().Add(-time.Hour))
		if err == nil && (len(jobs) != 1 || jobs[0].ID != "4242") {
			err = fmt.Errorf("jobs %+v; want job 4242 alone", jobs)
		}
		return err
	}},
	{"accounting by job", func(ctx context.Context, r *jsonRig) error {
		j, found, err := r.batch.ReadAccounting(ctx, "4242")
		if err == nil && (!found || j.ID != "4242" || j.Source != provider.SourceAccounting) {
			err = fmt.Errorf("job %+v, found %v; want job 4242 from accounting", j, found)
		}
		return err
	}},
}

// Every read names the profile's version, and the reply is read in both forms Slurm names it: without the prefix
// (23.11) and with it (26.05), for both versions the plugin reads. The lines the fake received are the exact lines
// HBEP-4 gives, with --json=<jsonDataParser>.
func TestEveryJSONReadNamesTheProfilesVersion(t *testing.T) {
	lines := map[string][]string{
		"v0.0.40": {
			"squeue --me --json=v0.0.40",
			"squeue --me --json=v0.0.40 --jobs=4242",
			"squeue --json=v0.0.40 --states=PENDING --partition=example-gpu",
			"sacct --json=v0.0.40 -X -D --name=hb-example-0123456789ab -S now-3600 -E now",
			"sacct --json=v0.0.40 -X -D -j 4242",
		},
		"v0.0.42": {
			"squeue --me --json=v0.0.42",
			"squeue --me --json=v0.0.42 --jobs=4242",
			"squeue --json=v0.0.42 --states=PENDING --partition=example-gpu",
			"sacct --json=v0.0.42 -X -D --name=hb-example-0123456789ab -S now-3600 -E now",
			"sacct --json=v0.0.42 -X -D -j 4242",
		},
	}
	for _, c := range []struct {
		name    string
		version string
		bare    bool
	}{
		{"v0.0.40 named without the prefix, as Slurm 23.11 names it", "v0.0.40", true},
		{"v0.0.40 named with the prefix", "v0.0.40", false},
		{"v0.0.42 named with the prefix, as Slurm 26.05 names it", "v0.0.42", false},
		{"v0.0.42 named without the prefix", "v0.0.42", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			r := newJSONRig(t, fakeslurm.Config{DataParser: c.version, NamedWithoutPrefix: c.bare}, c.version, nil)
			for _, rd := range jsonReads {
				if err := rd.read(ctx, r); err != nil {
					t.Errorf("%s: %v", rd.name, err)
				}
			}
			if h := r.batch.Health(); h.DialectMismatch != "" || h.ReadFailures != 0 {
				t.Errorf("health %+v; want no dialect mismatch and no failed read", h)
			}
			got, want := r.jsonCalls(), lines[c.version]
			if strings.Join(got, "\n") != strings.Join(want, "\n") {
				t.Errorf("the fake received\n\t%s\nwant\n\t%s", strings.Join(got, "\n\t"), strings.Join(want, "\n\t"))
			}
		})
	}
}

// dropVersion is a runner between the Batch and the fake that takes the version off the --json of the lines drop
// matches, as a dialect that forgot it would send them.
type dropVersion struct {
	*fakeslurm.Session
	drop func(line string) bool
}

func (d dropVersion) Run(ctx context.Context, cmd slurm.Command) (slurm.Result, error) {
	if d.drop(cmd.Line) {
		cmd.Line = strings.Replace(cmd.Line, "--json=v0.0.42", "--json", 1)
	}
	return d.Session.Run(ctx, cmd)
}

// A read that drops the version gets the fake's bare answer, data_parser v0.0.45, and is refused with
// ErrDialectMismatch, as every read was on Helios's Slurm 26.05 before the fix; the listing, the job's queue read and
// both accounting reads record v0.0.45 in the health. One line family at a time: the others still name the version,
// so the tag lookup's listing is read and its accounting line is the one refused.
func TestAReadThatDropsTheVersionIsRefused(t *testing.T) {
	for i, c := range []struct {
		match func(string) bool
		sent  string
		noted bool
	}{
		{func(l string) bool { return l == "squeue --me --json=v0.0.42" }, "squeue --me --json", true},
		{func(l string) bool { return strings.HasPrefix(l, "squeue --me --json=v0.0.42 --jobs=") }, "squeue --me --json --jobs=4242", true},
		{func(l string) bool { return strings.HasPrefix(l, "squeue --json=v0.0.42 --states=") }, "squeue --json --states=PENDING --partition=example-gpu", false},
		{func(l string) bool { return strings.HasPrefix(l, "sacct --json=v0.0.42 -X -D --name=") }, "sacct --json -X -D --name=hb-example-0123456789ab -S now-3600 -E now", true},
		{func(l string) bool { return strings.HasPrefix(l, "sacct --json=v0.0.42 -X -D -j ") }, "sacct --json -X -D -j 4242", true},
	} {
		rd := jsonReads[i]
		t.Run(rd.name, func(t *testing.T) {
			r := newJSONRig(t, fakeslurm.Config{DataParser: "v0.0.42"}, "v0.0.42", func(s slurm.Runner) slurm.Runner {
				return dropVersion{Session: s.(*fakeslurm.Session), drop: c.match}
			})
			err := rd.read(context.Background(), r)
			if !errors.Is(err, provider.ErrDialectMismatch) {
				t.Errorf("error %v; want ErrDialectMismatch", err)
			}
			calls := r.jsonCalls()
			if len(calls) == 0 || calls[len(calls)-1] != c.sent {
				t.Errorf("the fake received %q; want the last line %q", calls, c.sent)
			}
			want := ""
			if c.noted {
				want = "v0.0.45"
			}
			if got := r.batch.Health().DialectMismatch; got != want {
				t.Errorf("health's DialectMismatch %q; want %q", got, want)
			}
		})
	}
}

// A profile version the plugin does not read is refused before any command: no squeue or sacct line runs, whatever
// the read. The Batch is given such a profile directly, past the validation that refuses it first (ReadProfile).
func TestAVersionThePluginDoesNotReadRunsNoRead(t *testing.T) {
	for _, v := range []string{"", "v0.0.45", "v0.0.4", "data_parser/v0.0.42"} {
		t.Run(fmt.Sprintf("%q", v), func(t *testing.T) {
			r := newJSONRig(t, fakeslurm.Config{DataParser: "v0.0.42"}, v, nil)
			for _, rd := range jsonReads {
				if err := rd.read(context.Background(), r); err == nil {
					t.Errorf("%s succeeded", rd.name)
				}
			}
			if calls := r.jsonCalls(); len(calls) != 0 {
				t.Errorf("the fake received %q; want no squeue or sacct line", calls)
			}
		})
	}
}

// answerAs is a runner between the Batch and the fake that answers the lines match picks with res and err instead of
// running them; every other line reaches the fake.
type answerAs struct {
	*fakeslurm.Session
	match func(line string) bool
	res   slurm.Result
	err   error
}

func (a answerAs) Run(ctx context.Context, cmd slurm.Command) (slurm.Result, error) {
	if a.match(cmd.Line) {
		return a.res, a.err
	}
	return a.Session.Run(ctx, cmd)
}

// A cluster that no longer carries the profile's version fails the read with the tool's own error, not with a reply in
// another version: that is a failed read, not a dialect mismatch, and its message names the --json=<v> asked for and the
// tool's text, so an operator tells it apart from a connection fault (HBEP-4, The Slurm dialect; amended 2027-01-01).
// Nobody has measured what Slurm prints for a version it lacks, so the error lines here are invented, and they do not
// name the version: the version in the message is the Batch's. The listing's message is kept in the health, and a fault
// of the connection is a fixed text there, never the transport's own, which can name a host.
func TestAFailedReadNamesTheVersionAndTheToolsText(t *testing.T) {
	const squeueErr = "squeue: error: the requested data parser plugin is not available\n"
	const sacctErr = "sacct: error: the requested data parser plugin is not available\n"
	refuse := func(stderr string) slurm.Result { return slurm.Result{ExitCode: 1, Stderr: []byte(stderr)} }
	for i, c := range []struct {
		match func(string) bool
		res   slurm.Result
		want  string
	}{
		{func(l string) bool { return l == "squeue --me --json=v0.0.42" }, refuse(squeueErr),
			"squeue --json=v0.0.42: exit 1: squeue: error: the requested data parser plugin is not available"},
		{func(l string) bool { return strings.HasPrefix(l, "squeue --me --json=v0.0.42 --jobs=") }, refuse(squeueErr),
			"squeue --json=v0.0.42: exit 1: squeue: error: the requested data parser plugin is not available"},
		{func(l string) bool { return strings.HasPrefix(l, "squeue --json=v0.0.42 --states=") }, refuse(squeueErr),
			"squeue --json=v0.0.42: exit 1: squeue: error: the requested data parser plugin is not available"},
		{func(l string) bool { return strings.HasPrefix(l, "sacct --json=v0.0.42 -X -D --name=") }, refuse(sacctErr),
			"sacct --json=v0.0.42: exit 1: sacct: error: the requested data parser plugin is not available"},
		{func(l string) bool { return strings.HasPrefix(l, "sacct --json=v0.0.42 -X -D -j ") }, refuse(sacctErr),
			"sacct --json=v0.0.42: exit 1: sacct: error: the requested data parser plugin is not available"},
	} {
		rd := jsonReads[i]
		t.Run(rd.name, func(t *testing.T) {
			r := newJSONRig(t, fakeslurm.Config{DataParser: "v0.0.42"}, "v0.0.42", func(s slurm.Runner) slurm.Runner {
				return answerAs{Session: s.(*fakeslurm.Session), match: c.match, res: c.res}
			})
			err := rd.read(context.Background(), r)
			if err == nil || err.Error() != c.want {
				t.Errorf("error %v; want %q", err, c.want)
			}
			if errors.Is(err, provider.ErrDialectMismatch) {
				t.Errorf("error %v is a dialect mismatch; want a failed read", err)
			}
			h := r.batch.Health()
			if h.DialectMismatch != "" {
				t.Errorf("health's DialectMismatch %q; want none", h.DialectMismatch)
			}
			wantListing := ""
			if i == 0 {
				wantListing = c.want
			}
			if h.ListingFailed != (i == 0) || h.ListingError != wantListing {
				t.Errorf("health ListingFailed %v, ListingError %q; want %v, %q", h.ListingFailed, h.ListingError, i == 0, wantListing)
			}
		})
	}

	t.Run("a connection fault, then a good listing", func(t *testing.T) {
		var down atomic.Bool
		down.Store(true)
		r := newJSONRig(t, fakeslurm.Config{DataParser: "v0.0.42"}, "v0.0.42", func(s slurm.Runner) slurm.Runner {
			return answerAs{Session: s.(*fakeslurm.Session), match: func(l string) bool { return down.Load() && l == "squeue --me --json=v0.0.42" },
				err: fmt.Errorf("%w: ssh: connect to host login01.example.org port 22: Connection refused", slurm.ErrTransport)}
		})
		if err := r.batch.Poll(context.Background()); !errors.Is(err, slurm.ErrTransport) {
			t.Fatalf("Poll = %v; want the transport error", err)
		}
		const want = "squeue --json=v0.0.42: no answer from the login node (the connection failed or the command timed out)"
		if h := r.batch.Health(); !h.ListingFailed || h.ListingError != want {
			t.Errorf("health ListingFailed %v, ListingError %q; want true, %q", h.ListingFailed, h.ListingError, want)
		}
		down.Store(false)
		if err := r.batch.Poll(context.Background()); err != nil {
			t.Fatal(err)
		}
		if h := r.batch.Health(); h.ListingFailed || h.ListingError != "" {
			t.Errorf("after a good listing: ListingFailed %v, ListingError %q; want false and none", h.ListingFailed, h.ListingError)
		}
	})
}
