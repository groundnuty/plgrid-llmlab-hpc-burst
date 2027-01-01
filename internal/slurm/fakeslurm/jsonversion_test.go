package fakeslurm

// New. --json bare and as --json=<v> (HBEP-4, The Slurm dialect; amended 2027-01-01). The facts are team-lead's
// read-only check of 1 Jan 2027: Slurm 23.11 (Athena, Sano) answers --json=v0.0.40 with data_parser "v0.0.40", without
// the "data_parser/" prefix; Slurm 26.05 (Helios) answers --json=v0.0.42 with "data_parser/v0.0.42"; a bare --json
// answers with the prefix on both, in the Slurm's default version, v0.0.45 on 26.05. Every expected value is written
// out by hand.

import (
	"strings"
	"testing"
)

func dataParserOf(t *testing.T, doc map[string]any) any {
	t.Helper()
	m, _ := doc["meta"].(map[string]any)
	p, _ := m["plugin"].(map[string]any)
	return p["data_parser"]
}

// A bare --json answers in data_parser v0.0.45, newer than both versions the plugin reads, whatever the platform's
// own version and named form: a read that drops the profile's version is then refused, as on Helios.
func TestBareJSONAnswersANewerVersion(t *testing.T) {
	for _, cfg := range []Config{
		{DataParser: "v0.0.40"}, {DataParser: "v0.0.40", NamedWithoutPrefix: true},
		{DataParser: "v0.0.42"}, {DataParser: "v0.0.42", NamedWithoutPrefix: true},
	} {
		r := newRig(t, cfg)
		id := r.sbatch("--job-name=bare --partition=p1")
		for _, line := range []string{"squeue --me --json", "squeue --me --json --jobs=" + itoa(id), "squeue --json --states=PENDING --partition=p1", "sacct --json -X -D -j " + itoa(id)} {
			if got := dataParserOf(t, decode(t, r.must(line))); got != "data_parser/v0.0.45" {
				t.Errorf("%+v, %q: data_parser %v, want data_parser/v0.0.45", cfg, line, got)
			}
		}
	}
}

// --json=<v> answers in v: with the prefix by default, as Slurm 26.05 names it, and without it when NamedWithoutPrefix
// is set, as Slurm 23.11 names it. squeue and sacct alike.
func TestNamedJSONAnswersInTheNamedForm(t *testing.T) {
	for _, c := range []struct {
		cfg  Config
		v    string
		want string
	}{
		{Config{DataParser: "v0.0.40"}, "v0.0.40", "data_parser/v0.0.40"},
		{Config{DataParser: "v0.0.40", NamedWithoutPrefix: true}, "v0.0.40", "v0.0.40"},
		{Config{DataParser: "v0.0.42"}, "v0.0.42", "data_parser/v0.0.42"},
		{Config{DataParser: "v0.0.42", NamedWithoutPrefix: true}, "v0.0.42", "v0.0.42"},
	} {
		r := newRig(t, c.cfg)
		id := r.sbatch("--job-name=named --partition=p1")
		for _, line := range []string{
			"squeue --me --json=" + c.v, "squeue --me --json=" + c.v + " --jobs=" + itoa(id),
			"squeue --json=" + c.v + " --states=PENDING --partition=p1", "sacct --json=" + c.v + " -X -D -j " + itoa(id),
		} {
			doc := decode(t, r.must(line))
			if got := dataParserOf(t, doc); got != c.want {
				t.Errorf("%+v, %q: data_parser %v, want %s", c.cfg, line, got, c.want)
			}
			if js := jobsOf(t, doc); len(js) != 1 || js[0]["job_id"] != float64(id) {
				t.Errorf("%+v, %q: jobs %v, want job %d alone", c.cfg, line, js, id)
			}
		}
	}
}

// A named version other than the platform's is refused with exit 1: the fake answers in its own shape only. So is an
// empty one, and a version given as the next word instead of after "=".
func TestNamedJSONOfAnotherVersionIsRefused(t *testing.T) {
	r := newRig(t, Config{DataParser: "v0.0.40"})
	for _, line := range []string{
		"squeue --me --json=v0.0.42", "squeue --me --json=v0.0.45", "squeue --me --json=", "squeue --me --json=data_parser/v0.0.40",
		"squeue --me --json v0.0.40", "sacct --json=v0.0.42 -X -D", "sacct --json=v0.0.4 -X -D", "sacct --json= -X -D",
	} {
		cmd := strings.Fields(line)[0]
		if out, errOut, code := r.run(line); code != 1 || out != "" || !strings.HasPrefix(errOut, cmd+": error: ") {
			t.Errorf("%q: exit %d stdout %q stderr %q, want exit 1 and a %s error", line, code, out, errOut, cmd)
		}
	}
}

// ReplyDataParser replaces the version whatever --json asked, in the reply's form.
func TestReplyDataParserOverridesEveryForm(t *testing.T) {
	for _, c := range []struct {
		cfg         Config
		line, want  string
		description string
	}{
		{Config{DataParser: "v0.0.42", ReplyDataParser: "v0.0.43"}, "squeue --me --json", "data_parser/v0.0.43", "bare"},
		{Config{DataParser: "v0.0.42", ReplyDataParser: "v0.0.43"}, "squeue --me --json=v0.0.42", "data_parser/v0.0.43", "named, 26.05"},
		{Config{DataParser: "v0.0.40", ReplyDataParser: "data_parser/v0.0.43", NamedWithoutPrefix: true}, "sacct --json=v0.0.40 -X -D", "v0.0.43", "named, 23.11"},
	} {
		r := newRig(t, c.cfg)
		if got := dataParserOf(t, decode(t, r.must(c.line))); got != c.want {
			t.Errorf("%s: %q answered data_parser %v, want %s", c.description, c.line, got, c.want)
		}
	}
}
