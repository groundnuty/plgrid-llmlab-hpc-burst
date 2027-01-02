package quickstart

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/front"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
)

// root is the repository root, relative to this package.
const root = "../.."

func readRepoFile(t *testing.T, rel string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(root, rel))
	if err != nil {
		t.Fatalf("read %s: %v", rel, err)
	}
	return string(b)
}

// block is one fenced code block of the quickstart.
type block struct {
	lang string // the fence's info string
	text string
}

var fence = regexp.MustCompile("(?ms)^```([a-z-]*)\n(.*?)^```$")

// blocks returns the fenced code blocks of docs/quickstart.md. A document with none fails: a
// changed fence style must not leave every check below with nothing to read.
func blocks(t *testing.T) []block {
	t.Helper()
	var out []block
	for _, m := range fence.FindAllStringSubmatch(readRepoFile(t, "docs/quickstart.md"), -1) {
		out = append(out, block{lang: m[1], text: m[2]})
	}
	if len(out) == 0 {
		t.Fatal("docs/quickstart.md has no fenced code block")
	}
	return out
}

// only returns the one block that satisfies match, and fails when there are none or several.
func only(t *testing.T, what string, match func(block) bool) block {
	t.Helper()
	var found []block
	for _, b := range blocks(t) {
		if match(b) {
			found = append(found, b)
		}
	}
	if len(found) != 1 {
		t.Fatalf("want exactly one %s in docs/quickstart.md, found %d", what, len(found))
	}
	return found[0]
}

// fill replaces the quickstart's placeholders with values of the right shape, since a placeholder
// is a user's job to replace and not a value any reader accepts.
func fill(s string) string {
	return strings.NewReplacer(
		"<login-node>", "login.example",
		"<front-host>", "front.example",
		"<user>", "exampleuser",
		"<llmlab-key>", strings.Repeat("k", 32),
		"<llmlab-gateway>", "gateway.example",
		"<hpcburst-version>", "v0.1.0-alpha.6",
	).Replace(s)
}

func privateFile(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "creds")
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// A batch Provider's credentials file, as the quickstart shows it, is accepted by the parser the
// Slurm provider uses (HBEP-4, Provider settings).
func TestSSHCredentialsSampleParses(t *testing.T) {
	b := only(t, "ssh-config block", func(b block) bool { return b.lang == "ssh-config" })
	c, err := slurm.ParseSSHConfig([]byte(fill(b.text)), "/home/exampleuser")
	if err != nil {
		t.Fatalf("the sample is refused: %v", err)
	}
	if c.HostName != "login.example" || c.User != "exampleuser" || c.IdentityFile == "" {
		t.Errorf("the sample parsed to %+v, want its HostName, User and IdentityFile", c)
	}
}

// The LLMLab Provider's credentials file, as the quickstart shows it, is accepted by the reader the
// managed Provider and the front share, from a file of mode 600.
func TestManagedCredentialsSampleParses(t *testing.T) {
	b := only(t, "json block", func(b block) bool { return b.lang == "json" })
	c, err := provider.ReadManagedCredentials(privateFile(t, fill(b.text)))
	if err != nil {
		t.Fatalf("the sample is refused: %v", err)
	}
	if !strings.HasSuffix(c.BaseURL, "/v1") {
		t.Errorf("the sample's baseURL is %q, want one that ends in /v1", c.BaseURL)
	}
}

// The shell snippets that create the front's files really produce files the front accepts, in the
// mode it demands, with the real hpcburst keys issue: front.json, then the keys file and the key,
// then the header file. They run in a home of their own, and the key never leaves it, nor is printed.
func TestFrontFileSnippetsProduceWhatTheFrontReads(t *testing.T) {
	// A short home: the state directory under it must stay below the launcher's length limit.
	_, home := testDirs(t)
	// STATE comes from the guide's own lines, under a home without XDG variables, so the snippets run
	// with the directory the guide defines and not one this test chose.
	out := runFrontSnippets(t, home, "")
	dir := filepath.Join(home, ".config", "hpcburst")

	ck, err := front.ReadClientKeys(filepath.Join(dir, "client-keys.json"))
	if err != nil {
		t.Fatalf("the front refuses client-keys.json: %v", err)
	}
	secret, err := os.ReadFile(filepath.Join(dir, "client.key"))
	if err != nil {
		t.Fatal(err)
	}
	if id, ok := ck.Match(strings.TrimSpace(string(secret))); !ok || id != "me" {
		t.Errorf("the generated key does not match its entry: id %q, found %v", id, ok)
	}
	if strings.Contains(out, strings.TrimSpace(string(secret))) {
		t.Error("the snippets printed the key")
	}
	hdr, err := os.ReadFile(filepath.Join(dir, "client.hdr"))
	if err != nil {
		t.Fatal(err)
	}
	if want := "Authorization: Bearer " + strings.TrimSpace(string(secret)); strings.TrimSpace(string(hdr)) != want {
		t.Errorf("client.hdr is not a Bearer header of the generated key")
	}
	for _, f := range []string{"client.key", "client-keys.json", "client.hdr"} {
		if fi, err := os.Stat(filepath.Join(dir, f)); err != nil || fi.Mode().Perm() != 0o600 {
			t.Errorf("%s: want mode 600, got %v (%v)", f, fi, err)
		}
	}
	if _, err := front.LoadConfig(filepath.Join(dir, "front.json")); err != nil {
		t.Errorf("the front refuses front.json: %v", err)
	}
}

// runFrontSnippets runs step 3's snippets for the front in home: the block that writes front.json,
// the block with hpcburst keys issue, run by the built binary as bin/hpcburst, and the block that
// writes the header file. With state empty, STATE is the guide's own. The keys block must exit 3,
// as the page says: no front runs yet. It returns what the snippets printed.
func runFrontSnippets(t *testing.T, home, state string) string {
	t.Helper()
	cfgBlock := only(t, "block that writes front.json", func(b block) bool { return strings.Contains(b.text, "front.json") && strings.Contains(b.text, "cat >") })
	keys := only(t, "block that issues the client key", func(b block) bool { return strings.Contains(b.text, "keys issue") })
	hdr := only(t, "block that writes the header file", func(b block) bool { return strings.Contains(b.text, "> ~/.config/hpcburst/client.hdr") })
	work := t.TempDir()
	if err := os.Mkdir(filepath.Join(work, "bin"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(hpcburst(t), filepath.Join(work, "bin", "hpcburst")); err != nil {
		t.Fatal(err)
	}
	pre := "set -eu\n" + dirsBlock(t).text + "\n"
	env := []string{"HOME=" + home, "PATH=" + os.Getenv("PATH")}
	if state != "" {
		pre += "STATE=" + state + "\n"
	}
	sh := func(what, script string) (string, int) {
		t.Helper()
		cmd := exec.Command("bash", "-c", pre+script)
		cmd.Dir, cmd.Env = work, env
		out, err := cmd.CombinedOutput()
		var ee *exec.ExitError
		switch {
		case err == nil:
			return string(out), 0
		case errors.As(err, &ee):
			return string(out), ee.ExitCode()
		}
		t.Fatalf("%s: %v", what, err)
		return "", -1
	}
	var all strings.Builder
	if out, code := sh("front.json", "install -d -m 700 \"$STATE\" ~/.config/hpcburst\n"+cfgBlock.text); code != 0 {
		t.Fatalf("the front.json snippet fails (exit %d):\n%s", code, out)
	}
	out, code := sh("keys issue", keys.text)
	all.WriteString(out)
	if code != 3 || !strings.Contains(out, "takes effect at the front's next start") {
		t.Fatalf("hpcburst keys issue exits %d, want 3 with no front running, as the page says:\n%s", code, out)
	}
	out, code = sh("client.hdr", hdr.text)
	all.WriteString(out)
	if code != 0 {
		t.Fatalf("the header file's snippet fails (exit %d):\n%s", code, out)
	}
	return all.String()
}

// Every path the quickstart links or names exists, so a rename in the repository shows here.
func TestNamedPathsExist(t *testing.T) {
	doc := readRepoFile(t, "docs/quickstart.md")
	link := regexp.MustCompile(`\]\(([^)#]+)(#[^)]*)?\)`)
	n := 0
	for _, m := range link.FindAllStringSubmatch(doc, -1) {
		if strings.Contains(m[1], "://") {
			continue
		}
		n++
		if _, err := os.Stat(filepath.Join(root, "docs", m[1])); err != nil {
			t.Errorf("link %q: %v", m[1], err)
		}
	}
	// Paths in code: scripts, manifests, profiles, commands and the CRD directory.
	code := regexp.MustCompile("(?:hack/[a-z0-9-]+\\.sh|examples/[a-z0-9-]+\\.yaml|profiles/[a-z0-9-]+\\.yaml|config/crd|\\./cmd/[a-z-]+)")
	for _, p := range code.FindAllString(doc, -1) {
		n++
		if _, err := os.Stat(filepath.Join(root, strings.TrimPrefix(p, "./"))); err != nil {
			t.Errorf("path %q: %v", p, err)
		}
	}
	if n == 0 {
		t.Fatal("found no link or path to check in docs/quickstart.md")
	}
}

// Every file in examples/ appears in the quickstart, so a new example is not left undocumented.
func TestEveryExampleIsMentioned(t *testing.T) {
	doc := readRepoFile(t, "docs/quickstart.md")
	files, err := filepath.Glob(filepath.Join(root, "examples", "*"))
	if err != nil || len(files) == 0 {
		t.Fatalf("examples/ lists no file (%v)", err)
	}
	for _, f := range files {
		if !strings.Contains(doc, "`"+filepath.Base(f)+"`") {
			t.Errorf("examples/%s is not named in docs/quickstart.md", filepath.Base(f))
		}
	}
}

// The quickstart says which QOS the Helios example asks for, so a change to the example, or to the
// sentence, shows here. The value is read from the example, not written in this test.
func TestQuickstartNamesTheQOSOfTheHeliosExample(t *testing.T) {
	var prov struct {
		Spec struct {
			QOS string `json:"qos"`
		} `json:"spec"`
	}
	if err := yaml.Unmarshal([]byte(readRepoFile(t, "examples/provider-helios-gh200.yaml")), &prov); err != nil {
		t.Fatal(err)
	}
	if prov.Spec.QOS == "" {
		t.Fatal("examples/provider-helios-gh200.yaml sets no spec.qos, and the quickstart says the Helios example asks for a QOS")
	}
	if want := "`qos: " + prov.Spec.QOS + "`"; !strings.Contains(readRepoFile(t, "docs/quickstart.md"), want) {
		t.Errorf("docs/quickstart.md does not name %s, the QOS the Helios example asks for", want)
	}
}
