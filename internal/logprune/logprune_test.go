package logprune

// HBEP-11's "Log rotation and prune" test plan, its prune row (beta; #834; amended 2026-12-29): each refusal,
// every exit code, --audit's rules, --audit --json and --json alone. Every name in a fixture is typed here,
// never made by internal/launcher's naming, and every expectation is the set of files left on disk, which
// the test lists itself.

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher"
)

// now is the runs' clock; with --older-than 720h the cutoff is 2026-11-29T12:00:00Z.
var (
	now    = time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	old    = time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC) // a modification time older than D
	recent = time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
)

// stack is a state directory with a logs/ directory.
func stack(t *testing.T) (state, logs string) {
	t.Helper()
	state = t.TempDir()
	logs = filepath.Join(state, "logs")
	if err := os.MkdirAll(logs, 0o700); err != nil {
		t.Fatal(err)
	}
	return state, logs
}

// file writes b at path and sets its modification time.
func file(t *testing.T, path string, b []byte, mtime time.Time) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, mtime, mtime); err != nil {
		t.Fatal(err)
	}
}

// oldLink makes a symbolic link at path to target, the link's own modification time older than D, so
// that only its being a link keeps it.
func oldLink(t *testing.T, target, path string) {
	t.Helper()
	if err := os.Symlink(target, path); err != nil {
		t.Fatal(err)
	}
	ts := []unix.Timespec{unix.NsecToTimespec(old.UnixNano()), unix.NsecToTimespec(old.UnixNano())}
	if err := unix.UtimesNanoAt(unix.AT_FDCWD, path, ts, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Lstat(path); err != nil || !fi.ModTime().Equal(old) {
		t.Fatalf("the link's time: %v, %v", fi, err)
	}
}

// left lists every name under dir, recursively, relative to it, sorted; a directory ends in "/".
func left(t *testing.T, dir string) []string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if p == dir {
			return nil
		}
		rel, _ := filepath.Rel(dir, p)
		if d.IsDir() {
			rel += "/"
		}
		out = append(out, rel)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(out)
	return out
}

func run(t *testing.T, in Input) (code int, stdout, stderr string) {
	t.Helper()
	var o, e bytes.Buffer
	code = Run(context.Background(), in, &o, &e)
	return code, o.String(), e.String()
}

// TestParseAge: a Go duration or a whole number of days, at least 1 h.
func TestParseAge(t *testing.T) {
	for s, want := range map[string]time.Duration{"720h": 720 * time.Hour, "30d": 720 * time.Hour, "1h": time.Hour, "1d": 24 * time.Hour, "90m": 90 * time.Minute} {
		if got, err := ParseAge(s); err != nil || got != want {
			t.Errorf("ParseAge(%q) = %s, %v; want %s", s, got, err, want)
		}
	}
	for _, s := range []string{"", "59m", "0d", "0h", "-1d", "+3d", "1.5d", "d", "30days", "abc", "-720h", "3600"} {
		if got, err := ParseAge(s); err == nil {
			t.Errorf("ParseAge(%q) = %s, want an error", s, got)
		}
	}
}

// TestPruneRemovesOnlyRotatedLogsOlderThanD: the rotated process logs and frp's earlier dated logs whose
// name's time and modification time are both older than D are removed, and nothing else: not a live log,
// a temporary file, an audit file, a symbolic link of a rotated name (nor what it points at), a name not
// of a rotated form, a file whose modification time or name's time is inside D, a directory of a rotated
// name, or a rotated name outside <state>/logs/ (beside it, or below it). frp's dated names are the host's
// local time: in a zone 14 h east of UTC, frps.20261129-200000.log is 06:00 UTC, older than the cutoff,
// where a UTC reading (20:00) would keep it. The output names each file removed and the bytes freed.
func TestPruneRemovesOnlyRotatedLogsOlderThanD(t *testing.T) {
	state, logs := stack(t)
	removed := map[string]int{
		"k3s.log.20261101T000000Z.gz":          11,
		"controller.log.20261101T000000Z-2.gz": 12,
		"frps-bulk.log.20261128T235959Z.gz":    13,
		"frps.20261101-000000.log":             14,
		"frps.20261129-200000.log":             15, // the host's local time, +14
		"frps-bulk.20261020-120000.log":        16,
	}
	for n, size := range removed {
		file(t, filepath.Join(logs, n), bytes.Repeat([]byte("r"), size), old)
	}
	kept := []string{
		// live logs
		"k3s.log", "frps.log", "supervisor.log",
		// a rotation's temporary file
		"k3s.log.20261101T000000Z.gz.tmp",
		// audit files
		"audit.log", "audit-2026-11-01T00-00-00.000.log.gz", "audit-2026-11-01T00-00-00.000.log",
		// no rotated form
		"k3s.log.old.gz", "k3s.log.20261101T000000Z-1.gz", "k3s.log.20261101T000000Z", "notes.log.20261101T000000Z.gz",
		"frps.20261101.log", "frpc.20261101-000000.log", "k3s.20261101-000000.log", "audit.log.20261101T000000Z.gz",
		// its name's time is inside D
		"eventlog.log.20261201T000000Z.gz",
	}
	for _, n := range kept {
		file(t, filepath.Join(logs, n), []byte("k"), old)
	}
	file(t, filepath.Join(logs, "supervisor.log.20261101T000000Z.gz"), []byte("k"), recent) // modification time inside D
	file(t, filepath.Join(state, "k3s.log.20261101T000000Z.gz"), []byte("k"), old)          // beside logs/
	file(t, filepath.Join(logs, "sub", "k3s.log.20261101T000000Z.gz"), []byte("k"), old)    // below logs/
	if err := os.Mkdir(filepath.Join(logs, "relaykeeper.log.20261101T000000Z.gz"), 0o700); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "elsewhere")
	file(t, target, []byte("not the log directory's"), old)
	oldLink(t, target, filepath.Join(logs, "front.log.20261101T000000Z.gz"))
	if err := os.Chtimes(filepath.Join(logs, "relaykeeper.log.20261101T000000Z.gz"), old, old); err != nil {
		t.Fatal(err)
	}

	code, out, errOut := run(t, Input{StateDir: state, OlderThan: 720 * time.Hour, Now: now, Location: time.FixedZone("plus14", 14*3600)})
	if code != ExitOK || errOut != "" {
		t.Fatalf("exit %d, stderr %q", code, errOut)
	}
	want := []string{
		"audit-2026-11-01T00-00-00.000.log", "audit-2026-11-01T00-00-00.000.log.gz", "audit.log", "audit.log.20261101T000000Z.gz",
		"eventlog.log.20261201T000000Z.gz", "frpc.20261101-000000.log", "frps.20261101.log", "frps.log",
		"front.log.20261101T000000Z.gz", "k3s.20261101-000000.log", "k3s.log", "k3s.log.20261101T000000Z", "k3s.log.20261101T000000Z-1.gz",
		"k3s.log.20261101T000000Z.gz.tmp", "k3s.log.old.gz", "notes.log.20261101T000000Z.gz", "relaykeeper.log.20261101T000000Z.gz/",
		"sub/", "sub/k3s.log.20261101T000000Z.gz", "supervisor.log", "supervisor.log.20261101T000000Z.gz",
	}
	sort.Strings(want)
	if got := left(t, logs); !slices.Equal(got, want) {
		t.Errorf("left in logs/:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if _, err := os.Stat(filepath.Join(state, "k3s.log.20261101T000000Z.gz")); err != nil {
		t.Errorf("the rotated name beside logs/ was removed: %v", err)
	}
	if b, err := os.ReadFile(target); err != nil || string(b) != "not the log directory's" {
		t.Errorf("the link's target changed: %q, %v", b, err)
	}
	freed := 0
	for n, size := range removed {
		freed += size
		if !strings.Contains(out, fmt.Sprintf("removed %s (%d bytes)\n", n, size)) {
			t.Errorf("the output does not name %s with its %d bytes:\n%s", n, size, out)
		}
	}
	if !strings.Contains(out, fmt.Sprintf("freed %d bytes: 6 removed, 0 failed\n", freed)) {
		t.Errorf("the output does not give the bytes freed:\n%s", out)
	}
}

// TestPruneExitCodes: 0 with nothing to remove (and no logs directory at all), 1 when a removal fails,
// naming it, with the other files still removed, and 2 for an age under 1 h. 3 is --audit's
// (TestAuditPrune).
func TestPruneExitCodes(t *testing.T) {
	state, logs := stack(t)
	if code, out, _ := run(t, Input{StateDir: state, OlderThan: 720 * time.Hour, Now: now}); code != ExitOK || !strings.Contains(out, "nothing to remove") {
		t.Errorf("nothing to remove: exit %d, %q", code, out)
	}
	if code, _, _ := run(t, Input{StateDir: filepath.Join(state, "none"), OlderThan: 720 * time.Hour, Now: now}); code != ExitOK {
		t.Errorf("no logs directory: exit %d", code)
	}
	if code, _, errOut := run(t, Input{StateDir: state, OlderThan: 59 * time.Minute, Now: now}); code != ExitUsage || errOut == "" {
		t.Errorf("an age under 1 h: exit %d, %q", code, errOut)
	}
	for _, n := range []string{"k3s.log.20261101T000000Z.gz", "front.log.20261101T000000Z.gz", "frps.log.20261101T000000Z.gz"} {
		file(t, filepath.Join(logs, n), []byte("x"), old)
	}
	removeFile = func(p string) error {
		if filepath.Base(p) == "front.log.20261101T000000Z.gz" {
			return errors.New("injected failure")
		}
		return os.Remove(p)
	}
	t.Cleanup(func() { removeFile = os.Remove })
	code, out, errOut := run(t, Input{StateDir: state, OlderThan: 720 * time.Hour, Now: now})
	if code != ExitFailed || !strings.Contains(errOut, "front.log.20261101T000000Z.gz was not removed: injected failure") {
		t.Errorf("a failed removal: exit %d, stderr %q", code, errOut)
	}
	if got := left(t, logs); !slices.Equal(got, []string{"front.log.20261101T000000Z.gz"}) {
		t.Errorf("left %v: the others must still be removed", got)
	}
	if !strings.Contains(out, "freed 2 bytes: 2 removed, 1 failed") {
		t.Errorf("output %q", out)
	}
}

// TestPruneJSONReportsTheRemovals: --json without --audit removes as without it and reports each file and
// the bytes freed as JSON.
func TestPruneJSONReportsTheRemovals(t *testing.T) {
	state, logs := stack(t)
	file(t, filepath.Join(logs, "k3s.log.20261101T000000Z.gz"), []byte("12345"), old)
	file(t, filepath.Join(logs, "frps.20261101-000000.log"), []byte("123"), old)
	file(t, filepath.Join(logs, "k3s.log"), []byte("live"), old)
	code, out, _ := run(t, Input{StateDir: state, OlderThan: 720 * time.Hour, Now: now, JSON: true, Location: time.UTC})
	if code != ExitOK {
		t.Fatalf("exit %d", code)
	}
	var rep struct {
		Removed []struct {
			File  string `json:"file"`
			Bytes int64  `json:"bytes"`
		} `json:"removed"`
		Failed     []any `json:"failed"`
		FreedBytes int64 `json:"freedBytes"`
	}
	if err := json.Unmarshal([]byte(out), &rep); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if len(rep.Removed) != 2 || rep.Removed[0].File != "frps.20261101-000000.log" || rep.Removed[0].Bytes != 3 ||
		rep.Removed[1].File != "k3s.log.20261101T000000Z.gz" || rep.Removed[1].Bytes != 5 || rep.FreedBytes != 8 || rep.Failed == nil || len(rep.Failed) != 0 {
		t.Errorf("report %s", out)
	}
	if got := left(t, logs); !slices.Equal(got, []string{"k3s.log"}) {
		t.Errorf("left %v", got)
	}
}

// auditEntry is one audit event's line with its stageTimestamp.
func auditEntry(ts string) string {
	return `{"kind":"Event","apiVersion":"audit.k8s.io/v1","level":"Metadata","auditID":"a","stage":"ResponseComplete","verb":"get","stageTimestamp":"` + ts + `"}` + "\n"
}

func gz(t *testing.T, s string) []byte {
	t.Helper()
	var b bytes.Buffer
	w := gzip.NewWriter(&b)
	if _, err := w.Write([]byte(s)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

// auditFixture lays out the audit files of TestAuditPrune and returns the one name to list.
func auditFixture(t *testing.T, logs string) {
	t.Helper()
	// Listed: older than D by name and by time, read whole, its newest entry (in the middle) before the
	// latest grant end, 2026-12-01.
	file(t, filepath.Join(logs, "audit-2026-11-01T00-00-00.000.log.gz"), gz(t, auditEntry("2026-10-30T00:00:00.000001Z")+
		auditEntry("2026-11-30T23:59:59.999999Z")+auditEntry("2026-10-31T00:00:00Z")), old)
	// Not listed: its newest entry, not its last, is after the grant end.
	file(t, filepath.Join(logs, "audit-2026-11-02T00-00-00.000.log.gz"), gz(t, auditEntry("2026-11-01T00:00:00Z")+
		auditEntry("2026-12-01T00:00:00.000001Z")+auditEntry("2026-11-01T00:00:01Z")), old)
	// Not listed: not read whole (the stream is cut), an entry with no stageTimestamp, no entry at all.
	whole := gz(t, auditEntry("2026-10-01T00:00:00Z")+auditEntry("2026-10-02T00:00:00Z"))
	file(t, filepath.Join(logs, "audit-2026-11-03T00-00-00.000.log.gz"), whole[:len(whole)-6], old)
	file(t, filepath.Join(logs, "audit-2026-11-04T00-00-00.000.log.gz"), gz(t, auditEntry("2026-10-01T00:00:00Z")+`{"kind":"Event"}`+"\n"), old)
	file(t, filepath.Join(logs, "audit-2026-11-05T00-00-00.000.log.gz"), gz(t, ""), old)
	// Not listed: still being compressed, its plain twin beside it.
	file(t, filepath.Join(logs, "audit-2026-11-06T00-00-00.000.log.gz"), gz(t, auditEntry("2026-10-01T00:00:00Z")), old)
	file(t, filepath.Join(logs, "audit-2026-11-06T00-00-00.000.log"), []byte(auditEntry("2026-10-01T00:00:00Z")), old)
	// Not listed: its name's time inside D; its modification time inside D.
	file(t, filepath.Join(logs, "audit-2026-12-20T00-00-00.000.log.gz"), gz(t, auditEntry("2026-10-01T00:00:00Z")), old)
	file(t, filepath.Join(logs, "audit-2026-11-07T00-00-00.000.log.gz"), gz(t, auditEntry("2026-10-01T00:00:00Z")), recent)
	// Not listed: a symbolic link of the form; the live audit log; a rotated process log, which --audit
	// never touches.
	target := filepath.Join(t.TempDir(), "audit-elsewhere.gz")
	file(t, target, gz(t, auditEntry("2026-10-01T00:00:00Z")), old)
	oldLink(t, target, filepath.Join(logs, "audit-2026-11-08T00-00-00.000.log.gz"))
	file(t, filepath.Join(logs, "audit.log"), []byte(auditEntry("2026-12-29T00:00:00Z")), old)
	file(t, filepath.Join(logs, "k3s.log.20261101T000000Z.gz"), []byte("x"), old)
}

// auditAll is every name auditFixture lays out in logs/ (the link's target is elsewhere), sorted.
var auditAll = []string{
	"audit-2026-11-01T00-00-00.000.log.gz", "audit-2026-11-02T00-00-00.000.log.gz", "audit-2026-11-03T00-00-00.000.log.gz",
	"audit-2026-11-04T00-00-00.000.log.gz", "audit-2026-11-05T00-00-00.000.log.gz", "audit-2026-11-06T00-00-00.000.log",
	"audit-2026-11-06T00-00-00.000.log.gz", "audit-2026-11-07T00-00-00.000.log.gz", "audit-2026-11-08T00-00-00.000.log.gz",
	"audit-2026-12-20T00-00-00.000.log.gz", "audit.log", "k3s.log.20261101T000000Z.gz",
}

// providers is a fake API holding objs, whose lists fail with listErr for the kinds named.
func providers(t *testing.T, listErr map[string]error, objs ...client.Object) client.Reader {
	t.Helper()
	s := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := appsv1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return clientfake.NewClientBuilder().WithScheme(s).WithObjects(objs...).WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			switch list.(type) {
			case *v1alpha1.ProviderList:
				if err := listErr["providers"]; err != nil {
					return err
				}
			case *appsv1.ControllerRevisionList:
				if err := listErr["records"]; err != nil {
					return err
				}
			}
			return c.List(ctx, list, opts...)
		},
	}).Build()
}

func provider(name string, end *time.Time) *v1alpha1.Provider {
	p := &v1alpha1.Provider{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if end != nil {
		p.Spec.GrantEnd = &metav1.Time{Time: *end}
	}
	return p
}

func record(name, providerName string) *appsv1.ControllerRevision {
	raw := `{"provider":"` + providerName + `","partition":"p","tag":"t","basis":"allocated"}`
	if providerName == "" {
		raw = `{"provider":5,"partition":"p"}` // JSON the API keeps, which is no accounting record
	}
	return &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "example-ns",
		Labels: map[string]string{v1alpha1.LabelRecord: v1alpha1.RecordAccounting}}, Data: runtime.RawExtension{Raw: []byte(raw)}}
}

func at(s string) *time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return &t
}

// TestLatestGrantEnd: the latest grantEnd of the stack's Providers, or why it is not known: no Provider,
// one without a grant end, a Provider the accounting records name now gone, a record that does not parse,
// or a list that fails.
func TestLatestGrantEnd(t *testing.T) {
	ctx := context.Background()
	got, err := LatestGrantEnd(ctx, providers(t, nil, provider("prov-a", at("2026-11-15T00:00:00Z")), provider("prov-b", at("2026-12-01T00:00:00Z")),
		record("acct-1", "prov-a"), record("acct-2", "prov-b")))
	if err != nil || !got.Equal(*at("2026-12-01T00:00:00Z")) {
		t.Fatalf("two Providers: %s, %v; want the later end, 2026-12-01", got, err)
	}
	for name, c := range map[string]struct {
		r    client.Reader
		want string
	}{
		"no Provider":             {providers(t, nil), "the stack has no Provider"},
		"one without a grant end": {providers(t, nil, provider("prov-a", at("2026-11-15T00:00:00Z")), provider("prov-b", nil)), "prov-b records no grant end"},
		"a Provider gone": {providers(t, nil, provider("prov-a", at("2026-11-15T00:00:00Z")), record("acct-1", "prov-a"), record("acct-2", "prov-old")),
			"prov-old, which the accounting records name, is gone"},
		"a record not read":      {providers(t, nil, provider("prov-a", at("2026-11-15T00:00:00Z")), record("acct-bad", "")), "example-ns/acct-bad could not be read"},
		"the Providers not read": {providers(t, map[string]error{"providers": errors.New("connection refused")}), "the Providers could not be read"},
		"the records not read": {providers(t, map[string]error{"records": errors.New("connection refused")}, provider("prov-a", at("2026-11-15T00:00:00Z"))),
			"the accounting records could not be read"},
	} {
		if got, err := LatestGrantEnd(ctx, c.r); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %s, %v; want an error saying %q", name, got, err, c.want)
		}
	}
}

// TestAuditPrune: --audit, over the fake API and the fixture's audit files. The grant's end not known (no
// Provider, a Provider without a grant end, one gone, the API unreadable) lists none and exits 3, as text
// and as JSON. With the latest grant end, 2026-12-01 (the other Provider's is 2026-11-15, which would list
// nothing), only the file whose newest entry, over all its entries, is before it is listed. --audit --json
// lists it, removes nothing and exits 0 with no terminal. Without --json it refuses with exit 3 when stdin
// or stdout is not a terminal, and when the count typed is not the count; with the count it removes that
// file alone and exits 0.
func TestAuditPrune(t *testing.T) {
	grantOK := func() client.Reader {
		return providers(t, nil, provider("prov-a", at("2026-11-15T00:00:00Z")), provider("prov-b", at("2026-12-01T00:00:00Z")), record("acct-1", "prov-a"))
	}
	input := func(state string, r client.Reader) Input {
		return Input{StateDir: state, OlderThan: 720 * time.Hour, Now: now, Audit: true,
			GrantEnd: func(ctx context.Context) (time.Time, error) { return LatestGrantEnd(ctx, r) }}
	}
	t.Run("the grant's end not known", func(t *testing.T) {
		for name, r := range map[string]client.Reader{
			"no Provider":            providers(t, nil),
			"a Provider without one": providers(t, nil, provider("prov-a", at("2026-12-01T00:00:00Z")), provider("prov-b", nil)),
			"a Provider gone":        providers(t, nil, provider("prov-a", at("2026-12-01T00:00:00Z")), record("acct-1", "prov-gone")),
			"the API not readable":   providers(t, map[string]error{"providers": errors.New("connection refused")}),
		} {
			for _, asJSON := range []bool{false, true} {
				state, logs := stack(t)
				auditFixture(t, logs)
				in := input(state, r)
				in.JSON, in.Terminal, in.In = asJSON, true, strings.NewReader("1\n")
				code, out, _ := run(t, in)
				if code != ExitRefused || strings.Contains(out, "audit-2026-11-01") {
					t.Errorf("%s (json %v): exit %d, listing\n%s", name, asJSON, code, out)
				}
				if got := left(t, logs); !slices.Equal(got, auditAll) {
					t.Errorf("%s: left %v", name, got)
				}
				if asJSON && !strings.Contains(out, `"refused": "the grant's end is not known`) {
					t.Errorf("%s: JSON %s", name, out)
				}
			}
		}
	})
	t.Run("--audit --json lists only", func(t *testing.T) {
		state, logs := stack(t)
		auditFixture(t, logs)
		in := input(state, grantOK())
		in.JSON = true // no terminal
		code, out, _ := run(t, in)
		if code != ExitOK {
			t.Fatalf("exit %d\n%s", code, out)
		}
		var rep Report
		if err := json.Unmarshal([]byte(out), &rep); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		if len(rep.Listed) != 1 || rep.Listed[0].File != "audit-2026-11-01T00-00-00.000.log.gz" || rep.Listed[0].NewestEntry == nil ||
			!rep.Listed[0].NewestEntry.Equal(time.Date(2026, 11, 30, 23, 59, 59, 999999000, time.UTC)) || rep.GrantEnd == nil || !rep.GrantEnd.Equal(*at("2026-12-01T00:00:00Z")) {
			t.Errorf("report %s", out)
		}
		var notListed []string
		for _, f := range rep.NotListed {
			notListed = append(notListed, f.File)
		}
		want := []string{"audit-2026-11-02T00-00-00.000.log.gz", "audit-2026-11-03T00-00-00.000.log.gz", "audit-2026-11-04T00-00-00.000.log.gz",
			"audit-2026-11-05T00-00-00.000.log.gz", "audit-2026-11-06T00-00-00.000.log.gz"}
		if !slices.Equal(notListed, want) {
			t.Errorf("not listed %v, want %v", notListed, want)
		}
		if got := left(t, logs); !slices.Equal(got, auditAll) {
			t.Errorf("--json removed files: left %v", got)
		}
	})
	t.Run("no terminal", func(t *testing.T) {
		state, logs := stack(t)
		auditFixture(t, logs)
		in := input(state, grantOK())
		in.Terminal, in.In = false, strings.NewReader("1\n") // stdin or stdout not a terminal, though the count is there
		if code, _, errOut := run(t, in); code != ExitRefused || !strings.Contains(errOut, "must be typed at a terminal") {
			t.Errorf("exit %d, %q", code, errOut)
		}
		if got := left(t, logs); !slices.Equal(got, auditAll) {
			t.Errorf("left %v", got)
		}
	})
	t.Run("a count not confirmed", func(t *testing.T) {
		for _, answer := range []string{"2\n", "yes\n", "\n", ""} {
			state, logs := stack(t)
			auditFixture(t, logs)
			in := input(state, grantOK())
			in.Terminal, in.In = true, strings.NewReader(answer)
			if code, out, _ := run(t, in); code != ExitRefused || !strings.Contains(out, "type 1 to remove these 1 audit files") || !strings.Contains(out, "nothing removed") {
				t.Errorf("answer %q: exit %d\n%s", answer, code, out)
			}
			if got := left(t, logs); !slices.Equal(got, auditAll) {
				t.Errorf("answer %q: left %v", answer, got)
			}
		}
	})
	t.Run("the count typed", func(t *testing.T) {
		state, logs := stack(t)
		auditFixture(t, logs)
		in := input(state, grantOK())
		in.Terminal, in.In = true, strings.NewReader("1\n")
		code, out, _ := run(t, in)
		if code != ExitOK || !strings.Contains(out, "removed audit-2026-11-01T00-00-00.000.log.gz (") {
			t.Fatalf("exit %d\n%s", code, out)
		}
		if got := left(t, logs); !slices.Equal(got, auditAll[1:]) {
			t.Errorf("left %v, want all but audit-2026-11-01T00-00-00.000.log.gz", got)
		}
	})
}

// TestRotatedNamesTheLauncherWritesArePruned: a name internal/launcher's rotation writes is one prune
// matches, with its -N form: the two packages' forms agree (the producer is the launcher's, the reader this
// package's; neither makes the other's expectation).
func TestRotatedNamesTheLauncherWritesArePruned(t *testing.T) {
	state, logs := stack(t)
	at := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	var names []string
	for _, log := range launcher.ProcessLogs() {
		for _, n := range []int{1, 2} {
			name := launcher.RotatedLogName(log, at, n)
			names = append(names, name)
			file(t, filepath.Join(logs, name), []byte("x"), old)
		}
	}
	if len(names) != 16 {
		t.Fatalf("%d names", len(names))
	}
	if code, _, _ := run(t, Input{StateDir: state, OlderThan: 720 * time.Hour, Now: now}); code != ExitOK {
		t.Fatalf("exit %d", code)
	}
	if got := left(t, logs); len(got) != 0 {
		t.Errorf("left %v: names the launcher writes that prune does not match", got)
	}
}
