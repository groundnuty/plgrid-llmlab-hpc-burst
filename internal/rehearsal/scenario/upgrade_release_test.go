package scenario_test

// The upgrade from the latest published release (the science agent's ruling of 30 Dec 2026, #145, comment
// 8206863360; HBEP-15, Releases, step 3's upgrade leg). v0.1.0-alpha.6's upgrade refused every alpha.5 host at
// its health check (#925), and no check had run one release's binaries against the next. Here the previous
// release's own binaries start a host on a real k3s, this build's hpcburst upgrades it onto this build with
// --manifests config/crd, and then the host goes back: down, this build's restore of the upgrade's backup, the
// previous release's binaries put back at their paths, and that release's up. CI's upgrade-from-release job
// unpacks the latest published release with hack/release-unpack.sh and runs this test through hack/rehearsal.sh,
// which builds this checkout; the release's step 3 runs it with the draft's archive as REHEARSAL_ARCHIVE, so that
// the draft's own binaries are "this build". Every check reads the host: the files the processes run, the
// objects through the API, the front's answers and status's exit code, not the launcher's report alone.

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/rehearsal/stack"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// portsFromRelease is this test's block, 28660-28679 (IMPL-COMMON's table): up's block from 28660 (28660-28672)
// and the front's client at 28673. The host is host-dialed, so no node dials in and there is no dial-home
// listener for them.
var portsFromRelease = stack.Ports{Base: 28660, ClientAddr: "127.0.0.1:28673"}

// The previous release, as the job gives it: the directory hack/release-unpack.sh unpacked its archive into
// (hpcburst, hpcburst-controller, hpcburst-front and hb-agent; archive/bin with its k3s and frps;
// archive/config/crd; frp/frps and frp/frpc), and the tag GitHub published it under, which its hpcburst must
// report.
const (
	prevReleaseDirEnv = "HPCBURST_PREV_RELEASE_DIR"
	prevReleaseTagEnv = "HPCBURST_PREV_RELEASE_TAG"
)

// releaseTagPattern is a release tag's shape (HBEP-15, Releases: v0.1.0-alpha.1, v0.2.0-beta.1).
var releaseTagPattern = regexp.MustCompile(`^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$`)

// fromReleaseEntries are the supervised processes of a host-dialed host with a front and frps.
var fromReleaseEntries = []string{"controller", "front", "frps"}

// fromReleaseFixtures are objects made on the previous release's host. They are written here, not built from
// this checkout's Go types, so that a field this checkout adds can't change what the old release is given. They
// are inert: no controller acts on them (a managed profile has no partition, so no agent build is checked, and
// there is no Provider to reach a cluster), and every release's CRDs so far accept them.
const fromReleaseFixtures = `apiVersion: v1
kind: Namespace
metadata:
  name: from-release
---
apiVersion: v1
kind: Secret
metadata:
  name: from-release-secret
  namespace: from-release
stringData:
  note: a fixture of the upgrade from the latest release
---
apiVersion: hpcburst.groundnuty.github.io/v1alpha1
kind: PlatformProfile
metadata:
  name: from-release-managed
spec:
  providerKind: managed
`

// fromReleaseConfigMaps is how many ConfigMaps, cm-00 and on, the test makes beside the fixtures.
const fromReleaseConfigMaps = 20

// madeObject is an object the test made, with the UID and creation time its create response gave, which the
// upgrade and the rollback must keep.
type madeObject struct {
	obj     *unstructured.Unstructured
	uid     types.UID
	created metav1.Time
}

// TestUpgradeFromTheLatestRelease: the previous release's host, upgraded onto this build and rolled back, keeps
// every object, serves with its client key and refuses a request without one, and is healthy by status; the
// rollback undoes what changed after the upgrade.
//
//livecheck:none the upgrade from the latest release; CI's upgrade-from-release job runs it through hack/rehearsal.sh, with REHEARSAL_RUN naming it
func TestUpgradeFromTheLatestRelease(t *testing.T) {
	dir := os.Getenv(prevReleaseDirEnv)
	if dir == "" {
		t.Skip("SKIPPED, NOT TESTED: " + prevReleaseDirEnv + " is not set; CI's upgrade-from-release job sets it to the latest published release, unpacked by hack/release-unpack.sh, and runs this test through hack/rehearsal.sh")
	}
	// From here on every missing piece is a failure: the variable says the run is meant to test.
	if os.Getenv("HPCBURST_REHEARSAL") != "1" {
		t.Fatalf("%s is set, but this test runs only through hack/rehearsal.sh (HPCBURST_REHEARSAL=1), whose scope stops whatever it started", prevReleaseDirEnv)
	}
	tag := os.Getenv(prevReleaseTagEnv)
	if !releaseTagPattern.MatchString(tag) {
		t.Fatalf("%s=%q is not a release tag; set it to the tag of the release unpacked in %s", prevReleaseTagEnv, tag, dir)
	}
	cur := requireRehearsal(t)
	prev := stack.Binaries{
		HPCBurst: filepath.Join(dir, "hpcburst"), Controller: filepath.Join(dir, "hpcburst-controller"),
		Front: filepath.Join(dir, "hpcburst-front"), Agent: filepath.Join(dir, "hb-agent"),
		K3sDir: filepath.Join(dir, "archive", "bin"), Frps: filepath.Join(dir, "frp", "frps"), Frpc: filepath.Join(dir, "frp", "frpc"),
		Repo: filepath.Join(dir, "archive"),
	}
	if fi, err := os.Stat(filepath.Join(prev.Repo, "config", "crd")); err != nil || !fi.IsDir() {
		t.Fatalf("the previous release in %s has no archive/config/crd, as hack/release-unpack.sh lays it out: %v", dir, err)
	}
	// The previous release is the published one, and another build than this one: a "previous release" that is this
	// build could never show a break between two releases.
	prevVersion, curVersion := hpcburstVersion(t, prev.HPCBurst), hpcburstVersion(t, cur.HPCBurst)
	if prevVersion != tag {
		t.Fatalf("the previous release's hpcburst (%s) reports %s, not its tag %s", prev.HPCBurst, prevVersion, tag)
	}
	if curVersion == tag {
		t.Fatalf("this build's hpcburst (%s) reports %s, the previous release's own tag: the upgrade would be from a build to itself", cur.HPCBurst, curVersion)
	}
	if sha256.Sum256(fileBytes(t, prev.HPCBurst)) == sha256.Sum256(fileBytes(t, cur.HPCBurst)) {
		t.Fatalf("%s and %s are the same build: the upgrade would be from a build to itself", prev.HPCBurst, cur.HPCBurst)
	}
	t.Logf("upgrading from %s (%s) to this build, %s (%s)", tag, dir, curVersion, filepath.Dir(cur.HPCBurst))
	if taken := portsAnswered(portsFromRelease); len(taken) > 0 {
		t.Fatalf("ports %v of this test's block answer before its stack starts: something else on this host takes them; the block must move", taken)
	}

	// ---- the previous release's host ----
	work := stack.ShortDir(t)
	// Registered before the host starts, so it also runs when up fails, and after down, since the logs outlive it.
	t.Cleanup(func() {
		if t.Failed() {
			logEndsOfLogs(t, filepath.Join(work, "st", "logs"))
		}
	})
	// up runs its own copies of the controller and the front, which the upgrade and the rollback replace in place.
	old := ownCopies(t, prev, work)
	h := stack.StartHost(t, old, work, stack.DialHome{Mode: string(agentapi.DialHomeHostDialed)}, stack.CleanEnv(), portsFromRelease, "", stack.NameDownBound)
	// Registered after the host starts, so it runs before down: status, from whichever hpcburst the host runs then.
	t.Cleanup(func() {
		if t.Failed() {
			out, err := stack.Run(t, stack.Within(t, stack.StatusTimeout), h.Env, h.B.HPCBurst, "status", "--state-dir", h.State, "--json")
			t.Logf("the run failed; %s status --json (%v):\n%s", h.B.HPCBurst, err, out)
		}
	})
	c := stack.KubeClient(t, h.State)
	made := createFromReleaseObjects(t, c)
	uids := frameworkUIDs(t, c)
	writer := storeVersion(t, h.State)
	t.Logf("the previous release's host runs k3s %s, with %d objects made by the test", writer, len(made))
	checkRunsFiles(t, h.State, "on the previous release", map[string]fileID{
		"supervisor": mustFileID(t, prev.HPCBurst), "controller": mustFileID(t, old.Controller), "front": mustFileID(t, old.Front),
	})
	checkFrontServes(t, h, "on the previous release")
	// The upgrade's gate before it stops anything is this build's status of the host: the check alpha.6's upgrade
	// failed on every alpha.5 host (#925). Asked here too, so that a refusal names its reasons.
	checkHealthy(t, h, cur.HPCBurst, "the pre-stop gate: this build's status of the previous release's host")
	backups0 := backupNames(h.State)

	// ---- the upgrade onto this build ----
	ctlID, err := replaceAtomically(cur.Controller, old.Controller)
	if err != nil {
		t.Fatalf("put this build's controller at %s: %v", old.Controller, err)
	}
	frontID, err := replaceAtomically(cur.Front, old.Front)
	if err != nil {
		t.Fatalf("put this build's front at %s: %v", old.Front, err)
	}
	// From here the host is this build's: its upgrade takes this checkout's config/crd and its k3s directory, and
	// its down and restore run this build's hpcburst.
	h.B = cur
	h.B.Controller, h.B.Front = old.Controller, old.Front
	start := time.Now()
	backup, log, err := h.UpgradeWith(cur.HPCBurst, launcher.DefaultVersion)
	t.Logf("this build's hpcburst upgrade --to %s --manifests %s took %s; its log:\n%s", launcher.DefaultVersion,
		filepath.Join(cur.Repo, "config", "crd"), time.Since(start).Round(100*time.Millisecond), log)
	if err != nil {
		t.Fatalf("this build's hpcburst upgrade of the previous release's host: %v", err)
	}
	if fresh, err := newBackup(h.State, backups0); err != nil || fresh != backup {
		t.Errorf("the upgrade's report names the backup %s; under backups/: %s, %v", backup, fresh, err)
	}
	if p := backupProblems(backup, writer, madeUIDs(made)); len(p) != 0 {
		t.Errorf("the upgrade's backup %s: %v", backup, p)
	}
	c = stack.KubeClient(t, h.State)
	checkRunsFiles(t, h.State, "after the upgrade", map[string]fileID{
		"supervisor": mustFileID(t, cur.HPCBurst), "controller": ctlID, "front": frontID,
	})
	checkKept(t, c, made, uids, "after the upgrade")
	checkFrontServes(t, h, "after the upgrade")
	checkHealthy(t, h, cur.HPCBurst, "after the upgrade: this build's status")
	// Changes the rollback must undo: else a restore that put nothing back would pass every check below, since
	// nothing else changes between the upgrade and the rollback and both run the same k3s release.
	changeAfterUpgrade(t, c)

	// ---- the rollback to the previous release ----
	if err := h.DownErr(); err != nil {
		t.Fatalf("this build's hpcburst down after the upgrade: %v", err)
	}
	out, err := h.RestoreFrom(backup)
	t.Logf("this build's hpcburst restore --backup %s:\n%s", backup, out)
	if err != nil {
		t.Fatalf("this build's hpcburst restore: %v", err)
	}
	if ctlID, err = replaceAtomically(prev.Controller, old.Controller); err != nil {
		t.Fatalf("put the previous release's controller back at %s: %v", old.Controller, err)
	}
	if frontID, err = replaceAtomically(prev.Front, old.Front); err != nil {
		t.Fatalf("put the previous release's front back at %s: %v", old.Front, err)
	}
	// The previous release's up, with the flags it started with (its bin directory, its config/crd, the same paths).
	h.B = old
	out, err = h.UpAgain()
	t.Logf("the previous release's hpcburst up after the restore:\n%s", out)
	if err != nil {
		t.Fatalf("the previous release's hpcburst up after the restore: %v", err)
	}
	if got := storeVersion(t, h.State); got != writer {
		t.Errorf("after the rollback store-version.json names %s, want %s, the release the store had before the upgrade", got, writer)
	}
	c = stack.KubeClient(t, h.State)
	checkRunsFiles(t, h.State, "after the rollback", map[string]fileID{
		"supervisor": mustFileID(t, prev.HPCBurst), "controller": ctlID, "front": frontID,
	})
	checkKept(t, c, made, uids, "after the rollback")
	checkChangesUndone(t, c)
	checkFrontServes(t, h, "after the rollback")
	checkHealthy(t, h, prev.HPCBurst, "after the rollback: the previous release's status")
}

// hpcburstVersion is the version bin reports: the second word of `hpcburst version` ("hpcburst <version>
// <revision> <time>").
func hpcburstVersion(t *testing.T, bin string) string {
	t.Helper()
	out, err := stack.Run(t, stack.Within(t, stack.StatusTimeout), stack.CleanEnv(), bin, "version")
	f := strings.Fields(out)
	if err != nil || len(f) < 2 || f[0] != "hpcburst" {
		t.Fatalf("%s version: %v: %q", bin, err, out)
	}
	return f[1]
}

// fileBytes is the content of the file at path.
func fileBytes(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// mustFileID is fileIDOf, failing the test on an error.
func mustFileID(t *testing.T, path string) fileID {
	t.Helper()
	id, err := fileIDOf(path)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// createFromReleaseObjects makes the fixtures and the ConfigMaps on the host c reaches, and returns each with
// the identity its create response gave.
func createFromReleaseObjects(t *testing.T, c client.Client) []madeObject {
	t.Helper()
	var objs []*unstructured.Unstructured
	for _, doc := range strings.Split(fromReleaseFixtures, "\n---\n") {
		u := &unstructured.Unstructured{}
		if err := yaml.Unmarshal([]byte(doc), &u.Object); err != nil {
			t.Fatalf("a fixture does not decode: %v\n%s", err, doc)
		}
		objs = append(objs, u)
	}
	for i := 0; i < fromReleaseConfigMaps; i++ {
		objs = append(objs, fromReleaseConfigMap(fmt.Sprintf("cm-%02d", i), fmt.Sprint(i)))
	}
	var made []madeObject
	for _, u := range objs {
		ctx, cancel := stack.CallCtx(t)
		err := c.Create(ctx, u)
		cancel()
		if err != nil {
			t.Fatalf("create %s %s/%s on the previous release's host: %v", u.GetKind(), u.GetNamespace(), u.GetName(), err)
		}
		if u.GetUID() == "" || u.GetCreationTimestamp().Time.IsZero() {
			t.Fatalf("the create response of %s %s/%s gave no UID or creation time", u.GetKind(), u.GetNamespace(), u.GetName())
		}
		made = append(made, madeObject{obj: u.DeepCopy(), uid: u.GetUID(), created: u.GetCreationTimestamp()})
	}
	return made
}

// fromReleaseConfigMap is a ConfigMap of the fixtures' namespace, with data i.
func fromReleaseConfigMap(name, i string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": name, "namespace": "from-release"},
		"data":     map[string]any{"i": i},
	}}
}

// changeAfterUpgrade changes the upgraded host's store in two ways the rollback must undo: a new ConfigMap,
// after-upgrade, and cm-01's data. Each change is read back, or "undone" after the rollback would be true for
// nothing.
func changeAfterUpgrade(t *testing.T, c client.Client) {
	t.Helper()
	ctx, cancel := stack.CallCtx(t)
	defer cancel()
	if err := c.Create(ctx, fromReleaseConfigMap("after-upgrade", "after")); err != nil {
		t.Fatalf("create the ConfigMap after-upgrade on the upgraded host: %v", err)
	}
	cm := fromReleaseConfigMap("cm-01", "")
	if err := c.Get(ctx, client.ObjectKeyFromObject(cm), cm); err != nil {
		t.Fatalf("read cm-01 on the upgraded host: %v", err)
	}
	if err := unstructured.SetNestedField(cm.Object, "changed after the upgrade", "data", "i"); err != nil {
		t.Fatal(err)
	}
	if err := c.Update(ctx, cm); err != nil {
		t.Fatalf("change cm-01 on the upgraded host: %v", err)
	}
	marker, back := fromReleaseConfigMap("after-upgrade", ""), fromReleaseConfigMap("cm-01", "")
	if err := c.Get(ctx, client.ObjectKeyFromObject(marker), marker); err != nil {
		t.Fatalf("after-upgrade was not created: %v", err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(back), back); err != nil {
		t.Fatalf("read cm-01 back: %v", err)
	}
	if i, _, _ := unstructured.NestedString(back.Object, "data", "i"); i != "changed after the upgrade" {
		t.Fatalf("cm-01 was not changed: its data i is %q", i)
	}
}

// checkChangesUndone checks that the rollback undid changeAfterUpgrade's changes: after-upgrade is gone, and
// cm-01 has its data from before the upgrade.
func checkChangesUndone(t *testing.T, c client.Client) {
	t.Helper()
	ctx, cancel := stack.CallCtx(t)
	defer cancel()
	marker, cm := fromReleaseConfigMap("after-upgrade", ""), fromReleaseConfigMap("cm-01", "")
	if err := c.Get(ctx, client.ObjectKeyFromObject(marker), marker); !apierrors.IsNotFound(err) {
		t.Errorf("after the rollback the ConfigMap after-upgrade, made after the upgrade, is still there (%v): the store was not put back", err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(cm), cm); err != nil {
		t.Errorf("after the rollback: cm-01: %v", err)
	} else if i, _, _ := unstructured.NestedString(cm.Object, "data", "i"); i != "1" {
		t.Errorf("after the rollback cm-01's data i is %q, want %q, its value before the upgrade: the store was not put back", i, "1")
	}
}

// madeUIDs are the made objects' UIDs, as strings.
func madeUIDs(made []madeObject) []string {
	var out []string
	for _, m := range made {
		out = append(out, string(m.uid))
	}
	return out
}

// checkKept checks that every made object is there with its UID and creation time, and that every framework
// object and controller Lease read before the upgrade (uids) is there with its UID.
func checkKept(t *testing.T, c client.Client, made []madeObject, uids map[objKey]types.UID, when string) {
	t.Helper()
	kept := 0
	for _, m := range made {
		got := &unstructured.Unstructured{}
		got.SetGroupVersionKind(m.obj.GroupVersionKind())
		ctx, cancel := stack.CallCtx(t)
		err := c.Get(ctx, client.ObjectKeyFromObject(m.obj), got)
		cancel()
		what := fmt.Sprintf("%s %s/%s", m.obj.GetKind(), m.obj.GetNamespace(), m.obj.GetName())
		switch {
		case err != nil:
			t.Errorf("%s: %s: %v", when, what, err)
		case got.GetUID() != m.uid || !got.GetCreationTimestamp().Time.Equal(m.created.Time):
			t.Errorf("%s: %s has UID %s, created %s; it was made with UID %s, created %s", when, what, got.GetUID(), got.GetCreationTimestamp(), m.uid, m.created)
		default:
			kept++
		}
	}
	t.Logf("%s: %d of the %d objects the test made are there with their UID and creation time", when, kept, len(made))
	if p := uidProblems(uids, frameworkUIDs(t, c)); len(p) != 0 {
		t.Errorf("%s: the framework objects and Leases read before the upgrade: %v", when, p)
	}
}

// checkRunsFiles waits for the supervised processes to run, then checks that the supervisor, the controller and
// the front run the files want names, by inode: a process started from a path before its file was replaced runs
// the old file.
func checkRunsFiles(t *testing.T, state, when string, want map[string]fileID) {
	t.Helper()
	stack.WaitFor(t, stack.WaitDeadline, "the controller, the front and frps running "+when, func() bool {
		rec, err := readSupervisor(state)
		if err != nil {
			return false
		}
		for _, n := range fromReleaseEntries {
			if _, ok := rec.EntryOf(n); !ok {
				return false
			}
		}
		return true
	})
	pins := pinHost(t, state, fromReleaseEntries...)
	for name, id := range want {
		if got, err := exeIDOf(pins[name].PID); err != nil || got != id {
			t.Errorf("%s: the %s (pid %d) runs the file %v (%v), want %v", when, name, pins[name].PID, got, err, id)
		}
	}
}

// keyedModelsStatus is the status of GET /v1/models at the front's client address with key, 0 when it fails.
func keyedModelsStatus(addr, key string) int {
	req, err := http.NewRequest(http.MethodGet, "http://"+addr+"/v1/models", nil)
	if err != nil {
		return 0
	}
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		return 0
	}
	resp.Body.Close()
	return resp.StatusCode
}

// checkFrontServes checks the front's client port: GET /v1/models with the host's client key answers 200 (waited
// for, while the front syncs its view), and with no key 401.
func checkFrontServes(t *testing.T, h *stack.Host, when string) {
	t.Helper()
	stack.WaitState(t, stack.WaitDeadline, "GET /v1/models with the client key answering 200 "+when, func() (bool, string) {
		code := keyedModelsStatus(h.Ports.ClientAddr, h.ClientKey)
		return code == http.StatusOK, fmt.Sprintf("it answered %d", code)
	})
	if code := stack.HTTPStatus("http://" + h.Ports.ClientAddr + "/v1/models"); code != http.StatusUnauthorized {
		t.Errorf("%s: GET /v1/models with no key answered %d, want 401", when, code)
	}
}

// checkHealthy runs bin's hpcburst status of the host and fails unless it exits 0 and says healthy.
func checkHealthy(t *testing.T, h *stack.Host, bin, when string) {
	t.Helper()
	out, err := stack.Run(t, stack.Within(t, stack.StatusTimeout), h.Env, bin, "status", "--state-dir", h.State)
	t.Logf("%s: %s status:\n%s", when, bin, out)
	healthy := false
	for _, l := range strings.Split(out, "\n") {
		healthy = healthy || l == "healthy"
	}
	if err != nil || !healthy {
		t.Errorf("%s: %s status: %v, healthy %t; want exit 0 and healthy", when, bin, err, healthy)
	}
}

// logEndsOfLogs logs the last 8 KiB of every process log in dir, for a failed run whose job log is all there is.
func logEndsOfLogs(t *testing.T, dir string) {
	logs, _ := filepath.Glob(filepath.Join(dir, "*.log"))
	for _, f := range logs {
		b, err := os.ReadFile(f)
		if len(b) > 8<<10 {
			b = b[len(b)-8<<10:]
			if i := bytes.IndexByte(b, '\n'); i >= 0 {
				b = b[i+1:]
			}
		}
		t.Logf("the run failed; the end of %s (%v):\n%s", f, err, b)
	}
}
