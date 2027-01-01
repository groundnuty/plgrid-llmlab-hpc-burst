package providerctl

// The pending-queue read in the Provider's status loop (HBEP-4, The Slurm dialect, The pending queue; Provider status,
// contention; HBEP-7, Fair yielding, Unknown), through the real Batch over the fake Slurm, whose partition holds a
// pending GPU job of another login. Every count, time and reason is worked out by hand from what each case sets up.

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/crossplane/crossplane-runtime/v2/pkg/logging"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm/fakeslurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider/fake"
)

const (
	pendingLinePrefix = "squeue --json=v0.0.42 --states=PENDING"
	otherLogin        = "other-login"
	otherJobName      = "other-users-training-run"
)

// withFairShare gives the Provider a fair-share cap and the platform privateData pd (nil: not measured), and makes
// the Batch know its login, as SSHPlatform does from the ssh configuration. f, when set, sits between the Batch and
// the fake Slurm.
func withFairShare(pd []string, f *lineFaults) realOption {
	return func(e *realEnv) {
		e.profiles.v.Settings.FairShare = &v1alpha1.FairShare{MaxGPUsWhileOthersWait: 8, OthersWaitAfter: "60m"}
		e.profiles.v.Profile.Spec.PrivateData = pd
		var runner slurm.Runner = e.session
		if f != nil {
			f.inner = e.session
			runner = f
		}
		e.opts.NewPlatform = func(v slurm.Validated) (Platform, io.Closer, error) {
			e.batch = slurm.NewBatch(runner, v.Profile, v.Settings, slurm.Options{Clock: e.clock, Login: e.user})
			return e.batch, io.NopCloser(nil), nil
		}
	}
}

// otherWaits submits a one-GPU job of another login, named otherJobName, pending with reason Priority; it returns its ID.
func otherWaits(t *testing.T, sl *fakeslurm.Platform) int {
	t.Helper()
	s := sl.Login(fakeslurm.Login{User: otherLogin, Env: map[string]string{"HOME": "/home/" + otherLogin}})
	res, err := s.Run(t.Context(), slurm.Command{Line: "sbatch --parsable --partition=" + gpuPart + " --gres=gpu:1 --job-name=" + otherJobName + " '--wrap=true'"})
	if err != nil || res.ExitCode != 0 {
		t.Fatalf("the other login's sbatch: %v, exit %d, %s", err, res.ExitCode, res.Stderr)
	}
	id, err := strconv.Atoi(strings.TrimSpace(string(res.Stdout)))
	if err != nil {
		t.Fatalf("sbatch printed %q", res.Stdout)
	}
	if err := sl.SetPendingReason(id, "Priority"); err != nil {
		t.Fatal(err)
	}
	return id
}

func pendingReads(sl *fakeslurm.Platform) int {
	n := 0
	for _, c := range sl.Calls() {
		if strings.HasPrefix(strings.Join(c.Words, " "), pendingLinePrefix) {
			n++
		}
	}
	return n
}

func contentionCond(st v1alpha1.ProviderStatus) (status, reason string) {
	c := apimeta.FindStatusCondition(st.Conditions, v1alpha1.ConditionContentionUnknown)
	if c == nil {
		return "", ""
	}
	return string(c.Status), c.Reason
}

// A platform with privateData "none": one read per poll interval writes the counts and the oldest wait, and no
// ContentionUnknown. An unchanged read within a minute rewrites nothing.
func TestTheStatusLoopWritesContentionFromTheRead(t *testing.T) {
	clock := fake.NewClock(at(12, 0, 0))
	sl := newSlurm(clock, fakeslurm.Config{PrivateData: []string{"none"}})
	submitted := clock.Now()
	otherWaits(t, sl)
	clock.Advance(61 * time.Minute)
	e := newRealEnv(t, clock, sl, newFakeClient(t, "prov-a"), "prov-a", "user-a", withFairShare([]string{"none"}, nil))
	if err := e.ctl.SyncStatus(e.ctx); err != nil {
		t.Fatal(err)
	}
	st := e.provStatus()
	c := st.Contention
	if c == nil || c.OthersWaiting != 1 || c.OldestWaitingSince == nil || !c.OldestWaitingSince.Time.Equal(submitted) || !c.ReadTime.Time.Equal(clock.Now()) {
		t.Fatalf("contention %+v, want 1 waiting since %v, read at %v", c, submitted, clock.Now())
	}
	if s, r := contentionCond(st); s != "" {
		t.Errorf("ContentionUnknown is %s/%s after a good read, want it absent", s, r)
	}
	if n := pendingReads(sl); n != 1 {
		t.Errorf("%d pending-queue reads, want 1", n)
	}
	// 20 s later: no read is due, and nothing is written.
	var before v1alpha1.Provider
	if err := e.c.Get(e.ctx, client.ObjectKey{Name: "prov-a"}, &before); err != nil {
		t.Fatal(err)
	}
	clock.Advance(20 * time.Second)
	if err := e.ctl.SyncStatus(e.ctx); err != nil {
		t.Fatal(err)
	}
	if n := pendingReads(sl); n != 1 {
		t.Errorf("%d pending-queue reads 20 s after the first, want still 1", n)
	}
	rv := func() string {
		var p v1alpha1.Provider
		if err := e.c.Get(e.ctx, client.ObjectKey{Name: "prov-a"}, &p); err != nil {
			t.Fatal(err)
		}
		return p.ResourceVersion
	}
	if got := rv(); got != before.ResourceVersion {
		t.Errorf("the Provider was written 20 s later with nothing new (resourceVersion %s, was %s)", got, before.ResourceVersion)
	}
	// 40 s after the first (a read is due, the poll interval being 30 s): the same counts, so the status is kept.
	clock.Advance(20 * time.Second)
	if err := e.ctl.SyncStatus(e.ctx); err != nil {
		t.Fatal(err)
	}
	if n := pendingReads(sl); n != 2 {
		t.Errorf("%d pending-queue reads 40 s after the first, want 2", n)
	}
	if got := e.provStatus().Contention; got == nil || !got.ReadTime.Equal(&c.ReadTime) {
		t.Errorf("contention %+v 40 s later with the same counts, want the read time kept at %v", got, c.ReadTime)
	}
	if got := rv(); got != before.ResourceVersion {
		t.Errorf("the Provider was written 40 s later by a read with the same counts (resourceVersion %s, was %s)", got, before.ResourceVersion)
	}
	// 70 s after the first: a third read, and the read time, a minute old, moves.
	clock.Advance(30 * time.Second)
	if err := e.ctl.SyncStatus(e.ctx); err != nil {
		t.Fatal(err)
	}
	if n := pendingReads(sl); n != 3 {
		t.Errorf("%d pending-queue reads 70 s after the first, want 3", n)
	}
	if got := e.provStatus().Contention; got == nil || !got.ReadTime.Time.Equal(clock.Now()) {
		t.Errorf("contention %+v 70 s after the first read, want the read time moved to %v", got, clock.Now())
	}
	if got := rv(); got == before.ResourceVersion {
		t.Error("the Provider was not written when the read time came a minute old")
	}
}

// A good read whose status write fails still reaches the status: the next pass, with no read due, writes it, and never
// clears ContentionUnknown over an older contention. The sequence: a read finds one waiting; a read fails (ReadFailed);
// a read finds nobody, but its write fails; 2 s later, no read due, the status shows nobody and no ContentionUnknown.
func TestAGoodReadWhoseWriteFailedIsWrittenNext(t *testing.T) {
	clock := fake.NewClock(at(12, 0, 0))
	sl := newSlurm(clock, fakeslurm.Config{PrivateData: []string{"none"}})
	id := otherWaits(t, sl)
	f := &lineFaults{}
	var failWrite atomic.Bool
	c := interceptor.NewClient(newFakeClient(t, "prov-a").(client.WithWatch), interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if _, ok := obj.(*v1alpha1.Provider); ok && failWrite.Load() {
				return errors.New("injected: the Provider's status write fails")
			}
			return cl.SubResource(sub).Update(ctx, obj, opts...)
		},
	})
	e := newRealEnv(t, clock, sl, c, "prov-a", "user-a", withFairShare([]string{"none"}, f))
	if err := e.ctl.SyncStatus(e.ctx); err != nil {
		t.Fatal(err)
	}
	f.fail(pendingLinePrefix, -1, slurm.ErrTransport)
	clock.Advance(30 * time.Second)
	if err := e.ctl.SyncStatus(e.ctx); err != nil {
		t.Fatal(err)
	}
	if s, r := contentionCond(e.provStatus()); s != "True" || r != "ReadFailed" {
		t.Fatalf("ContentionUnknown %s/%s after a failed read, want True/ReadFailed", s, r)
	}
	f.clear()
	// The waiter leaves the queue: its user cancels it.
	other := sl.Login(fakeslurm.Login{User: otherLogin, Env: map[string]string{"HOME": "/home/" + otherLogin}})
	if res, err := other.Run(t.Context(), slurm.Command{Line: "scancel " + strconv.Itoa(id)}); err != nil || res.ExitCode != 0 {
		t.Fatalf("the other login's scancel: %v, exit %d", err, res.ExitCode)
	}
	failWrite.Store(true)
	clock.Advance(30 * time.Second)
	if err := e.ctl.SyncStatus(e.ctx); err == nil {
		t.Fatal("the pass whose status write was refused returned no error")
	}
	failWrite.Store(false)
	clock.Advance(2 * time.Second)
	if err := e.ctl.SyncStatus(e.ctx); err != nil {
		t.Fatal(err)
	}
	st := e.provStatus()
	if s, r := contentionCond(st); s != "" {
		t.Errorf("ContentionUnknown %s/%s, want it removed by the good read", s, r)
	}
	if st.Contention == nil || st.Contention.OthersWaiting != 0 {
		t.Errorf("contention %+v, want the good read's: nobody waiting", st.Contention)
	}
}

// Contention is unknown, and no read is made, when the platform's privateData lists jobs or is not measured; a read
// that fails is unknown too, and keeps the last good counts. None of these touches Ready.
func TestContentionUnknownNamesItsCause(t *testing.T) {
	for _, c := range []struct {
		name   string
		pd     []string
		reason string
	}{
		{"privateData lists jobs", []string{"jobs", "usage"}, "JobsHidden"},
		{"privateData not measured", nil, "PrivateDataUnknown"},
	} {
		t.Run(c.name, func(t *testing.T) {
			clock := fake.NewClock(at(12, 0, 0))
			sl := newSlurm(clock, fakeslurm.Config{PrivateData: c.pd})
			otherWaits(t, sl)
			e := newRealEnv(t, clock, sl, newFakeClient(t, "prov-a"), "prov-a", "user-a", withFairShare(c.pd, nil))
			if err := e.ctl.SyncStatus(e.ctx); err != nil {
				t.Fatal(err)
			}
			st := e.provStatus()
			if s, r := contentionCond(st); s != "True" || r != c.reason {
				t.Errorf("ContentionUnknown %s/%s, want True/%s", s, r, c.reason)
			}
			if n := pendingReads(sl); n != 0 || st.Contention != nil {
				t.Errorf("%d pending-queue reads and contention %+v, want no read and none", n, st.Contention)
			}
			if s, _ := readyOf(st); s != "True" {
				t.Errorf("Ready is %s, want True: unknown contention is no fault of the Provider", s)
			}
		})
	}
	t.Run("the read fails", func(t *testing.T) {
		clock := fake.NewClock(at(12, 0, 0))
		sl := newSlurm(clock, fakeslurm.Config{PrivateData: []string{"none"}})
		otherWaits(t, sl)
		f := &lineFaults{}
		e := newRealEnv(t, clock, sl, newFakeClient(t, "prov-a"), "prov-a", "user-a", withFairShare([]string{"none"}, f))
		if err := e.ctl.SyncStatus(e.ctx); err != nil {
			t.Fatal(err)
		}
		good := e.provStatus().Contention
		if good == nil || good.OthersWaiting != 1 {
			t.Fatalf("the first read: %+v, want 1 waiting", good)
		}
		f.fail(pendingLinePrefix, -1, slurm.ErrTransport)
		clock.Advance(30 * time.Second)
		if err := e.ctl.SyncStatus(e.ctx); err != nil {
			t.Fatal(err)
		}
		st := e.provStatus()
		if s, r := contentionCond(st); s != "True" || r != "ReadFailed" {
			t.Errorf("ContentionUnknown %s/%s after a failed read, want True/ReadFailed", s, r)
		}
		if st.Contention == nil || !st.Contention.ReadTime.Equal(&good.ReadTime) {
			t.Errorf("contention %+v after a failed read, want the last good one kept (read at %v)", st.Contention, good.ReadTime)
		}
		if s, _ := readyOf(st); s != "True" {
			t.Errorf("Ready is %s after a failed pending-queue read, want True", s)
		}
		f.clear()
		clock.Advance(30 * time.Second)
		if err := e.ctl.SyncStatus(e.ctx); err != nil {
			t.Fatal(err)
		}
		if s, r := contentionCond(e.provStatus()); s != "" {
			t.Errorf("ContentionUnknown %s/%s after a good read again, want it absent", s, r)
		}
	})
}

// A Provider without fairShare makes no pending-queue read, and has no contention and no ContentionUnknown.
func TestNoFairShareMakesNoPendingRead(t *testing.T) {
	clock := fake.NewClock(at(12, 0, 0))
	sl := newSlurm(clock, fakeslurm.Config{PrivateData: []string{"none"}})
	otherWaits(t, sl)
	e := newRealEnv(t, clock, sl, newFakeClient(t, "prov-a"), "prov-a", "user-a")
	for i := 0; i < 3; i++ {
		if err := e.ctl.SyncStatus(e.ctx); err != nil {
			t.Fatal(err)
		}
		clock.Advance(40 * time.Second)
	}
	st := e.provStatus()
	if n := pendingReads(sl); n != 0 || st.Contention != nil {
		t.Errorf("%d pending-queue reads and contention %+v without fairShare, want none", n, st.Contention)
	}
	if s, r := contentionCond(st); s != "" {
		t.Errorf("ContentionUnknown %s/%s without fairShare, want it absent", s, r)
	}
}

// No object and no log line holds the other login's user name, job ID or job name: only counts and times.
func TestThePendingReadKeepsNoUserNameJobIDOrJobName(t *testing.T) {
	clock := fake.NewClock(at(12, 0, 0))
	// A job ID no resourceVersion or time in the object can hold by chance.
	sl := newSlurm(clock, fakeslurm.Config{PrivateData: []string{"none"}, FirstJobID: 7734521})
	id := otherWaits(t, sl)
	var mu sync.Mutex
	var logs strings.Builder
	clock.Advance(61 * time.Minute)
	c := newFakeClient(t, "prov-a")
	e := newRealEnv(t, clock, sl, c, "prov-a", "user-a", withFairShare([]string{"none"}, nil), func(e *realEnv) {
		e.opts.Log = logging.NewLogrLogger(funcr.New(func(prefix, args string) {
			mu.Lock()
			defer mu.Unlock()
			logs.WriteString(prefix + " " + args + "\n")
		}, funcr.Options{Verbosity: 10}))
	})
	for i := 0; i < 3; i++ {
		if err := e.ctl.SyncStatus(e.ctx); err != nil {
			t.Fatal(err)
		}
		clock.Advance(40 * time.Second)
	}
	if e.provStatus().Contention == nil {
		t.Fatal("no contention written: the row needs a good read")
	}
	var p v1alpha1.Provider
	if err := c.Get(e.ctx, client.ObjectKey{Name: "prov-a"}, &p); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	logged := logs.String()
	mu.Unlock()
	for _, secret := range []string{otherLogin, otherJobName, strconv.Itoa(id)} {
		if strings.Contains(string(raw), secret) {
			t.Errorf("the Provider object holds %q: %s", secret, raw)
		}
		if strings.Contains(logged, secret) {
			t.Errorf("the controller logged %q", secret)
		}
	}
}

func readyOf(st v1alpha1.ProviderStatus) (status, reason string) {
	c := apimeta.FindStatusCondition(st.Conditions, v1alpha1.ConditionProviderReady)
	if c == nil {
		return "", ""
	}
	return string(c.Status), c.Reason
}
