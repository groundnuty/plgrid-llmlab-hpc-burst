package agent

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// unixServer serves h on a Unix socket in dir, named name, until the test ends, and counts the requests it took.
func unixServer(t *testing.T, dir, name string, h http.HandlerFunc) (socket string, hits *atomic.Int64) {
	t.Helper()
	socket = filepath.Join(dir, name)
	ln, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	hits = &atomic.Int64{}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		h(w, r)
	})}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	return socket, hits
}

// The test seam of the router's probe (HoldRouterProbeForTest): a hold keeps the probe through the listener from
// reaching it at all, and lets the watch's other read, the workers' health from the admin's /clusters, go on; it waits
// for a probe already in flight to end before it returns; and release lets the probe run again. Unheld, the probe is
// sent as before.
func TestHoldRouterProbeForTestHoldsOnlyTheProbe(t *testing.T) {
	dir, err := os.MkdirTemp("", "rps")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	entered, finish, handled := make(chan struct{}, 1), make(chan struct{}), make(chan struct{}, 1)
	var block atomic.Bool
	listener, probes := unixServer(t, dir, "listener.sock", func(w http.ResponseWriter, _ *http.Request) {
		if block.Load() {
			entered <- struct{}{}
			<-finish
			defer func() { handled <- struct{}{} }()
		}
		w.WriteHeader(http.StatusOK)
	})
	admin, reads := unixServer(t, dir, "admin.sock", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"cluster_statuses":[]}`))
	})
	ctx := context.Background()

	// Unheld: the probe is sent.
	if ok, probed := probeRouterUnlessHeld(ctx, listener); !ok || !probed || probes.Load() != 1 {
		t.Fatalf("unheld: ok %v, probed %v, %d probes reached the listener; want true, true, 1", ok, probed, probes.Load())
	}

	// Held: no probe reaches the listener, and the admin's /clusters is still read.
	release := HoldRouterProbeForTest()
	if ok, probed := probeRouterUnlessHeld(ctx, listener); ok || probed || probes.Load() != 1 {
		t.Errorf("held: ok %v, probed %v, %d probes reached the listener; want false, false, still 1", ok, probed, probes.Load())
	}
	before := reads.Load()
	_, _ = readClusters(ctx, admin)
	if reads.Load() != before+1 {
		t.Errorf("held: the admin's /clusters was read %d times, want %d: a hold must not stop the watch's reads", reads.Load()-before, 1)
	}

	// Released: the probe is sent again.
	release()
	if ok, probed := probeRouterUnlessHeld(ctx, listener); !ok || !probed || probes.Load() != 2 {
		t.Errorf("released: ok %v, probed %v, %d probes reached the listener; want true, true, 2", ok, probed, probes.Load())
	}

	// A hold set while a probe is in flight returns only after that probe has ended.
	block.Store(true)
	probeDone := make(chan struct{})
	go func() {
		defer close(probeDone)
		probeRouterUnlessHeld(ctx, listener)
	}()
	select {
	case <-entered:
	case <-time.After(time.Minute):
		t.Fatal("the probe never reached the listener")
	}
	held := make(chan func())
	go func() { held <- HoldRouterProbeForTest() }()
	// A hold that did not wait would return while the probe is still held in the listener. This negative check can
	// only pass a wrong seam on a slow machine, never fail a right one.
	select {
	case r := <-held:
		r()
		t.Fatal("the hold returned while a probe was in flight")
	case <-time.After(200 * time.Millisecond):
	}
	close(finish)
	var release2 func()
	select {
	case release2 = <-held:
	case <-time.After(time.Minute):
		t.Fatal("the hold did not return after the probe in flight ended")
	}
	defer release2()
	select {
	case <-handled:
	default:
		t.Error("the hold returned before the listener had answered the probe in flight")
	}
	<-probeDone
}
