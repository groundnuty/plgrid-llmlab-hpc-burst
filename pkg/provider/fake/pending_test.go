package fake

import (
	"context"
	"errors"
	"testing"
	"time"
)

// The fake's pending-queue read: one logged command, counts only, the same login never another user's, and a fault
// that leaves the listing alone.
func TestFakePendingReadIsCountsOnly(t *testing.T) {
	t0 := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	b := NewBatch(NewClock(t0), Config{})
	b.SetPending(
		PendingSince("other-a", 1, "Priority", t0.Add(-61*time.Minute)),
		PendingSince("other-b", 1, "QOSMaxGRESPerUser", t0.Add(-5*time.Hour)),
		PendingSince(FakeLogin, 1, "Priority", t0.Add(-2*time.Hour)),
	)
	w, err := b.ReadWaiting(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if w.Others != 1 || w.OldestSince == nil || !w.OldestSince.Equal(t0.Add(-61*time.Minute)) {
		t.Errorf("read %+v, want other-a alone, waiting since %v", w, t0.Add(-61*time.Minute))
	}
	if n := b.Count("squeue-pending"); n != 1 {
		t.Errorf("%d squeue-pending calls, want 1", n)
	}
	b.FailPendingReads(errors.New("injected"))
	if _, err := b.ReadWaiting(context.Background()); err == nil {
		t.Error("a failing read returned no error")
	}
	if err := b.Poll(context.Background()); err != nil {
		t.Errorf("the listing failed with the pending read's fault: %v", err)
	}
}
