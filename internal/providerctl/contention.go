package providerctl

import (
	"context"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/slurm"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/provider"
)

// The pending-queue read in the status loop (HBEP-4, The Slurm dialect, The pending queue; Provider status,
// contention). Only a Provider with fairShare reads, and only on a platform whose privateData is measured and does
// not list jobs; the read keeps its own clock, one per poll interval. Only counts and times reach the status, and
// nothing of the read is logged.

// contentionMode is what a pass does with the status's contention and ContentionUnknown.
type contentionMode int

const (
	// contentionLeave: the profile could not be read, so nothing is known about the setting: the status stays.
	contentionLeave contentionMode = iota
	// contentionOff: the Provider has no fairShare: no read, no contention, no condition.
	contentionOff
	// contentionUnknown: no good read can be trusted (ContentionUnknown, with reason and message).
	contentionUnknown
	// contentionKnown: the last read was good; read says whether this pass made one (waiting, at).
	contentionKnown
)

type contentionPass struct {
	mode            contentionMode
	reason, message string
	read            bool
	waiting         provider.Waiting
	at              time.Time
}

// contentionState is the status loop's memory of the read: when it was last tried, its error, and the last good read's
// aggregates and time. A good read is applied at every pass until the next one, so a status write that fails, or a pass
// in between, can't leave the condition cleared over an older contention: the status follows the memory, level-triggered.
type contentionState struct {
	last    time.Time
	err     error
	ok      bool
	waiting provider.Waiting
	at      time.Time
}

// readContention decides this pass's contention, making the read when it is due. v and p are the pass's validated
// settings and Platform; cfgErr is the profile's error.
func (l *statusLoop) readContention(ctx context.Context, v slurm.Validated, p Platform, cfgErr error) contentionPass {
	if cfgErr != nil || p == nil {
		return contentionPass{mode: contentionLeave}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if v.Settings.FairShare == nil {
		l.cont = contentionState{}
		return contentionPass{mode: contentionOff}
	}
	if reason, msg := provider.ContentionUnknowable(v.Profile.Spec); reason != "" {
		l.cont = contentionState{} // a platform that becomes readable is read at once
		return contentionPass{mode: contentionUnknown, reason: reason, message: msg}
	}
	now := l.s.o.Clock.Now()
	cp := contentionPass{mode: contentionKnown}
	if provider.ContentionReadDue(l.cont.last, now, l.s.o.PollInterval) {
		l.cont.last = now
		w, err := p.ReadWaiting(ctx)
		l.cont.err = err
		if err == nil {
			l.cont.ok, l.cont.waiting, l.cont.at = true, w, now
		}
	}
	if l.cont.ok && l.cont.err == nil {
		cp.read, cp.waiting, cp.at = true, l.cont.waiting, l.cont.at
	}
	if l.cont.err != nil {
		return contentionPass{mode: contentionUnknown, reason: v1alpha1.ReasonReadFailed,
			message: "the last pending-queue read failed: " + truncate(l.cont.err.Error()) + "; contention is unknown and the fair-share cap is not applied"}
	}
	return cp
}

// applyContention writes cp into the status: the contention and the ContentionUnknown condition.
func applyContention(st *v1alpha1.ProviderStatus, cp contentionPass, set func(string, metav1.ConditionStatus, string, string)) {
	switch cp.mode {
	case contentionOff:
		apimeta.RemoveStatusCondition(&st.Conditions, v1alpha1.ConditionContentionUnknown)
		st.Contention = nil
	case contentionUnknown:
		set(v1alpha1.ConditionContentionUnknown, metav1.ConditionTrue, cp.reason, cp.message)
		if cp.reason != v1alpha1.ReasonReadFailed {
			st.Contention = nil // no read is made: nothing of an earlier read stands
		}
	case contentionKnown:
		if !cp.read {
			return // no good read yet: nothing known to write
		}
		apimeta.RemoveStatusCondition(&st.Conditions, v1alpha1.ConditionContentionUnknown)
		st.Contention, _ = provider.NextContention(st.Contention, cp.waiting, cp.at)
	}
}
