package front

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/front/usage"
)

// clientKeySet is the client keys in force and the record of their reloads (HBEP-5, Request path
// step 1, amended 2026-12-29; HBEP-8, Usage records): the front re-reads clientKeysFile on SIGHUP,
// builds the new set whole with the loader it starts with, swaps it in atomically, and keeps the
// old set on any error, so a bad file never leaves it with no keys or with part of them.
//
// Reloads run one at a time, in run's one goroutine. The signals reach it through a channel of
// capacity 1, to which os/signal never blocks: a SIGHUP that arrives during a reload waits in the
// channel and makes one more reload after it, and signals that arrive together find the channel
// full and make that one reload, so the set in force is read from the file as it was after the
// last signal.
type clientKeySet struct {
	path string
	log  *slog.Logger
	now  func() time.Time
	// set is the set in force; the proxy reads it as each request arrives, so a request is checked
	// against the set in force when it arrives.
	set atomic.Pointer[ClientKeys]

	mu sync.Mutex
	h  keysHealth

	// beforeReload and idle, set by tests only: beforeReload runs at the start of each reload,
	// before the file is read, and may block it there; idle runs each time the loop waits for the
	// next signal with none pending.
	beforeReload func(attempt uint64)
	idle         func()
}

// keysHealth is /healthz's keys member (HBEP-8, Usage records). It never holds a key or an ID:
// LastError is the loader's problem in fixed words (KeysProblem).
type keysHealth struct {
	// Generation is 1 at the start, and one more for each reload that took.
	Generation uint64 `json:"generation"`
	// LoadedAt is when the set in force was loaded, in UTC.
	LoadedAt string `json:"loadedAt"`
	// Count is the keys in the set in force.
	Count int `json:"count"`
	// SHA256 is the sha256 of the file the set in force was loaded from (hex).
	SHA256 string `json:"sha256"`
	// Attempts is 0 at the start, and one more for each reload tried, whether or not it took.
	Attempts uint64 `json:"attempts"`
	// LastAttemptAt is when the last reload was tried, in UTC; empty before the first.
	LastAttemptAt string `json:"lastAttemptAt"`
	// LastAttemptSHA256 is the sha256 of the bytes the last attempt read (hex); empty before the
	// first, and for an attempt that read no bytes (a file refused before it was read).
	LastAttemptSHA256 string `json:"lastAttemptSha256"`
	// LastError is the last attempt's failure in fixed words; empty after one that took.
	LastError string `json:"lastError"`
}

// loadClientKeySet reads the keys at the start, through the same loader as each reload. A failure
// is the front's start failure, as before the reload existed.
func loadClientKeySet(path string, log *slog.Logger, now func() time.Time) (*clientKeySet, error) {
	keys, read, err := LoadClientKeys(path)
	if err != nil {
		return nil, err
	}
	s := &clientKeySet{path: path, log: log, now: now}
	s.set.Store(keys)
	s.h = keysHealth{Generation: 1, LoadedAt: usage.Time(now()), Count: keys.Count(), SHA256: read.SHA256}
	log.Info("client keys loaded", "generation", s.h.Generation, "count", s.h.Count, "sha256", s.h.SHA256)
	return s, nil
}

// current is the set in force.
func (s *clientKeySet) current() *ClientKeys { return s.set.Load() }

// health is a copy of the keys member.
func (s *clientKeySet) health() keysHealth {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.h
}

// reload is one attempt: the file read whole by the loader, and swapped in only if every check
// passed. On any error the set in force, its generation, loadedAt, count and sha256 stay as they
// are, and lastError says why in fixed words; the full error, which can name an id, is logged.
func (s *clientKeySet) reload() {
	s.mu.Lock()
	attempt := s.h.Attempts + 1
	s.mu.Unlock()
	if s.beforeReload != nil {
		s.beforeReload(attempt)
	}
	keys, read, err := LoadClientKeys(s.path)
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.h.Attempts = attempt
	s.h.LastAttemptAt = usage.Time(now)
	s.h.LastAttemptSHA256 = ""
	if read.Read {
		s.h.LastAttemptSHA256 = read.SHA256
	}
	if err != nil {
		s.h.LastError = string(ProblemOf(err))
		s.log.Error("client keys reload refused; the set in force stays", "generation", s.h.Generation, "attempt", attempt,
			"problem", s.h.LastError, "error", err.Error())
		return
	}
	s.set.Store(keys)
	s.h.Generation++
	s.h.LoadedAt, s.h.Count, s.h.SHA256, s.h.LastError = usage.Time(now), keys.Count(), read.SHA256, ""
	s.log.Info("client keys reloaded", "generation", s.h.Generation, "attempt", attempt, "count", s.h.Count, "sha256", s.h.SHA256)
}

// run reloads once for each signal it takes from hup, one reload at a time, until ctx ends. It
// raises no Event: each reload is logged with its generation (HBEP-10).
func (s *clientKeySet) run(ctx context.Context, hup <-chan os.Signal) {
	for {
		select {
		case <-hup:
			s.reload()
			continue
		default:
		}
		if s.idle != nil {
			s.idle()
		}
		select {
		case <-ctx.Done():
			return
		case <-hup:
			s.reload()
		}
	}
}

// drainSignals empties hup without blocking: a SIGHUP that arrived before the first read is folded
// into it, which reads the file as it is after that signal.
func drainSignals(hup <-chan os.Signal) {
	for {
		select {
		case <-hup:
		default:
			return
		}
	}
}
