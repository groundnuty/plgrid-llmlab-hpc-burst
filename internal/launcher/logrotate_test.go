package launcher

// HBEP-11's "Log rotation and prune" test plan, its rotation rows (beta; #834; amended 2026-12-29). Every
// expectation is the test's own: a log's lines are written by the test, their indices and bytes kept by
// it, and each rotated file's content is compared with what the test wrote, never with what the rotator
// says it copied.

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

const (
	testKiB = int64(1) << 10
	testMiB = int64(1) << 20
	testGiB = int64(1) << 30
)

// fakeSpace stands in for the file system's free space and size: f gives both for the n-th ask, from 1.
type fakeSpace struct {
	mu    sync.Mutex
	calls int
	f     func(call int) (free, total int64)
}

func (s *fakeSpace) space(string) (int64, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	free, total := s.f(s.calls)
	return free, total, nil
}

func (s *fakeSpace) asked() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// plenty is a file system of 2 TiB with 1 TiB free: far above any floor.
func plenty() *fakeSpace {
	return &fakeSpace{f: func(int) (int64, int64) { return 1 << 40, 2 << 40 }}
}

func fixedClock(t time.Time) func() time.Time { return func() time.Time { return t } }

var rotationT0 = time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)

// numbered is n lines "line <i>\n", i from first, each 15 bytes.
func numbered(first, n int) []byte {
	var b bytes.Buffer
	for i := first; i < first+n; i++ {
		fmt.Fprintf(&b, "line %09d\n", i)
	}
	return b.Bytes()
}

func writeFile(t *testing.T, path string, b []byte) {
	t.Helper()
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

func appendTo(t *testing.T, path string, b []byte) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Write(b); err != nil {
		t.Fatal(err)
	}
}

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// gunzip reads a gzipped file whole; it fails the test on a file that is not one whole gzip stream.
func gunzip(t *testing.T, path string) []byte {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	b, err := io.ReadAll(zr)
	if err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	return b
}

// rotatedFiles is the files named <log>.*.gz in dir, by a glob of the test's own; temps is the ones
// named <log>.*.gz.tmp.
func rotatedFiles(t *testing.T, dir, log string) []string {
	t.Helper()
	m, err := filepath.Glob(filepath.Join(dir, log+".*.gz"))
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func temps(t *testing.T, dir string) []string {
	t.Helper()
	m, err := filepath.Glob(filepath.Join(dir, "*.tmp"))
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// TestLogRotationFiguresAreHBEP11s: the figures and the logs, typed from HBEP-11 (Single-user host,
// rotates every process log): 100 MiB, every 5 minutes, a floor of the larger of 256 MiB and 1%, 1 MiB
// after the last newline copied whole, at most three extra passes stopping under 64 KiB, five kept, and
// the eight process logs by name, never audit.log.
func TestLogRotationFiguresAreHBEP11s(t *testing.T) {
	r := logRotator{}.filled(io.Discard)
	if r.cap != 104857600 || r.floorMin != 268435456 || r.floorDivisor != 100 || r.tailWhole != 1048576 ||
		r.passSmall != 65536 || r.extraPasses != 3 || r.keep != 5 || logRotateEvery != 5*time.Minute {
		t.Errorf("figures cap %d, floor %d and 1/%d, tail %d, small pass %d, extra passes %d, keep %d, every %s",
			r.cap, r.floorMin, r.floorDivisor, r.tailWhole, r.passSmall, r.extraPasses, r.keep, logRotateEvery)
	}
	want := []string{"k3s.log", "supervisor.log", "controller.log", "front.log", "relaykeeper.log", "eventlog.log", "frps.log", "frps-bulk.log"}
	if got := ProcessLogs(); !slices.Equal(got, want) {
		t.Errorf("ProcessLogs() = %v, want %v", got, want)
	}
	if got := supervisedLogs(); !slices.Equal(got, want[1:]) {
		t.Errorf("supervisedLogs() = %v, want %v", got, want[1:])
	}
	// Each supervised process writes the log of its own name (the runner opens childLog(name)).
	l := layout{dir: "/st"}
	for _, n := range []string{controllerEntryName, frontEntryName, keeperEntryName, eventLogEntryName, frpsEntryName, frpsBulkEntryName} {
		if !slices.Contains(want, filepath.Base(l.childLog(n))) {
			t.Errorf("the supervised %s writes %s, which is not a process log", n, l.childLog(n))
		}
	}
	if got := RotatedLogName("k3s.log", time.Date(2026, 12, 29, 11, 2, 3, 0, time.FixedZone("x", 3600)), 1); got != "k3s.log.20261229T100203Z.gz" {
		t.Errorf("RotatedLogName = %q, want the UTC time k3s.log.20261229T100203Z.gz", got)
	}
	if got := RotatedLogName("frps.log", rotationT0, 3); got != "frps.log.20261229T100000Z-3.gz" {
		t.Errorf("RotatedLogName with n 3 = %q", got)
	}
}

// TestRotationKeepsEveryLineOfAContinuousWriter: a writer appends numbered lines through its own O_APPEND
// descriptor without pause, before, during and after the rotation of its log past a small cap. Every line
// it wrote is in the rotated copy or in the live log, but for those written between the moment the last
// pass read the log's size and the truncate, a window the test bounds by the writer's own count at those
// two moments (the rotator's hooks). The rotated copy holds no broken line, the live log starts with a
// whole line at offset 0, no line is in both, and the writer never sees an error. It fails a rotation that
// renames the log (the writer's later lines would be in neither file), one that truncates before it has
// copied, and one that copies past the size it read.
func TestRotationKeepsEveryLineOfAContinuousWriter(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "k3s.log")
	w, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	var written atomic.Int64 // lines whose write has returned
	var werr atomic.Value
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for i := int64(0); ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := fmt.Fprintf(w, "line %09d\n", i); err != nil {
				werr.Store(err)
				return
			}
			written.Store(i + 1)
		}
	}()
	defer func() {
		select {
		case <-stopped:
		default:
			close(stop)
			<-stopped
		}
	}()
	const testCap = 256 << 10
	waitFor(t, "the log to pass the cap", func() bool { fi, err := os.Stat(path); return err == nil && fi.Size() > testCap })

	// From the second pass on, each pass waits until the writer has written more lines since the first pass
	// read the size, so the writer is known to write during the rotation however the goroutines are scheduled.
	var atFirstSize, atLastSize, atTruncate int64
	r := logRotator{cap: testCap, space: plenty(), now: fixedClock(rotationT0),
		beforeSize: func(pass int) {
			if pass == 1 {
				atFirstSize = written.Load()
			} else {
				waitFor(t, "the writer to write during the rotation", func() bool { return written.Load() > atFirstSize+100 })
			}
			atLastSize = written.Load()
		},
		afterTruncate: func() { atTruncate = written.Load() }}.filled(io.Discard)
	atStart := written.Load()
	rot, err := r.rotate(context.Background(), path, false)
	if err != nil || rot == nil {
		t.Fatalf("rotate = %+v, %v", rot, err)
	}
	if atTruncate <= atStart {
		t.Fatalf("the writer wrote no line during the rotation (%d lines before, %d at the truncate): the test proves nothing", atStart, atTruncate)
	}
	waitFor(t, "the writer to go on after the truncate", func() bool { return written.Load() > atTruncate+1000 })
	close(stop)
	<-stopped
	if e := werr.Load(); e != nil {
		t.Fatalf("the writer saw an error: %v", e)
	}
	total := written.Load()

	files := rotatedFiles(t, dir, "k3s.log")
	if len(files) != 1 || filepath.Base(files[0]) != "k3s.log.20261229T100000Z.gz" {
		t.Fatalf("rotated files %v, want k3s.log.20261229T100000Z.gz", files)
	}
	gz := gunzip(t, files[0])
	live := readFile(t, path)
	if !bytes.HasPrefix(live, []byte("line ")) {
		t.Fatalf("the live log does not start with a whole line at offset 0: %q", live[:min(len(live), 32)])
	}
	parse := func(what string, b []byte) []int64 {
		if len(b) > 0 && b[len(b)-1] != '\n' {
			t.Fatalf("%s ends with a broken line", what)
		}
		var out []int64
		for _, l := range strings.Split(strings.TrimSuffix(string(b), "\n"), "\n") {
			if l == "" {
				continue
			}
			n, err := strconv.ParseInt(strings.TrimPrefix(l, "line "), 10, 64)
			if !strings.HasPrefix(l, "line ") || len(l) != 14 || err != nil {
				t.Fatalf("%s holds a broken line %q", what, l)
			}
			out = append(out, n)
		}
		return out
	}
	inGz, inLive := parse("the rotated copy", gz), parse("the live log", live)
	for i, n := range inGz {
		if n != int64(i) {
			t.Fatalf("the rotated copy's line %d is line %d: a line is missing or doubled before the window", i, n)
		}
	}
	if len(inLive) == 0 {
		t.Fatal("the live log holds no line")
	}
	for i, n := range inLive {
		if n != inLive[0]+int64(i) {
			t.Fatalf("the live log's lines are not consecutive at %d: %d after %d", i, n, inLive[0])
		}
	}
	a, b := int64(len(inGz)), inLive[0] // the lines lost are [a, b)
	if last := inLive[len(inLive)-1]; last != total-1 {
		t.Errorf("the live log ends at line %d, the writer wrote %d lines", last, total)
	}
	switch {
	case b < a:
		t.Errorf("lines %d to %d are in both files", b, a-1)
	case a < atLastSize:
		t.Errorf("the rotated copy ends at line %d, but every line up to %d was written before the last pass read the size", a, atLastSize)
	case b > atTruncate+1:
		t.Errorf("the live log starts at line %d, but every line after %d was written after the truncate", b, atTruncate)
	}
	if rot.Rotated != a*15 {
		t.Errorf("recorded %d bytes rotated, the copy holds %d lines of 15 bytes", rot.Rotated, a)
	}
	if rot.Appended > (b-a)*15 {
		t.Errorf("recorded %d bytes appended during the last pass, more than the %d lines lost", rot.Appended, b-a)
	}
	t.Logf("%d passes, %d lines rotated, %d lost in the window (%d at the last size read, %d at the truncate), %d in the live log", rot.Passes, a, b-a, atLastSize, atTruncate, len(inLive))
}

// waitFor polls cond every 5 ms for up to 30 s.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(30 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// TestRotationAbortsAtTheFloorDuringTheCopy: a fake file system whose free space drops under the floor
// once the copy has begun, when the temporary file already holds bytes, while a writer keeps appending to
// the log at every ask. The copy aborts: the temporary file is removed, no rotated file is made, and the
// log is byte for byte what was written, still growing. It fails a rotation that checks the space only
// before it starts. With 100 GiB the floor is 1% (1 GiB, not 256 MiB): 2 GiB free starts it.
func TestRotationAbortsAtTheFloorDuringTheCopy(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "controller.log")
	want := numbered(0, 20000) // 300,000 bytes
	writeFile(t, path, want)
	tmpHeld := false
	sp := &fakeSpace{}
	sp.f = func(call int) (int64, int64) {
		late := []byte(fmt.Sprintf("late %09d\n", call)) // a writer that goes on writing
		appendTo(t, path, late)
		want = append(want, late...)
		if call < 4 {
			return 2 * testGiB, 100 * testGiB // the start's check and the first chunks: above the 1 GiB floor
		}
		for _, p := range temps(t, dir) {
			if fi, err := os.Stat(p); err == nil && fi.Size() > 0 {
				tmpHeld = true
			}
		}
		return testGiB - 1, 100 * testGiB
	}
	r := logRotator{cap: 64 << 10, spaceEvery: 16 << 10, space: sp, now: fixedClock(rotationT0)}.filled(io.Discard)
	rot, err := r.rotate(context.Background(), path, false)
	if err == nil || rot != nil || !strings.Contains(err.Error(), "under the floor") {
		t.Fatalf("rotate = %+v, %v; want a skip at the floor", rot, err)
	}
	if !tmpHeld || sp.asked() < 4 {
		t.Fatalf("the free space dropped after %d asks with the temporary file holding bytes %v: the drop was not during the copy", sp.asked(), tmpHeld)
	}
	if ts, gz := temps(t, dir), rotatedFiles(t, dir, "controller.log"); len(ts) != 0 || len(gz) != 0 {
		t.Errorf("left temporary files %v and rotated files %v", ts, gz)
	}
	if got := readFile(t, path); !bytes.Equal(got, want) {
		t.Errorf("the log is not intact: %d bytes, want the %d written", len(got), len(want))
	}
}

// TestRotationStartsOnlyAboveTheFloor: the floor is the larger of 256 MiB and 1% of the file system,
// and a rotation starts only when the free space is above it. Below it, nothing is made and the log is
// untouched; the free space is asked once. The cases: 900 MiB free of 100 GiB (under its 1 GiB floor
// though above 256 MiB), 256 MiB of 10 GiB (at the floor, not above it), and 300 MiB of 10 GiB, which
// starts. It fails a floor of 256 MiB alone, of 1% alone, and a check of free >= floor.
func TestRotationStartsOnlyAboveTheFloor(t *testing.T) {
	for _, c := range []struct {
		name        string
		free, total int64
		starts      bool
	}{
		{"900 MiB free of 100 GiB, under 1%", 900 * testMiB, 100 * testGiB, false},
		{"256 MiB free of 10 GiB, at the floor", 256 * testMiB, 10 * testGiB, false},
		{"300 MiB free of 10 GiB", 300 * testMiB, 10 * testGiB, true},
		{"2 GiB free of 100 GiB", 2 * testGiB, 100 * testGiB, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "front.log")
			content := numbered(0, 10000)
			writeFile(t, path, content)
			sp := &fakeSpace{f: func(int) (int64, int64) { return c.free, c.total }}
			r := logRotator{cap: 64 << 10, space: sp, now: fixedClock(rotationT0)}.filled(io.Discard)
			rot, err := r.rotate(context.Background(), path, false)
			if c.starts {
				if err != nil || rot == nil {
					t.Fatalf("rotate = %+v, %v; want a rotation", rot, err)
				}
				return
			}
			if err == nil || rot != nil || !strings.Contains(err.Error(), "not above the floor") {
				t.Fatalf("rotate = %+v, %v; want a skip under the floor", rot, err)
			}
			if sp.asked() != 1 {
				t.Errorf("the free space was asked %d times; a rotation under the floor stops at the first", sp.asked())
			}
			if ts, gz := temps(t, dir), rotatedFiles(t, dir, "front.log"); len(ts) != 0 || len(gz) != 0 {
				t.Errorf("made temporary files %v and rotated files %v", ts, gz)
			}
			if got := readFile(t, path); !bytes.Equal(got, content) {
				t.Error("the log changed")
			}
		})
	}
}

// failingWriter passes left bytes and then fails every write with ENOSPC.
type failingWriter struct {
	w      io.Writer
	left   int64
	failed bool
}

func (f *failingWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > f.left {
		n, _ := f.w.Write(p[:f.left])
		f.left, f.failed = 0, true
		return n, syscall.ENOSPC
	}
	f.left -= int64(len(p))
	return f.w.Write(p)
}

// TestRotationWriteFailureLeavesTheLogWhole: the temporary file's writes fail with ENOSPC after 1,000
// bytes, midway through a copy of incompressible lines. The log is not truncated, byte for byte, and
// neither a rotated nor a temporary file is left.
func TestRotationWriteFailureLeavesTheLogWhole(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "frps.log")
	rnd := rand.New(rand.NewSource(1))
	var content bytes.Buffer
	for content.Len() < 400<<10 {
		fmt.Fprintf(&content, "%016x%016x%016x\n", rnd.Uint64(), rnd.Uint64(), rnd.Uint64())
	}
	writeFile(t, path, content.Bytes())
	var fw *failingWriter
	r := logRotator{cap: 64 << 10, space: plenty(), now: fixedClock(rotationT0),
		wrap: func(w io.Writer) io.Writer { fw = &failingWriter{w: w, left: 1000}; return fw }}.filled(io.Discard)
	rot, err := r.rotate(context.Background(), path, false)
	if err == nil || rot != nil || !strings.Contains(err.Error(), "no space left") {
		t.Fatalf("rotate = %+v, %v; want a skip for the failed write", rot, err)
	}
	if fw == nil || !fw.failed {
		t.Fatal("the write never failed: the test proves nothing")
	}
	if ts, gz := temps(t, dir), rotatedFiles(t, dir, "frps.log"); len(ts) != 0 || len(gz) != 0 {
		t.Errorf("left temporary files %v and rotated files %v", ts, gz)
	}
	if got := readFile(t, path); !bytes.Equal(got, content.Bytes()) {
		t.Error("the log changed")
	}
}

// TestRotationKeepsLinesWhole: lines of 5,000 bytes, which straddle pages, end in a line half written.
// The rotated file holds the whole lines only, and the half line, which follows the last newline by less
// than 1 MiB, is what is lost: the record says so. A log with no newline at all (a progress stream) and
// more than 1 MiB is rotated whole. A rotation before a start copies the unterminated tail too. And a log
// whose only bytes are a line under 1 MiB with no newline is left alone: no empty rotated file, no
// truncate.
func TestRotationKeepsLinesWhole(t *testing.T) {
	long := func(n int) []byte {
		var b bytes.Buffer
		for i := 0; i < n; i++ {
			b.WriteString(fmt.Sprintf("%05d ", i) + strings.Repeat("x", 4993) + "\n") // 5,000 bytes
		}
		return b.Bytes()
	}
	t.Run("a half-written line", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "front.log")
		whole, half := long(30), []byte("00030 "+strings.Repeat("y", 2000))
		writeFile(t, path, append(slices.Clone(whole), half...))
		r := logRotator{cap: 64 << 10, space: plenty(), now: fixedClock(rotationT0)}.filled(io.Discard)
		rot, err := r.rotate(context.Background(), path, false)
		if err != nil || rot == nil {
			t.Fatalf("rotate = %+v, %v", rot, err)
		}
		files := rotatedFiles(t, dir, "front.log")
		if len(files) != 1 {
			t.Fatalf("rotated files %v", files)
		}
		if got := gunzip(t, files[0]); !bytes.Equal(got, whole) {
			t.Errorf("the rotated file holds %d bytes, ending %q; want the 30 whole lines", len(got), got[max(0, len(got)-20):])
		}
		if rot.Appended != int64(len(half)) {
			t.Errorf("recorded %d bytes not kept, want the half line's %d", rot.Appended, len(half))
		}
		if got := readFile(t, path); len(got) != 0 {
			t.Errorf("the live log holds %d bytes after the truncate", len(got))
		}
	})
	t.Run("no newline at all", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "eventlog.log")
		content := bytes.Repeat([]byte("."), int(2*testMiB+1))
		writeFile(t, path, content)
		r := logRotator{cap: 64 << 10, space: plenty(), now: fixedClock(rotationT0)}.filled(io.Discard)
		if rot, err := r.rotate(context.Background(), path, false); err != nil || rot == nil {
			t.Fatalf("rotate = %+v, %v", rot, err)
		}
		files := rotatedFiles(t, dir, "eventlog.log")
		if len(files) != 1 || !bytes.Equal(gunzip(t, files[0]), content) {
			t.Fatalf("rotated files %v: want one holding the whole stream", files)
		}
	})
	t.Run("before a start, the unterminated tail", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "k3s.log")
		content := append(long(20), []byte("a line k3s had half written when it was killed")...)
		writeFile(t, path, content)
		r := logRotator{cap: 64 << 10, space: plenty(), now: fixedClock(rotationT0)}.filled(io.Discard)
		if rot, err := r.rotate(context.Background(), path, true); err != nil || rot == nil {
			t.Fatalf("rotate = %+v, %v", rot, err)
		}
		files := rotatedFiles(t, dir, "k3s.log")
		if len(files) != 1 || !bytes.Equal(gunzip(t, files[0]), content) {
			t.Fatalf("rotated files %v: want one holding the log whole, its tail included", files)
		}
	})
	t.Run("nothing to copy", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "relaykeeper.log")
		content := bytes.Repeat([]byte("p"), 100<<10) // over the cap, under 1 MiB, no newline
		writeFile(t, path, content)
		r := logRotator{cap: 64 << 10, space: plenty(), now: fixedClock(rotationT0)}.filled(io.Discard)
		if rot, err := r.rotate(context.Background(), path, false); err != nil || rot != nil {
			t.Fatalf("rotate = %+v, %v; want nothing done", rot, err)
		}
		if ts, gz := temps(t, dir), rotatedFiles(t, dir, "relaykeeper.log"); len(ts) != 0 || len(gz) != 0 {
			t.Errorf("made temporary files %v and rotated files %v", ts, gz)
		}
		if got := readFile(t, path); !bytes.Equal(got, content) {
			t.Error("the log changed")
		}
	})
}

// TestRotationOfAWriterFasterThanGzip: a writer that appends 102,400 bytes during every pass is faster
// than any pass can copy: the passes stop after the third extra one, and the loss recorded is what it
// appended during that last pass, 102,400 bytes, which are in neither file. A writer that appends 10,200
// bytes per pass stops the passes after the first extra one, which copies under 64 KiB, with 10,200 lost.
func TestRotationOfAWriterFasterThanGzip(t *testing.T) {
	for _, c := range []struct {
		name       string
		perPass    int // lines of 100 bytes appended during each pass
		wantPasses int
	}{{"faster than gzip", 1024, 4}, {"a quiet writer", 102, 2}} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "controller.log")
			first := numbered(0, 10000)
			writeFile(t, path, first)
			var appends [][]byte
			r := logRotator{cap: 64 << 10, space: plenty(), now: fixedClock(rotationT0),
				onPass: func(pass int, _, _ int64) {
					var b bytes.Buffer
					for i := 0; i < c.perPass; i++ {
						fmt.Fprintf(&b, "pass %d line %05d %s\n", pass, i, strings.Repeat("z", 81)) // 100 bytes
					}
					appends = append(appends, b.Bytes())
					appendTo(t, path, b.Bytes())
				}}.filled(io.Discard)
			rot, err := r.rotate(context.Background(), path, false)
			if err != nil || rot == nil {
				t.Fatalf("rotate = %+v, %v", rot, err)
			}
			per := int64(c.perPass * 100)
			if rot.Passes != c.wantPasses || rot.Appended != per || rot.Rotated != int64(len(first))+int64(c.wantPasses-1)*per {
				t.Errorf("passes %d, appended %d, rotated %d; want %d passes, %d appended, %d rotated",
					rot.Passes, rot.Appended, rot.Rotated, c.wantPasses, per, int64(len(first))+int64(c.wantPasses-1)*per)
			}
			want := slices.Clone(first)
			for _, a := range appends[:c.wantPasses-1] {
				want = append(want, a...)
			}
			files := rotatedFiles(t, dir, "controller.log")
			if len(files) != 1 || !bytes.Equal(gunzip(t, files[0]), want) {
				t.Errorf("rotated files %v: want one holding the first bytes and the appends of the first %d passes", files, c.wantPasses-1)
			}
			if got := readFile(t, path); len(got) != 0 {
				t.Errorf("the live log holds %d bytes", len(got))
			}
		})
	}
}

// TestRotationKeepsFiveFiles: six rotations a minute apart leave five rotated files, the oldest removed,
// by their names' times; each holds its own rotation's bytes. Two rotations in the same second make
// <time>.gz and <time>-2.gz. Names are typed here, never made by RotatedLogName.
func TestRotationKeepsFiveFiles(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "supervisor.log")
	now := rotationT0
	r := logRotator{cap: 1 << 10, space: plenty(), now: func() time.Time { return now }}.filled(io.Discard)
	for i := 1; i <= 6; i++ {
		writeFile(t, path, bytes.Repeat([]byte(fmt.Sprintf("rotation %d\n", i)), 200))
		if rot, err := r.rotate(context.Background(), path, true); err != nil || rot == nil {
			t.Fatalf("rotation %d: %+v, %v", i, rot, err)
		}
		now = now.Add(time.Minute)
	}
	want := []string{"supervisor.log.20261229T100100Z.gz", "supervisor.log.20261229T100200Z.gz", "supervisor.log.20261229T100300Z.gz",
		"supervisor.log.20261229T100400Z.gz", "supervisor.log.20261229T100500Z.gz"}
	var got []string
	for _, p := range rotatedFiles(t, dir, "supervisor.log") {
		got = append(got, filepath.Base(p))
	}
	if !slices.Equal(got, want) {
		t.Fatalf("rotated files %v, want %v", got, want)
	}
	for i, n := range want {
		if b := gunzip(t, filepath.Join(dir, n)); !bytes.HasPrefix(b, []byte(fmt.Sprintf("rotation %d\n", i+2))) {
			t.Errorf("%s holds %q", n, b[:min(len(b), 20)])
		}
	}

	same := t.TempDir()
	p2 := filepath.Join(same, "frps.log")
	r2 := logRotator{cap: 1 << 10, space: plenty(), now: fixedClock(rotationT0)}.filled(io.Discard)
	for i := 0; i < 2; i++ {
		writeFile(t, p2, bytes.Repeat([]byte("x\n"), 1000))
		if rot, err := r2.rotate(context.Background(), p2, true); err != nil || rot == nil {
			t.Fatalf("same second, rotation %d: %+v, %v", i, rot, err)
		}
	}
	var names []string
	for _, p := range rotatedFiles(t, same, "frps.log") {
		names = append(names, filepath.Base(p))
	}
	if want := []string{"frps.log.20261229T100000Z-2.gz", "frps.log.20261229T100000Z.gz"}; !slices.Equal(names, want) {
		t.Errorf("same second: %v, want %v", names, want)
	}
}

// TestLaunchRotatesK3sLogBeforeK3sStarts: launch, the one start of k3s (up, up --resume and upgrade),
// rotates a k3s.log larger than the cap before it starts its writer. The stand-in k3s, a shell script run
// as the verified binary, writes the size of its standard output, the log, as it starts: 0, so the
// rotation came first. The rotated file holds the old log whole, its unterminated tail included; the live
// log holds the stand-in's one line; supervisor.log records the rotation; and the stale temporary files of
// earlier rotations are gone.
func TestLaunchRotatesK3sLogBeforeK3sStarts(t *testing.T) {
	l, err := newLayout(shortDir(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(l.logDir(), 0o700); err != nil {
		t.Fatal(err)
	}
	old := append(numbered(0, 20000), []byte("the last line, half written")...)
	writeFile(t, l.logFile(), old)
	for _, stale := range []string{"k3s.log.20261228T000000Z.gz.tmp", "frps.log.20261228T000000Z.gz.tmp"} {
		writeFile(t, filepath.Join(l.logDir(), stale), []byte("stale"))
	}
	startLogRotation = &logRotator{cap: 64 << 10, space: plenty(), now: fixedClock(rotationT0)}
	t.Cleanup(func() { startLogRotation = nil })

	script := filepath.Join(t.TempDir(), "k3s")
	writeFile(t, script, []byte("#!/bin/sh\ns=$(stat -L -c %s /proc/$$/fd/1)\necho \"size at start: $s\"\n"))
	if err := os.Chmod(script, 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(script)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	h, err := launch(launchSpec{l: l, bin: Binary{Path: script, file: f}})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	waitFor(t, "the stand-in k3s to exit", func() bool { gone, err := h.exited(); return err == nil && gone })

	if got := string(readFile(t, l.logFile())); got != "size at start: 0\n" {
		t.Errorf("the live log is %q, want the stand-in's line at a log of size 0", got)
	}
	files := rotatedFiles(t, l.logDir(), "k3s.log")
	if len(files) != 1 || filepath.Base(files[0]) != "k3s.log.20261229T100000Z.gz" || !bytes.Equal(gunzip(t, files[0]), old) {
		t.Fatalf("rotated files %v: want k3s.log.20261229T100000Z.gz holding the old log whole", files)
	}
	if rec := string(readFile(t, l.supervisorLog())); !strings.Contains(rec, "log rotation: k3s.log: "+strconv.Itoa(len(old))+" bytes rotated into k3s.log.20261229T100000Z.gz") {
		t.Errorf("supervisor.log does not record the rotation:\n%s", rec)
	}
	if ts := temps(t, l.logDir()); len(ts) != 0 {
		t.Errorf("stale temporary files left: %v", ts)
	}
}

// TestStartSupervisorRotatesItsLogsBeforeItStarts: startSupervisor, the one start of the supervisor (up
// and upgrade), rotates supervisor.log and its children's logs larger than the cap before the supervisor
// starts. The supervisor's first line ("supervisor pid ... waits for the launcher") is in the live log and
// not in the rotated one, which holds the old log byte for byte; so does controller.log's.
func TestStartSupervisorRotatesItsLogsBeforeItStarts(t *testing.T) {
	f := newCtlFixture(t, Front{})
	k3s := startBystander(t, "sleep", "300")
	k3sRec, err := newRec("k3s", k3s.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	f.st.Procs = []ProcRec{k3sRec}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(superviseEnv, f.l.dir)
	stopOnExit(t, f)
	oldSup, oldCtl := numbered(0, 10000), numbered(50000, 10000)
	writeFile(t, f.l.supervisorLog(), oldSup)
	writeFile(t, f.l.childLog(controllerEntryName), oldCtl)
	startLogRotation = &logRotator{cap: 64 << 10, space: plenty(), now: fixedClock(rotationT0)}
	t.Cleanup(func() { startLogRotation = nil })
	if err := startSupervisor(context.Background(), f.l, f.st, []string{self}, 30*time.Second, testLog{t}); err != nil {
		t.Fatal(err)
	}
	for log, old := range map[string][]byte{"supervisor.log": oldSup, "controller.log": oldCtl} {
		files := rotatedFiles(t, f.l.logDir(), log)
		if len(files) != 1 || !bytes.Equal(gunzip(t, files[0]), old) {
			t.Errorf("%s: rotated files %v, want one holding the old log byte for byte", log, files)
		}
	}
	live := string(readFile(t, f.l.supervisorLog()))
	if !strings.Contains(live, "waits for the launcher") || strings.Contains(live, "line 000000000") {
		t.Errorf("the live supervisor.log is not the new supervisor's alone:\n%s", live)
	}
}

// TestSuperviseRotatesTheLogsOnItsCheck: the supervisor checks the process logs on its interval (here
// 50 ms for HBEP-11's 5 minutes) and rotates a k3s.log larger than the cap, which it does not write,
// recording the rotation in its own log. It fails a rotator that nothing calls.
func TestSuperviseRotatesTheLogsOnItsCheck(t *testing.T) {
	f := newCtlFixture(t, Front{})
	old := numbered(0, 10000)
	writeFile(t, f.l.logFile(), old)
	log := &syncBuffer{}
	stop := f.supervise(SuperviseOptions{Log: log, logRotateEvery: 50 * time.Millisecond,
		logRotation: &logRotator{cap: 64 << 10, space: plenty(), now: fixedClock(rotationT0)}})
	waitFor(t, "the supervisor to rotate k3s.log", func() bool { return len(rotatedFiles(t, f.l.logDir(), "k3s.log")) == 1 })
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	files := rotatedFiles(t, f.l.logDir(), "k3s.log")
	if !bytes.Equal(gunzip(t, files[0]), old) {
		t.Error("the rotated k3s.log does not hold the old log")
	}
	if !strings.Contains(log.String(), "log rotation: k3s.log: 150000 bytes rotated into k3s.log.20261229T100000Z.gz") {
		t.Errorf("the supervisor's log does not record the rotation:\n%s", log.String())
	}
}
