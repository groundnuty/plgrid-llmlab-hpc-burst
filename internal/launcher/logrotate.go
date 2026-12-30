package launcher

// The rotation of the process logs (HBEP-11, Single-user host; beta, proposed; #834; amended 2026-12-29).
// Each process log is opened O_APPEND and handed to its writer as its standard output and error, and no
// writer reopens it: k3s keeps the descriptor up gave it, and each child the one the supervisor gave it.
// So a log is rotated by copying it, through gzip, into a file of its own and then truncating it, never
// by renaming it, which would leave its writer writing into the renamed file. The writer's descriptor is
// O_APPEND, so its next line lands at offset 0, with no hole.
//
// Origin: new, written for HBEP-11's amendment of 29 Dec 2026. It uses compress/gzip, and reads the free
// space as eventlog.go's osDisk does (statfs, the blocks available to an unprivileged user).

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"time"

	"golang.org/x/sys/unix"
)

// The rotation's figures (HBEP-11, Single-user host, rotates every process log).
const (
	// LogRotateCap is the size above which a process log is rotated, and status names it overdue.
	LogRotateCap = 100 << 20
	// logRotateEvery is how often the supervisor checks the logs.
	logRotateEvery = 5 * time.Minute
	// logFloorMin and logFloorDivisor make the floor never crossed: the larger of 256 MiB and 1% of the
	// log's file system (the science agent's ruling, 29 Dec 2026). The upgrade's check without the event log
	// keeps the same floor on the state directory's file system (checkUpgradeCopiesFit; 30 Dec 2026).
	logFloorMin     = 256 << 20
	logFloorDivisor = 100
	// logTailWhole: when more than this follows a pass's last newline (a writer that writes no newline,
	// or one that crashed mid-line), the pass copies those bytes too, whole.
	logTailWhole = 1 << 20
	// logPassSmall and logExtraPasses: after the first pass, at most three more copy what was appended
	// since, stopping early once a pass copies less than 64 KiB.
	logPassSmall   = 64 << 10
	logExtraPasses = 3
	// logKeep is how many rotated files each log keeps: making a sixth removes the oldest.
	logKeep = 5
	// logSpaceEvery is how many bytes of the log a pass reads between two checks of the free space.
	logSpaceEvery = 1 << 20
)

// rotatedLogTime is the UTC time in a rotated file's name: <name>.log.<yyyymmddThhmmssZ>.gz.
const rotatedLogTime = "20060102T150405Z"

// processLogs are the process logs of <state>/logs/, by file name: the only files rotated, and, in their
// rotated forms, the only ones hpcburst logs prune removes without --audit (HBEP-11). audit.log is the API
// server's to rotate, and the durable log's files have their own caps; neither is here.
var processLogs = []string{"k3s.log", supervisorName + ".log", controllerEntryName + ".log", frontEntryName + ".log",
	keeperEntryName + ".log", eventLogEntryName + ".log", frpsEntryName + ".log", frpsBulkEntryName + ".log"}

// supervisedLogs are the process logs the supervisor and its children write: all but k3s's.
func supervisedLogs() []string {
	return slices.DeleteFunc(slices.Clone(processLogs), func(n string) bool { return n == "k3s.log" })
}

// ProcessLogs returns the process logs' file names, in <state>/logs/ (HBEP-11, Single-user host).
func ProcessLogs() []string { return slices.Clone(processLogs) }

// LogDir is a state directory's log directory, <state>/logs/.
func LogDir(stateDir string) string { return layout{dir: stateDir}.logDir() }

// RotatedLogName is the name of log's rotated file made at at: <log>.<UTC yyyymmddThhmmssZ>.gz, and for
// n of 2 or more, when that name exists, <log>.<time>-<n>.gz.
func RotatedLogName(log string, at time.Time, n int) string {
	suffix := ""
	if n > 1 {
		suffix = "-" + strconv.Itoa(n)
	}
	return log + "." + at.UTC().Format(rotatedLogTime) + suffix + ".gz"
}

// logSpace reads the file system holding a path: the bytes free to an unprivileged user, and its size.
type logSpace interface {
	space(path string) (free, total int64, err error)
}

// osLogSpace reads the real file system.
type osLogSpace struct{}

func (osLogSpace) space(path string) (int64, int64, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return 0, 0, fmt.Errorf("statfs %s: %w", path, err)
	}
	unit := int64(st.Frsize) // the unit of the block counts; some file systems leave it 0
	if unit <= 0 {
		unit = int64(st.Bsize)
	}
	return int64(st.Bavail) * unit, int64(st.Blocks) * unit, nil
}

// logRotator rotates process logs. A zero field takes HBEP-11's figure (filled); the tests set smaller
// ones and the seams below.
type logRotator struct {
	cap          int64 // rotate a log larger than this
	floorMin     int64
	floorDivisor int64
	tailWhole    int64
	passSmall    int64
	extraPasses  int
	keep         int
	spaceEvery   int64
	space        logSpace
	now          func() time.Time
	// log is where each rotation and each skip is recorded: supervisor.log.
	log io.Writer

	// Tests only. wrap wraps the temporary file's writer (a write that fails midway); beforeSize runs
	// before each pass reads the log's size; onPass runs after each pass has copied [from, to); and
	// afterTruncate runs once the log is truncated.
	wrap          func(io.Writer) io.Writer
	beforeSize    func(pass int)
	onPass        func(pass int, from, to int64)
	afterTruncate func()
}

// filled returns a copy of r whose zero fields hold HBEP-11's figures, recording in log when r names
// no writer of its own.
func (r logRotator) filled(log io.Writer) *logRotator {
	for _, f := range []struct {
		v *int64
		d int64
	}{{&r.cap, LogRotateCap}, {&r.floorMin, logFloorMin}, {&r.floorDivisor, logFloorDivisor}, {&r.tailWhole, logTailWhole},
		{&r.passSmall, logPassSmall}, {&r.spaceEvery, logSpaceEvery}} {
		if *f.v <= 0 {
			*f.v = f.d
		}
	}
	if r.extraPasses <= 0 {
		r.extraPasses = logExtraPasses
	}
	if r.keep <= 0 {
		r.keep = logKeep
	}
	if r.space == nil {
		r.space = osLogSpace{}
	}
	if r.now == nil {
		r.now = time.Now
	}
	if r.log == nil {
		r.log = log
	}
	return &r
}

// startLogRotation, set by tests only, replaces HBEP-11's figures for the rotations before a start
// (launch, startSupervisor). Nil: HBEP-11's.
var startLogRotation *logRotator

// startRotator is the rotator of the rotations before a start: they are recorded in supervisor.log,
// appended to by the launcher while no supervisor runs.
func startRotator(l layout) *logRotator {
	r := logRotator{}
	if startLogRotation != nil {
		r = *startLogRotation
	}
	return r.filled(appendFile(l.supervisorLog()))
}

// appendFile appends each write to the file at its path, opened for that write alone (O_APPEND, mode
// 600): the launcher's records in supervisor.log, written while no supervisor holds it.
type appendFile string

func (p appendFile) Write(b []byte) (int, error) {
	f, err := os.OpenFile(string(p), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return 0, err
	}
	n, err := f.Write(b)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return n, err
}

// logRotation is one rotation done, as supervisor.log records it.
type logRotation struct {
	Log      string    // the log's file name, k3s.log
	File     string    // the rotated file's name
	Rotated  int64     // the bytes copied into it
	Appended int64     // the bytes appended during its last pass, the close and the sync: not kept
	Passes   int       // the passes made, the first included
	At       time.Time // when it started: the time in File's name
}

func (x logRotation) String() string {
	passes := "1 pass"
	if x.Passes != 1 {
		passes = strconv.Itoa(x.Passes) + " passes"
	}
	return fmt.Sprintf("%s log rotation: %s: %d bytes rotated into %s in %s; %d bytes appended during its last pass were not kept",
		x.At.UTC().Format(time.RFC3339), x.Log, x.Rotated, x.File, passes, x.Appended)
}

// rotateLogs rotates each of the logs named, in dir, that is larger than the cap, and records each
// rotation and each skip in r.log. A skip never fails the caller: the log is left whole, status names it
// overdue, and the next check tries again. atStart is a rotation before a start, when nothing writes
// the logs: each is copied whole, to its end.
func (r *logRotator) rotateLogs(ctx context.Context, dir string, names []string, atStart bool) {
	for _, name := range names {
		rot, err := r.rotate(ctx, filepath.Join(dir, name), atStart)
		switch {
		case err != nil:
			logf(r.log, "%s log rotation: %s skipped, the log kept whole: %v", r.now().UTC().Format(time.RFC3339), name, err)
		case rot != nil:
			logf(r.log, "%s", rot)
		}
	}
}

// removeStaleTemps removes the temporary files of earlier rotations of the logs named, in dir: a
// rotation that failed or was killed. Only this package's rotations make them, one at a time.
func (r *logRotator) removeStaleTemps(dir string, names []string) {
	for _, name := range names {
		for _, p := range matchingFiles(dir, staleTempPattern(name)) {
			if err := os.Remove(p); err != nil && !errors.Is(err, fs.ErrNotExist) {
				logf(r.log, "%s log rotation: the stale temporary file %s could not be removed: %v", r.now().UTC().Format(time.RFC3339), filepath.Base(p), err)
			}
		}
	}
}

func staleTempPattern(log string) *regexp.Regexp {
	return regexp.MustCompile(`^` + regexp.QuoteMeta(log) + `\.\d{8}T\d{6}Z\.gz\.tmp$`)
}

func rotatedPattern(log string) *regexp.Regexp {
	return regexp.MustCompile(`^` + regexp.QuoteMeta(log) + `\.(\d{8}T\d{6}Z)(?:-([1-9][0-9]*))?\.gz$`)
}

// matchingFiles is the regular files of dir whose names match re (never a link or a directory).
func matchingFiles(dir string, re *regexp.Regexp) []string {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	var out []string
	for _, e := range ents {
		if e.Type().IsRegular() && re.MatchString(e.Name()) {
			out = append(out, filepath.Join(dir, e.Name()))
		}
	}
	return out
}

// rotate rotates the log at path when it is a regular file larger than the cap and the free space is
// above the floor. It returns nil and no error when there is nothing to do, or nothing to copy (a
// rotation that would copy nothing makes no file), and an error when the rotation is skipped: the log
// is then untruncated and no rotated file is made, its temporary file removed.
func (r *logRotator) rotate(ctx context.Context, path string, atStart bool) (*logRotation, error) {
	dir, name := filepath.Dir(path), filepath.Base(path)
	r.removeStaleTemps(dir, []string{name})
	fi, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		return nil, errors.New("not a regular file")
	}
	if fi.Size() <= r.cap {
		return nil, nil
	}
	if err := r.checkFloor(dir, true); err != nil {
		return nil, err
	}
	// Read and truncated through one descriptor, never created: a log that is gone is not made again,
	// empty.
	f, err := os.OpenFile(path, os.O_RDWR|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	at := r.now().UTC()
	tmp := filepath.Join(dir, name+"."+at.Format(rotatedLogTime)+".gz.tmp")
	tf, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL|unix.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, err
	}
	kept := false
	defer func() {
		if !kept {
			_ = tf.Close()
			_ = os.Remove(tmp)
		}
	}()
	var w io.Writer = tf
	if r.wrap != nil {
		w = r.wrap(w)
	}
	gz := gzip.NewWriter(w)
	var from int64
	passes := 0
	for pass := 1; pass <= 1+r.extraPasses; pass++ {
		if r.beforeSize != nil {
			r.beforeSize(pass)
		}
		st, err := f.Stat()
		if err != nil {
			return nil, err
		}
		to, err := r.passEnd(f, from, st.Size(), atStart)
		if err != nil {
			return nil, err
		}
		if err := r.copyRange(ctx, gz, f, from, to, dir); err != nil {
			return nil, err
		}
		if r.onPass != nil {
			r.onPass(pass, from, to)
		}
		copied := to - from
		from, passes = to, pass
		if atStart || (pass > 1 && copied < r.passSmall) {
			break // before a start nothing writes the log: the first pass copied it whole
		}
	}
	if from == 0 {
		return nil, nil // nothing to copy: no file, and the log is left as it is
	}
	if err := gz.Close(); err != nil {
		return nil, err
	}
	if err := tf.Sync(); err != nil {
		return nil, err
	}
	kept = true // closed here, and removed below on a failure
	if err := tf.Close(); err != nil {
		_ = os.Remove(tmp)
		return nil, err
	}
	final, err := freeRotatedName(dir, name, at)
	if err == nil {
		err = os.Rename(tmp, final)
	}
	if err != nil {
		_ = os.Remove(tmp)
		return nil, err
	}
	if d, err := os.Open(dir); err == nil { // the rename durable before the log's bytes go
		_ = d.Sync()
		_ = d.Close()
	}
	size := from
	if st, err := f.Stat(); err == nil {
		size = st.Size()
	}
	if err := f.Truncate(0); err != nil {
		return nil, fmt.Errorf("rotated into %s, but the log could not be truncated (the next rotation copies its bytes again): %w", filepath.Base(final), err)
	}
	if r.afterTruncate != nil {
		r.afterTruncate()
	}
	r.keepNewest(dir, name)
	return &logRotation{Log: name, File: filepath.Base(final), Rotated: from, Appended: max(size-from, 0), Passes: passes, At: at}, nil
}

// passEnd is where a pass that starts at from ends, for a log of size bytes: at its last newline, or at
// its end when more than tailWhole bytes follow that newline (or there is none), or at its end when
// whole (a rotation before a start). A pass that would end at from copies nothing.
func (r *logRotator) passEnd(f *os.File, from, size int64, whole bool) (int64, error) {
	if size <= from {
		return from, nil
	}
	if whole {
		return size, nil
	}
	// The last newline counts only within the last tailWhole+1 bytes: an earlier one has more than
	// tailWhole bytes after it, and the pass is then whole.
	look := min(size-from, r.tailWhole+1)
	buf := make([]byte, look)
	n, err := f.ReadAt(buf, size-look)
	if err != nil && !errors.Is(err, io.EOF) {
		return 0, err
	}
	if int64(n) < look {
		return from, nil // the log shrank under the pass: copy nothing now
	}
	if i := bytes.LastIndexByte(buf, '\n'); i >= 0 {
		return size - look + int64(i) + 1, nil
	}
	if size-from > r.tailWhole {
		return size, nil
	}
	return from, nil
}

// copyRange streams the log's bytes [from, to) into w, checking the free space after every spaceEvery
// bytes. It stops at the first write error (ENOSPC among them), when the free space falls under the
// floor, and when ctx is done (the supervisor stopping).
func (r *logRotator) copyRange(ctx context.Context, w io.Writer, f *os.File, from, to int64, dir string) error {
	for off := from; off < to; {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("stopped during the copy: %w", err)
		}
		n := min(r.spaceEvery, to-off)
		if _, err := io.Copy(w, io.NewSectionReader(f, off, n)); err != nil {
			return fmt.Errorf("the copy failed: %w", err)
		}
		off += n
		if err := r.checkFloor(dir, false); err != nil {
			return err
		}
	}
	return nil
}

// spaceFloor is the floor for a file system of total bytes: the larger of floorMin and total/floorDivisor. The
// rotation and the upgrade's check without the event log both take it from here, with logFloorMin and
// logFloorDivisor.
func spaceFloor(total, floorMin, floorDivisor int64) int64 {
	return max(floorMin, total/floorDivisor)
}

// checkFloor reads the free space on dir's file system against the floor: a rotation starts only above
// it, and a copy stops once the free space falls under it.
func (r *logRotator) checkFloor(dir string, start bool) error {
	free, total, err := r.space.space(dir)
	if err != nil {
		return fmt.Errorf("the free space could not be read: %w", err)
	}
	floor := spaceFloor(total, r.floorMin, r.floorDivisor)
	switch {
	case start && free <= floor:
		return fmt.Errorf("free space %s is not above the floor %s (the larger of 256 MiB and 1%% of the file system)", approxBytes(free), approxBytes(floor))
	case !start && free < floor:
		return fmt.Errorf("free space fell to %s during the copy, under the floor %s (the larger of 256 MiB and 1%% of the file system)", approxBytes(free), approxBytes(floor))
	}
	return nil
}

// freeRotatedName is the first of log's rotated names for at that no file holds.
func freeRotatedName(dir, log string, at time.Time) (string, error) {
	for n := 1; n <= 1000; n++ {
		p := filepath.Join(dir, RotatedLogName(log, at, n))
		if _, err := os.Lstat(p); errors.Is(err, fs.ErrNotExist) {
			return p, nil
		} else if err != nil {
			return "", err
		}
	}
	return "", fmt.Errorf("every rotated name of %s for %s is taken", log, at.Format(rotatedLogTime))
}

// keepNewest removes log's oldest rotated files, by the time in their names, until keep remain.
func (r *logRotator) keepNewest(dir, log string) {
	type rotated struct {
		path string
		at   time.Time
		n    int
	}
	re := rotatedPattern(log)
	var files []rotated
	for _, p := range matchingFiles(dir, re) {
		m := re.FindStringSubmatch(filepath.Base(p))
		at, err := time.Parse(rotatedLogTime, m[1])
		if err != nil {
			continue
		}
		n := 1
		if m[2] != "" {
			n, _ = strconv.Atoi(m[2])
		}
		files = append(files, rotated{p, at, n})
	}
	sort.Slice(files, func(i, j int) bool {
		if !files[i].at.Equal(files[j].at) {
			return files[i].at.Before(files[j].at)
		}
		return files[i].n < files[j].n
	})
	for len(files) > r.keep {
		if err := os.Remove(files[0].path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			logf(r.log, "%s log rotation: the oldest rotated file %s could not be removed: %v", r.now().UTC().Format(time.RFC3339), filepath.Base(files[0].path), err)
		}
		files = files[1:]
	}
}

// superviseLogRotation is the supervisor's check of the process logs, every every until ctx is done: each
// log larger than the cap is rotated while its writer writes (HBEP-11).
func superviseLogRotation(ctx context.Context, dir string, r *logRotator, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			r.rotateLogs(ctx, dir, processLogs, false)
		}
	}
}

// approxBytes writes n in the largest binary unit it reaches, to one decimal: "512.0 MiB", "20.3 GiB".
func approxBytes(n int64) string {
	units := []string{"KiB", "MiB", "GiB", "TiB", "PiB"}
	if n < 1<<10 {
		return fmt.Sprintf("%d B", n)
	}
	v, i := float64(n)/(1<<10), 0
	for v >= 1<<10 && i < len(units)-1 {
		v /= 1 << 10
		i++
	}
	return fmt.Sprintf("%.1f %s", v, units[i])
}

// LogsReport is the logs directory as status reports it (HBEP-11, Single-user host; #834): its total size,
// its largest live log, and each process log larger than LogRotateCap, whose rotation is overdue (a
// skipped rotation, a host with no supervisor, or a supervisor that is not running). It is information:
// it changes neither the health nor the exit code, and a log clears from Overdue once it is under the cap.
type LogsReport struct {
	Dir        string `json:"dir"`
	TotalBytes int64  `json:"total_bytes"`
	// Largest is the largest live log: a process log or audit.log, never a rotated file.
	Largest *LogFile `json:"largest_live_log,omitempty"`
	// FreeBytes is the free space on the logs' file system; nil when it could not be read.
	FreeBytes *int64    `json:"free_bytes,omitempty"`
	Overdue   []LogFile `json:"rotation_overdue,omitempty"`
}

// LogFile is one file of the logs directory and its size.
type LogFile struct {
	Name  string `json:"name"`
	Bytes int64  `json:"bytes"`
}

// Lines are what hpcburst status prints of the report: "logs: <total> in <dir>, largest live log <name>
// <size>", and for each overdue log "log rotation overdue: <name> <size>, <free> free".
func (r *LogsReport) Lines() []string {
	if r == nil {
		return nil
	}
	first := fmt.Sprintf("logs: %s in %s", approxBytes(r.TotalBytes), r.Dir)
	if r.Largest != nil {
		first += fmt.Sprintf(", largest live log %s %s", r.Largest.Name, approxBytes(r.Largest.Bytes))
	}
	out := []string{first}
	free := "free space unknown"
	if r.FreeBytes != nil {
		free = approxBytes(*r.FreeBytes) + " free"
	}
	for _, o := range r.Overdue {
		out = append(out, fmt.Sprintf("log rotation overdue: %s %s, %s", o.Name, approxBytes(o.Bytes), free))
	}
	return out
}

// logsReport reads l's logs directory: nil when it cannot be read.
func logsReport(l layout, space logSpace) *LogsReport {
	ents, err := os.ReadDir(l.logDir())
	if err != nil {
		return nil
	}
	rep := &LogsReport{Dir: l.logDir()}
	for _, e := range ents {
		if !e.Type().IsRegular() {
			continue
		}
		fi, err := e.Info()
		if err != nil {
			continue // gone since the listing: a rotated file removed
		}
		rep.TotalBytes += fi.Size()
		process := slices.Contains(processLogs, e.Name())
		if (process || e.Name() == filepath.Base(l.auditLog())) && (rep.Largest == nil || fi.Size() > rep.Largest.Bytes) {
			rep.Largest = &LogFile{Name: e.Name(), Bytes: fi.Size()}
		}
		if process && fi.Size() > LogRotateCap {
			rep.Overdue = append(rep.Overdue, LogFile{Name: e.Name(), Bytes: fi.Size()})
		}
	}
	if free, _, err := space.space(l.logDir()); err == nil {
		rep.FreeBytes = &free
	}
	return rep
}
