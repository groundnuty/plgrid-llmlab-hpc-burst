// Package logprune is hpcburst logs prune (HBEP-11, Single-user host; beta, proposed; #834; amended
// 2026-12-29). Without --audit it removes the rotated process logs in <state>/logs/ older than D; with
// --audit it removes the API server's rotated audit files whose newest entry is older than the latest grant
// end of the stack's Providers, and only after a person types their count at a terminal (HBEP-10, Audit,
// amended the same day). The command in cmd/hpcburst parses the flags, builds the API client and says
// whether stdin and stdout are terminals; the rules, the output and the exit codes are here.
//
// Origin: new, written for HBEP-11's amendment of 29 Dec 2026. It takes the process logs' names from
// internal/launcher (ProcessLogs, and RotatedLogName's form), and the Providers a stack has had from
// internal/accounting's RecordedProviders, as can-submit counts them.
package logprune

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/accounting"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/launcher"
)

// The exit codes (HBEP-11): 0 done, nothing to remove included; 1 a removal failed, the others still
// tried; 2 usage; 3 refused (--audit asked to remove without a terminal, a count not confirmed, or the grant's
// end not known).
const (
	ExitOK      = 0
	ExitFailed  = 1
	ExitUsage   = 2
	ExitRefused = 3
)

// MinAge is the least --older-than.
const MinAge = time.Hour

// The time forms in the names.
const (
	// rotatedTime is a rotated process log's, <name>.log.<UTC yyyymmddThhmmssZ>.gz (internal/launcher).
	rotatedTime = "20060102T150405Z"
	// frpTime is frp's earlier dated log's, frps.<yyyymmdd-hhmmss>.log, in the host's local time: frp v0.71.1
	// renamed its log.to file so at local midnight (HBEP-6, as amended 2026-12-29).
	frpTime = "20060102-150405"
	// auditTime is the API server's rotated audit file's, audit-<time>.log.gz: its log rotation
	// (gopkg.in/natefinch/lumberjack.v2, backupTimeFormat) writes the UTC time, since kube-apiserver sets no
	// local time (k8s.io/apiserver, pkg/server/options/audit.go), and gzips the file in place beside the
	// plain one, which it removes once the .gz is whole.
	auditTime = "2006-01-02T15-04-05.000"
)

var (
	frpDated     = regexp.MustCompile(`^(?:frps|frps-bulk)\.(\d{8}-\d{6})\.log$`)
	auditRotated = regexp.MustCompile(`^audit-(\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}\.\d{3})\.log\.gz$`)
)

// AuditRotatedTime is the time in the name of one of the API server's rotated audit files,
// audit-<UTC 2006-01-02T15-04-05.000>.log.gz, and whether name is of that form: the files --audit acts on.
func AuditRotatedTime(name string) (time.Time, bool) {
	m := auditRotated.FindStringSubmatch(name)
	if m == nil {
		return time.Time{}, false
	}
	t, err := time.Parse(auditTime, m[1])
	return t, err == nil
}

// processRotated matches a rotated process log of one of the process logs' names, <name>.log.<time>.gz or
// <name>.log.<time>-<n>.gz with n of 2 or more.
var processRotated = func() *regexp.Regexp {
	var names []string
	for _, n := range launcher.ProcessLogs() {
		names = append(names, regexp.QuoteMeta(n))
	}
	return regexp.MustCompile(`^(?:` + strings.Join(names, "|") + `)\.(\d{8}T\d{6}Z)(?:-(?:[2-9]|[1-9][0-9]+))?\.gz$`)
}()

// ParseAge reads --older-than: a Go duration (720h) or a whole number of days (30d), at least 1 h.
func ParseAge(s string) (time.Duration, error) {
	var d time.Duration
	if n, ok := strings.CutSuffix(s, "d"); ok {
		days, err := strconv.Atoi(n)
		if err != nil || n == "" || strings.Trim(n, "0123456789") != "" || days > 100000 {
			return 0, fmt.Errorf("%q is neither a Go duration (720h) nor a whole number of days (30d)", s)
		}
		d = time.Duration(days) * 24 * time.Hour
	} else {
		var err error
		if d, err = time.ParseDuration(s); err != nil {
			return 0, fmt.Errorf("%q is neither a Go duration (720h) nor a whole number of days (30d)", s)
		}
	}
	if d < MinAge {
		return 0, fmt.Errorf("%q is under the least age, 1h", s)
	}
	return d, nil
}

// Input is one run of hpcburst logs prune.
type Input struct {
	StateDir  string
	OlderThan time.Duration // at least MinAge (ParseAge)
	Audit     bool
	JSON      bool
	Now       time.Time
	// Location is the host's local time, which frp's earlier dated names are in; nil is time.Local.
	Location *time.Location
	// GrantEnd reads the latest grantEnd of the stack's Providers, or says why it is not known
	// (LatestGrantEnd over the stack's API). --audit only.
	GrantEnd func(ctx context.Context) (time.Time, error)
	// Terminal says that stdin and stdout are both terminals, and In is stdin, where the count is typed.
	// --audit without --json only.
	Terminal bool
	In       io.Reader
}

// File is one file listed or removed, and its size.
type File struct {
	File  string `json:"file"`
	Bytes int64  `json:"bytes"`
	// NewestEntry is an audit file's newest entry, by its stageTimestamp (--audit only).
	NewestEntry *time.Time `json:"newestEntry,omitempty"`
}

// Failure is a file that was not removed, or (--audit) not listed, and why.
type Failure struct {
	File  string `json:"file"`
	Error string `json:"error"`
}

// Report is what a run did, as --json prints it. Without --audit, Removed and Failed; with --audit --json,
// Listed and NotListed, the files of the audit form that are not listed and why, and GrantEnd, or Refused
// when the grant's end is not known.
type Report struct {
	Dir        string     `json:"dir"`
	OlderThan  string     `json:"olderThan"`
	Audit      bool       `json:"audit"`
	GrantEnd   *time.Time `json:"grantEnd,omitempty"`
	Refused    string     `json:"refused,omitempty"`
	Listed     []File     `json:"listed,omitempty"`
	NotListed  []Failure  `json:"notListed,omitempty"`
	Removed    []File     `json:"removed"`
	Failed     []Failure  `json:"failed"`
	FreedBytes int64      `json:"freedBytes"`
}

// Run is hpcburst logs prune with its flags read: it prints its report and returns the exit code.
func Run(ctx context.Context, in Input, stdout, stderr io.Writer) int {
	if in.OlderThan < MinAge {
		fmt.Fprintf(stderr, "hpcburst logs prune: --older-than %s is under the least age, 1h\n", in.OlderThan)
		return ExitUsage
	}
	if in.Location == nil {
		in.Location = time.Local
	}
	rep := &Report{Dir: launcher.LogDir(in.StateDir), OlderThan: in.OlderThan.String(), Audit: in.Audit, Removed: []File{}, Failed: []Failure{}}
	cutoff := in.Now.Add(-in.OlderThan)
	if in.Audit {
		return runAudit(ctx, in, rep, cutoff, stdout, stderr)
	}
	files, err := rotatedLogs(rep.Dir, cutoff, in.Location)
	if err != nil {
		fmt.Fprintf(stderr, "hpcburst logs prune: %v\n", err)
		return ExitFailed
	}
	removeAll(rep, files)
	if in.JSON {
		emitJSON(stdout, rep)
	} else {
		printRemoved(stdout, stderr, rep, "rotated log")
	}
	if len(rep.Failed) > 0 {
		return ExitFailed
	}
	return ExitOK
}

// runAudit is Run with --audit.
func runAudit(ctx context.Context, in Input, rep *Report, cutoff time.Time, stdout, stderr io.Writer) int {
	var end time.Time
	err := errors.New("no reader of the grant's end was given")
	if in.GrantEnd != nil {
		end, err = in.GrantEnd(ctx)
	}
	if err != nil {
		rep.Refused = "the grant's end is not known: " + err.Error()
		if in.JSON {
			emitJSON(stdout, rep)
		} else {
			fmt.Fprintf(stdout, "no audit file listed: %s\n", rep.Refused)
		}
		return ExitRefused
	}
	rep.GrantEnd = &end
	listed, notListed, err := auditFiles(rep.Dir, cutoff, end)
	if err != nil {
		fmt.Fprintf(stderr, "hpcburst logs prune: %v\n", err)
		return ExitFailed
	}
	rep.Listed, rep.NotListed = listed, notListed
	if in.JSON {
		emitJSON(stdout, rep) // lists only: nothing is removed without a person at a terminal
		return ExitOK
	}
	for _, f := range notListed {
		fmt.Fprintf(stdout, "not listed: %s: %s\n", f.File, f.Error)
	}
	for _, f := range listed {
		fmt.Fprintf(stdout, "audit file %s: %d bytes, newest entry %s\n", f.File, f.Bytes, f.NewestEntry.UTC().Format(time.RFC3339))
	}
	if len(listed) == 0 {
		fmt.Fprintf(stdout, "nothing to remove: no rotated audit file in %s is older than %s with its newest entry before the grant's end, %s\n",
			rep.Dir, rep.OlderThan, end.UTC().Format(time.RFC3339))
		return ExitOK
	}
	n := strconv.Itoa(len(listed))
	if !in.Terminal || in.In == nil {
		fmt.Fprintf(stderr, "hpcburst logs prune: refusing to remove %s audit files: their count must be typed at a terminal, and stdin or stdout is not one; --json lists them\n", n)
		return ExitRefused
	}
	fmt.Fprintf(stdout, "type %s to remove these %s audit files: ", n, n)
	answer, _ := bufio.NewReader(in.In).ReadString('\n')
	if strings.TrimSpace(answer) != n {
		fmt.Fprintln(stdout, "not confirmed: nothing removed")
		return ExitRefused
	}
	removeAll(rep, listed)
	printRemoved(stdout, stderr, rep, "audit file")
	if len(rep.Failed) > 0 {
		return ExitFailed
	}
	return ExitOK
}

// rotatedLogs is the files of dir to remove without --audit: a rotated process log's name, or frp's earlier
// dated name, whose name's time and modification time are both before cutoff, and which is a regular file.
// It never matches a live log, a temporary file, an audit file or any other name; dir is read alone, never
// below it.
func rotatedLogs(dir string, cutoff time.Time, loc *time.Location) ([]File, error) {
	ents, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []File
	for _, e := range ents {
		at, ok := rotatedLogTime(e.Name(), loc)
		if !ok {
			continue
		}
		fi, err := os.Lstat(filepath.Join(dir, e.Name()))
		if err != nil || !fi.Mode().IsRegular() {
			continue // a symbolic link, or a directory, of a rotated name
		}
		if at.Before(cutoff) && fi.ModTime().Before(cutoff) {
			out = append(out, File{File: e.Name(), Bytes: fi.Size()})
		}
	}
	return out, nil
}

// rotatedLogTime is the time in a rotated process log's name, or in frp's earlier dated name (loc's time).
func rotatedLogTime(name string, loc *time.Location) (time.Time, bool) {
	if m := processRotated.FindStringSubmatch(name); m != nil {
		t, err := time.Parse(rotatedTime, m[1])
		return t, err == nil
	}
	if m := frpDated.FindStringSubmatch(name); m != nil {
		t, err := time.ParseInLocation(frpTime, m[1], loc)
		return t, err == nil
	}
	return time.Time{}, false
}

// auditFiles is the audit files of dir to list with --audit: audit-<time>.log.gz, a regular file whose
// name's time and modification time are before cutoff, which is no longer being compressed (its plain
// twin is gone), which reads whole, and whose newest entry is before end. notListed are the files of that
// form, old enough, that are not listed, and why.
func auditFiles(dir string, cutoff, end time.Time) (listed []File, notListed []Failure, err error) {
	ents, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	for _, e := range ents {
		at, ok := AuditRotatedTime(e.Name())
		if !ok {
			continue
		}
		path := filepath.Join(dir, e.Name())
		fi, lerr := os.Lstat(path)
		if lerr != nil || !fi.Mode().IsRegular() || !at.Before(cutoff) || !fi.ModTime().Before(cutoff) {
			continue
		}
		if _, err := os.Lstat(strings.TrimSuffix(path, ".gz")); !errors.Is(err, fs.ErrNotExist) {
			notListed = append(notListed, Failure{File: e.Name(), Error: "its plain file is still there: the API server is still compressing it"})
			continue
		}
		newest, err := newestEntry(path)
		if err != nil {
			notListed = append(notListed, Failure{File: e.Name(), Error: "not read whole: " + err.Error()})
			continue
		}
		if !newest.Before(end) {
			notListed = append(notListed, Failure{File: e.Name(), Error: fmt.Sprintf("its newest entry, %s, is not before the grant's end, %s",
				newest.UTC().Format(time.RFC3339Nano), end.UTC().Format(time.RFC3339))})
			continue
		}
		listed = append(listed, File{File: e.Name(), Bytes: fi.Size(), NewestEntry: &newest})
	}
	return listed, notListed, nil
}

// newestEntry reads an audit file whole, a gzip stream of one JSON event after another, and returns its
// newest stageTimestamp. A stream that does not end whole, an entry that does not parse or has no
// stageTimestamp, and a file with no entry are errors: such a file is not listed.
func newestEntry(path string) (time.Time, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return time.Time{}, err
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		return time.Time{}, err
	}
	dec := json.NewDecoder(zr)
	var newest time.Time
	entries := 0
	for {
		var ev struct {
			StageTimestamp string `json:"stageTimestamp"`
		}
		err := dec.Decode(&ev)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return time.Time{}, err
		}
		t, err := time.Parse(time.RFC3339Nano, ev.StageTimestamp)
		if err != nil {
			return time.Time{}, fmt.Errorf("entry %d has no stageTimestamp that parses (%q)", entries+1, ev.StageTimestamp)
		}
		entries++
		if t.After(newest) {
			newest = t
		}
	}
	if entries == 0 {
		return time.Time{}, errors.New("it holds no entry")
	}
	return newest, nil
}

// removeFile removes a file; tests replace it to make one removal fail.
var removeFile = os.Remove

// removeAll removes each file of rep.Dir, checking again that it is a regular file, and records what
// was removed and what failed; a failure never stops the others.
func removeAll(rep *Report, files []File) {
	for _, f := range files {
		path := filepath.Join(rep.Dir, f.File)
		fi, err := os.Lstat(path)
		if err == nil && !fi.Mode().IsRegular() {
			err = errors.New("no longer a regular file")
		}
		if err == nil {
			err = removeFile(path)
		}
		if err != nil {
			rep.Failed = append(rep.Failed, Failure{File: f.File, Error: err.Error()})
			continue
		}
		rep.Removed = append(rep.Removed, File{File: f.File, Bytes: fi.Size(), NewestEntry: f.NewestEntry})
		rep.FreedBytes += fi.Size()
	}
}

// printRemoved prints each file removed and the bytes freed, and each failure on stderr.
func printRemoved(stdout, stderr io.Writer, rep *Report, what string) {
	for _, f := range rep.Removed {
		fmt.Fprintf(stdout, "removed %s (%d bytes)\n", f.File, f.Bytes)
	}
	for _, f := range rep.Failed {
		fmt.Fprintf(stderr, "hpcburst logs prune: %s was not removed: %s\n", f.File, f.Error)
	}
	switch {
	case len(rep.Removed) == 0 && len(rep.Failed) == 0:
		fmt.Fprintf(stdout, "nothing to remove: no %s in %s is older than %s\n", what, rep.Dir, rep.OlderThan)
	default:
		fmt.Fprintf(stdout, "freed %d bytes: %d removed, %d failed\n", rep.FreedBytes, len(rep.Removed), len(rep.Failed))
	}
}

func emitJSON(w io.Writer, v any) {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

// LatestGrantEnd is the latest grantEnd of the stack's Providers, read through c, or why it is not known:
// the Providers can't be read, the stack has none, one records none, or a Provider the stack has had is
// gone, by the accounting records, as can-submit counts them (accounting.RecordedProviders), which must
// then be read whole (HBEP-11, Single-user host; HBEP-10, open question 12).
func LatestGrantEnd(ctx context.Context, c client.Reader) (time.Time, error) {
	var provs v1alpha1.ProviderList
	if err := c.List(ctx, &provs); err != nil {
		return time.Time{}, fmt.Errorf("the Providers could not be read (the stack down, or its API not answering): %w", err)
	}
	if len(provs.Items) == 0 {
		return time.Time{}, errors.New("the stack has no Provider")
	}
	var latest time.Time
	current := map[string]bool{}
	for _, p := range provs.Items {
		current[p.Name] = true
		if p.Spec.GrantEnd == nil {
			return time.Time{}, fmt.Errorf("the Provider %s records no grant end (spec.grantEnd)", p.Name)
		}
		if p.Spec.GrantEnd.After(latest) {
			latest = p.Spec.GrantEnd.Time
		}
	}
	var revs appsv1.ControllerRevisionList
	if err := c.List(ctx, &revs, client.MatchingLabels{v1alpha1.LabelRecord: v1alpha1.RecordAccounting}); err != nil {
		return time.Time{}, fmt.Errorf("the accounting records could not be read, so a Provider the stack has had may be gone: %w", err)
	}
	had, err := accounting.RecordedProviders(revs.Items)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w, so a Provider the stack has had may be gone", err)
	}
	for _, name := range had {
		if !current[name] {
			return time.Time{}, fmt.Errorf("the Provider %s, which the accounting records name, is gone, so its grant's end is not known", name)
		}
	}
	return latest, nil
}
