package alpha

// The run's Allocations, gone before its stack stops. HBEP-4: an Allocation's directory at the provider, its staging directory with its
// credential, goes when the Allocation is deleted. The Provider's controller removes it in the Allocation's delete path, once the job is
// final and its accounting record kept, and only then lifts the finalizer (internal/providerctl, observeDeleting). A row's stack is thrown
// away once hpcburst down has run, its store with it, so a down while an Allocation is still in that path stops the controllers before the
// files go, and nothing removes them after. So Close waits, before down, until every Allocation of the run that is being deleted or whose
// job has ended is gone (liveRun.allocationsGone, within AllocationsGoneWait), and one still there at the bound fails the row: it is named
// in the test's log and the private record (AllocationsLeftFile), and the text to post says so in fixed words, with a count (FilesLeftWords).

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/api/v1alpha1"
)

// FilesLeftWords is what the text to post says of an Allocation that was still in the API when the run's stack stopped. The text never
// names the Allocation, its tag, its path or its job.
const FilesLeftWords = "an Allocation's files may be left at the provider"

// AllocationsLeftFile is the file in the run's private record directory that names each Allocation Close's wait left, with its phase, its
// deletion and what holds its delete: its finalizers and its conditions, whose messages may name a job or a host, so they never reach the
// text to post.
const AllocationsLeftFile = "allocations-left.txt"

// AllocationLeaving says whether Close waits for an Allocation to be gone before the stack stops. It waits for one that is being deleted,
// or whose job has ended (Ended, Failed, Lost or Refused: the phases retention releases at once, internal/lifecycle's retentionFate). It
// does not wait for a live one (its deployment still there, its job held, pending or running): nothing releases that one before down, and
// the cancel by tag after down ends its job.
func AllocationLeaving(a *v1alpha1.Allocation) bool {
	if !a.DeletionTimestamp.IsZero() {
		return true
	}
	switch a.Status.AtProvider.Phase {
	case v1alpha1.AllocationEnded, v1alpha1.AllocationFailed, v1alpha1.AllocationLost, v1alpha1.AllocationRefused:
		return true
	}
	return false
}

// AllocationHold is one Allocation as the private record and the test's log name it: its name, its phase, its deletion, and what holds
// its delete: its finalizers, and its conditions, each with its reason and message.
func AllocationHold(a *v1alpha1.Allocation) string {
	deletion := "not being deleted"
	if !a.DeletionTimestamp.IsZero() {
		deletion = "being deleted since " + a.DeletionTimestamp.UTC().Format(time.RFC3339)
	}
	finalizers := "none"
	if len(a.Finalizers) > 0 {
		finalizers = strings.Join(a.Finalizers, ", ")
	}
	var conds []string
	for _, c := range a.Status.Conditions {
		conds = append(conds, fmt.Sprintf("%s=%s (%s: %s)", c.Type, c.Status, c.Reason, c.Message))
	}
	conditions := "none"
	if len(conds) > 0 {
		conditions = strings.Join(conds, "; ")
	}
	return fmt.Sprintf("Allocation %s/%s: phase %s, %s, finalizers [%s], conditions [%s]", a.Namespace, a.Name, phaseOfAllocation(a), deletion,
		finalizers, conditions)
}

// AllocationsLeftError is Close's failure when an Allocation it waits for (AllocationLeaving) was still in the API at the end of its
// wait, or the API could not be read then. The stack stops all the same, so that Allocation's files may be left at the provider. Error
// is for the test's log, which is private, and names each Allocation; Post is the line of the text to post, which names none.
type AllocationsLeftError struct {
	// Left is each Allocation still there at the last read that told, as AllocationHold names it.
	Left []string
	// ReadErr is the failure of the wait's last read, nil when it told.
	ReadErr error
	// Waited is how long the wait ran; Cut says it was cut short to keep the stack's clean-up margin before the test's deadline.
	Waited time.Duration
	Cut    bool
}

func (e *AllocationsLeftError) Error() string {
	var b strings.Builder
	b.WriteString(FilesLeftWords)
	waited := e.Waited.Round(time.Second)
	if e.ReadErr != nil {
		fmt.Fprintf(&b, ": the run's Allocations could not be read %s into the wait before hpcburst down (%v), so whether one is still in its delete path is not known", waited, e.ReadErr)
		if len(e.Left) > 0 {
			fmt.Fprintf(&b, "; the last read that told showed %s", strings.Join(e.Left, "; "))
		}
	} else {
		fmt.Fprintf(&b, ": %s of the run still in the API %s into the wait before hpcburst down: %s", plural(len(e.Left), "Allocation"), waited, strings.Join(e.Left, "; "))
	}
	if e.Cut {
		b.WriteString("; the wait was cut short to keep the stack's clean-up margin before the test's deadline")
	}
	return b.String()
}

// Record is the private record's text: the summary, then each Allocation on a line of its own.
func (e *AllocationsLeftError) Record() string {
	return e.Error() + "\n" + strings.Join(e.Left, "\n") + "\n"
}

// Post is the line the text to post gains: the fixed words and a count, never a name, tag, path or job ID.
func (e *AllocationsLeftError) Post() string {
	if len(e.Left) == 0 {
		return "- " + FilesLeftWords + ": the run's Allocations could not be read before its stack stopped; the private record says why\n"
	}
	was := "was"
	if len(e.Left) > 1 {
		was = "were"
	}
	return fmt.Sprintf("- %s: %s of the run %s still in the API %s after the run's close began to wait for it, before its stack stopped; the private record names it\n",
		FilesLeftWords, plural(len(e.Left), "Allocation"), was, e.Waited.Round(time.Second))
}

// noteAllocationsLeft writes what a close that left an Allocation in the API says (AllocationsLeftError): each Allocation to the private
// record (AllocationsLeftFile), and the error's line to the text to post. It appends that line to the run's text, whose PASS head becomes
// FAIL since Run fails the row with the close's error. When the run wrote no text, it writes one: a FAIL head, the front's line and that
// line. Any other close error writes nothing.
func noteAllocationsLeft(rec *Recorder, cfg Config, cerr error) error {
	var e *AllocationsLeftError
	if rec == nil || !errors.As(cerr, &e) {
		return nil
	}
	var errs []error
	if err := rec.SaveText(AllocationsLeftFile, e.Record()); err != nil {
		errs = append(errs, fmt.Errorf("the private record of the Allocations left in the API could not be written: %w", err))
	}
	post, ok, err := rec.ReadText(PostsFile)
	switch {
	case err != nil:
		errs = append(errs, fmt.Errorf("the text to post could not be read to say an Allocation's files may be left: %w", err))
	case ok:
		if !strings.HasSuffix(post, "\n") {
			post += "\n"
		}
		post = failHead(post, cfg.Row) + e.Post()
	case ValidFrontLabel(cfg.FrontLabel) != nil:
		// No text can be written without the front's label: the private record and the log still name the Allocation.
	default:
		post, ok = InsertFrontLine(fmt.Sprintf("%s: FAIL (posts to %s)\n", cfg.Row.Name, cfg.Row.PostsTo)+e.Post(), cfg.FrontLabel), true
	}
	if err == nil && ok {
		if serr := rec.SaveText(PostsFile, post); serr != nil {
			errs = append(errs, fmt.Errorf("the text to post could not be written to say an Allocation's files may be left: %w", serr))
		}
	}
	return errors.Join(errs...)
}

// failHead turns a text's PASS head (verdictLine's) into FAIL; any other head is left as it is, the line added below it saying why the
// row failed.
func failHead(post string, row Row) string {
	pass := row.Name + ": PASS (posts to "
	if strings.HasPrefix(post, pass) {
		return row.Name + ": FAIL (posts to " + strings.TrimPrefix(post, pass)
	}
	return post
}
