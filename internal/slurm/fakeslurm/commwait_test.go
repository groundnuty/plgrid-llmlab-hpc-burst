package fakeslurm

// The wait for a process's name (waitForComm, keeper_test.go; issue #619). A process that was only forked carries its parent's name until its
// exec; the kernel gives it the exec'd file's name then. TestABackgroundChildNamedWithANewlineEndsWhenItsHostIsKilled read the name of the
// loop its batch shell had just forked, the moment the shell wrote the loop's PID, and on CI read "sh\n", the shell's name, so the test raced
// its own rename. These tests use a child that is a shell until a gate is opened and the newline-named shell after, so each step is ordered
// by the wait's own reads (its tick), never by a sleep.

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// gatedChild starts a shell, named "sh" by the kernel, that blocks reading a FIFO and then execs the shell again under a link whose name holds
// a newline, as the batch shell's loop does. It returns the child's PID and release, which opens the gate: the child takes its new name
// after that, and not before. It returns only once the child is named "sh": cmd.Start returns earlier than that. Go starts a process with
// vfork, so its parent runs on as soon as the child's execve lets go of the parent's memory, and the kernel sets the new name (the comm) later
// in the same execve; a read of /proc/<pid>/comm right after Start can still see this test binary's name. The child therefore first writes
// to a second FIFO: it runs shell code only once its execve has returned, and so after the kernel named it, and reading that FIFO orders
// the test after the name, with no sleep and no retry.
func gatedChild(t *testing.T) (pid int, release func()) {
	t.Helper()
	dir := t.TempDir()
	if err := os.Symlink(jobShell, filepath.Join(dir, newlineName)); err != nil {
		t.Fatal(err)
	}
	gate, ready := filepath.Join(dir, "gate"), filepath.Join(dir, "ready")
	for _, fifo := range []string{gate, ready} {
		if err := syscall.Mkfifo(fifo, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	script := `echo ready > "$3"; read x < "$1"; n=$(printf "line\\nbreak"); exec "$2/$n" -c "sleep 60"`
	cmd := exec.Command(jobShell, "-c", script, "gated", gate, dir, ready)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	// Opening the ready FIFO for reading waits for the child's open for writing, which only its shell code makes. The wait is bounded so a child
	// that dies first fails the test instead of hanging it.
	readied := make(chan error, 1)
	go func() {
		b, err := os.ReadFile(ready)
		if err == nil && string(b) != "ready\n" {
			err = fmt.Errorf("the child wrote %q, want %q", b, "ready\n")
		}
		readied <- err
	}()
	select {
	case err := <-readied:
		if err != nil {
			t.Fatalf("the child's ready signal: %v", err)
		}
	case <-time.After(waitDeadline):
		t.Fatalf("the child did not signal that it runs within %s", waitDeadline)
	}
	if b, err := os.ReadFile(fmt.Sprintf("/proc/%d/comm", cmd.Process.Pid)); err != nil || string(b) != "sh\n" {
		t.Fatalf("the child runs its shell code and is named %q (%v), want %q", b, err, "sh\n")
	}
	// Opening the FIFO for writing waits for the child's open for reading, so the release reaches it whenever it gets there.
	return cmd.Process.Pid, func() {
		if err := os.WriteFile(gate, []byte("go\n"), 0); err != nil {
			t.Errorf("open the gate: %v", err)
		}
	}
}

// A process that has been forked and not exec'd yet holds the wait: it reads the shell's name three times, the child is released on the third
// read, and the wait returns only once the name is the new one, having read the old one first. The steps are ordered by the wait's tick.
func TestWaitForCommHoldsUntilTheProcessTakesItsName(t *testing.T) {
	pid, release := gatedChild(t)
	want := newlineName + "\n"
	released := false
	first, reads, err := waitForComm(pid, want, waitDeadline, func(reads int, got string) error {
		if got != "sh\n" {
			return fmt.Errorf("read %q before the gate was opened (read %d), want the shell's name %q", got, reads, "sh\n")
		}
		if reads == 3 && !released {
			released = true
			release()
		}
		return nil
	})
	if err != nil {
		t.Fatalf("the wait: %v", err)
	}
	if first != "sh\n" {
		t.Errorf("the first read was %q, want the shell's name %q: the child was not forked and unnamed when the wait began", first, "sh\n")
	}
	if reads < 4 {
		t.Errorf("the wait returned after %d reads, want 4 or more: it read the old name three times before the gate opened", reads)
	}
	if got, err := os.ReadFile(fmt.Sprintf("/proc/%d/comm", pid)); err != nil || string(got) != want {
		t.Errorf("after the wait the child is named %q (%v), want %q", got, err, want)
	}
}

// A process that never takes the name fails the wait at its bound, naming the name it last read, the name it wanted and the bound. The bound is
// short: the test waits for the failure, not for a time, and asserts nothing about how many reads fit in it, which depends on the load.
func TestWaitForCommFailsNamingTheNameItLastRead(t *testing.T) {
	pid, _ := gatedChild(t)
	const bound = 150 * time.Millisecond
	_, _, err := waitForComm(pid, newlineName+"\n", bound, nil)
	if err == nil {
		t.Fatal("a process that never took the name passed the wait")
	}
	for _, want := range []string{"is named \"sh\\n\"", "want \"line\\nbreak\\n\"", "within " + bound.String(), fmt.Sprintf("process %d", pid)} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the error %q does not say %q", err, want)
		}
	}
}

// A first read that misses is always followed by one more before the wait fails, whatever the load: with a bound of zero, which has passed
// before the first read ends, the wait reads exactly twice, not once, so a process that took its name in that time is seen. The test has no
// clock in it: a bound that is already over is over on any machine. The child is released between the two reads, by the tick, and the wait
// then returns the new name, with no error, instead of failing on the first read.
func TestWaitForCommReadsOnceMoreAtItsBound(t *testing.T) {
	pid, release := gatedChild(t)
	want := newlineName + "\n"
	_, reads, err := waitForComm(pid, want, 0, nil)
	if err == nil || reads != 2 {
		t.Errorf("a bound of zero: %d reads and error %v, want 2 reads and the bound's error", reads, err)
	}
	// The same, with the process taking its name after the first read: only the read after the bound sees it. The tick releases the child on the
	// first read and waits for its new name to show in /proc, so the second read, the one after the bound, cannot miss.
	pid, release = gatedChild(t)
	first, reads, err := waitForComm(pid, want, 0, func(reads int, got string) error {
		if reads != 1 {
			return nil
		}
		release()
		for deadline := time.Now().Add(waitDeadline); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
			if b, rerr := os.ReadFile(fmt.Sprintf("/proc/%d/comm", pid)); rerr == nil && string(b) == want {
				return nil
			}
		}
		return errors.New("the released child did not take its name")
	})
	if err != nil || reads != 2 || first != "sh\n" {
		t.Errorf("a bound of zero, the child named after the first read: first %q, %d reads, error %v, want \"sh\\n\", 2 reads and no error", first, reads, err)
	}
}

// A process that is gone fails the wait at once, as such: an exec that failed leaves a zombie, whose comm reads on as the shell's name, and the
// wait would otherwise run to its bound. The bound here is long, so an answer within it is the early return.
func TestWaitForCommFailsAtOnceForAProcessThatIsGone(t *testing.T) {
	cmd := exec.Command(jobShell, "-c", "exit 0")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Wait() }) // not reaped until then: a zombie, which procGone reads as gone
	_, _, err := waitForComm(cmd.Process.Pid, newlineName+"\n", waitDeadline, nil)
	if err == nil || !strings.Contains(err.Error(), "is gone") {
		t.Errorf("a process that exited: %v, want an error saying it is gone", err)
	}
}

// An error from tick ends the wait with that error: the keeper test passes the helper host's end through it.
func TestWaitForCommReturnsWhatItsTickReturns(t *testing.T) {
	pid, _ := gatedChild(t)
	stop := errors.New("the host ended")
	_, reads, err := waitForComm(pid, newlineName+"\n", waitDeadline, func(reads int, _ string) error {
		if reads == 2 {
			return stop
		}
		return nil
	})
	if !errors.Is(err, stop) || reads != 2 {
		t.Errorf("the wait returned %v after %d reads, want the tick's error after 2", err, reads)
	}
}
