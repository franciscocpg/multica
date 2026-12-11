package repocache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

const progressHelperEnv = "REPOCACHE_PROGRESS_HELPER"

func TestProgressHelperProcess(t *testing.T) {
	mode := os.Getenv(progressHelperEnv)
	if mode == "" {
		return
	}
	switch mode {
	case "steady":
		deadline := time.Now().Add(time.Second)
		for i := 0; time.Now().Before(deadline); i++ {
			fmt.Fprintf(os.Stderr, "Receiving objects: %d%%\r", i%100)
			time.Sleep(50 * time.Millisecond)
		}
		fmt.Fprintln(os.Stderr, "Receiving objects: 100%, done.")
	case "endless":
		for i := 0; ; i++ {
			fmt.Fprintf(os.Stderr, "Receiving objects: %d%%\r", i%100)
			time.Sleep(50 * time.Millisecond)
		}
	case "stall":
		fmt.Fprintln(os.Stderr, "remote: Enumerating objects: 42, done.")
		time.Sleep(30 * time.Second)
	case "flood":
		line := strings.Repeat("x", 99) + "\n"
		for range 10000 {
			fmt.Fprint(os.Stderr, line)
		}
		fmt.Fprintln(os.Stderr, "fatal: last line")
		os.Exit(1)
	}
	os.Exit(0)
}

func progressHelperCommand(mode string) *exec.Cmd {
	cmd := exec.Command(os.Args[0], "-test.run=^TestProgressHelperProcess$")
	cmd.Env = append(os.Environ(), progressHelperEnv+"="+mode, "GORACE=atexit_sleep_ms=0")
	return cmd
}

func TestRunProgressCommandKeepsActiveCommandAlive(t *testing.T) {
	t.Parallel()
	limits := networkLimits{stall: 200 * time.Millisecond, ceiling: 10 * time.Second}

	started := time.Now()
	out, err := runProgressCommandContext(context.Background(), progressHelperCommand("steady"), limits)
	if err != nil {
		t.Fatalf("active command failed: %v (output %q)", err, out)
	}
	if elapsed := time.Since(started); elapsed < 4*limits.stall {
		t.Fatalf("command finished after %s, want it to outlive the %s stall timeout", elapsed, limits.stall)
	}
	if got := strings.TrimSpace(string(out)); got != "Receiving objects: 100%, done." {
		t.Fatalf("output = %q, want only the final progress line", got)
	}
}

func TestRunProgressCommandKillsStalledCommand(t *testing.T) {
	t.Parallel()
	limits := networkLimits{stall: 200 * time.Millisecond, ceiling: 10 * time.Second}

	started := time.Now()
	out, err := runProgressCommandContext(context.Background(), progressHelperCommand("stall"), limits)
	elapsed := time.Since(started)
	if err == nil || err.Error() != "git command stalled: no progress for 200ms" {
		t.Fatalf("error = %v, want stall error", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want it to wrap context.DeadlineExceeded", err)
	}
	if elapsed < limits.stall || elapsed > 5*time.Second {
		t.Fatalf("stalled command stopped after %s, want shortly after %s", elapsed, limits.stall)
	}
	if !strings.Contains(string(out), "Enumerating objects: 42, done.") {
		t.Fatalf("output = %q, want the progress written before the stall", out)
	}
}

func TestRunProgressCommandEnforcesHardCeiling(t *testing.T) {
	t.Parallel()
	limits := networkLimits{stall: 200 * time.Millisecond, ceiling: 700 * time.Millisecond}

	started := time.Now()
	_, err := runProgressCommandContext(context.Background(), progressHelperCommand("endless"), limits)
	elapsed := time.Since(started)
	if err == nil || err.Error() != "git command exceeded 700ms" {
		t.Fatalf("error = %v, want hard ceiling error", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want it to wrap context.DeadlineExceeded", err)
	}
	if elapsed < limits.ceiling || elapsed > 5*time.Second {
		t.Fatalf("command stopped after %s, want shortly after %s", elapsed, limits.ceiling)
	}
}

func TestRunProgressCommandHonoursCallerCancellation(t *testing.T) {
	t.Parallel()
	limits := networkLimits{stall: 10 * time.Second, ceiling: 10 * time.Second}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	_, err := runProgressCommandContext(ctx, progressHelperCommand("endless"), limits)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want the caller's deadline", err)
	}
	var timeout *gitTimeoutError
	if errors.As(err, &timeout) {
		t.Fatalf("error = %v, want the caller's cause rather than a git limit", err)
	}
}

func TestRunProgressCommandBoundsCapturedOutput(t *testing.T) {
	t.Parallel()
	limits := networkLimits{stall: 5 * time.Second, ceiling: 10 * time.Second}

	out, err := runProgressCommandContext(context.Background(), progressHelperCommand("flood"), limits)
	if err == nil {
		t.Fatal("flood helper exited successfully, want exit status 1")
	}
	if len(out) > maxNetworkOutputBytes {
		t.Fatalf("captured %d bytes, want at most %d", len(out), maxNetworkOutputBytes)
	}
	if !strings.HasSuffix(string(out), "fatal: last line\n") {
		t.Fatalf("captured output does not end with the last line: %q", out[max(0, len(out)-80):])
	}
}

func TestProgressOutputCollapsesCarriageReturnUpdates(t *testing.T) {
	t.Parallel()
	output := newProgressOutput(1024)
	for _, chunk := range []string{
		"Cloning into bare repository 'x'...\n",
		"Receiving objects:  1%\rReceiving ",
		"objects: 50%\r",
		"Receiving objects: 100%, done.\r\n",
		"Resolving deltas: 10%\r",
	} {
		if _, err := output.Write([]byte(chunk)); err != nil {
			t.Fatal(err)
		}
	}
	want := "Cloning into bare repository 'x'...\nReceiving objects: 100%, done.\nResolving deltas: 10%"
	if got := string(output.Bytes()); got != want {
		t.Fatalf("output = %q, want %q", got, want)
	}
}

func TestProgressOutputKeepsTail(t *testing.T) {
	t.Parallel()
	output := newProgressOutput(16)
	for i := range 10 {
		fmt.Fprintf(output, "line %d\n", i)
	}
	fmt.Fprint(output, strings.Repeat("y", 40))
	if got := output.Bytes(); len(got) != 16 || !bytes.Equal(got, bytes.Repeat([]byte("y"), 16)) {
		t.Fatalf("output = %q, want the last 16 bytes", got)
	}
}

func TestProgressOutputRecordsActivity(t *testing.T) {
	t.Parallel()
	output := newProgressOutput(16)
	before := output.LastActivity()
	time.Sleep(10 * time.Millisecond)
	fmt.Fprint(output, "\r")
	if !output.LastActivity().After(before) {
		t.Fatal("a write without visible text did not count as activity")
	}
}

func TestNetworkLimitsDefaultWhenUnset(t *testing.T) {
	t.Parallel()
	got := networkLimitsFromContext(context.Background())
	if got.stall != 5*time.Minute || got.ceiling != 2*time.Hour {
		t.Fatalf("default limits = %+v, want 5m stall and 2h ceiling", got)
	}
	cache := New(t.TempDir(), testLogger())
	cache.SetGitStallTimeout(time.Minute)
	cache.SetGitTimeout(3 * time.Hour)
	got = networkLimitsFromContext(cache.withNetworkLimits(context.Background()))
	if got.stall != time.Minute || got.ceiling != 3*time.Hour {
		t.Fatalf("configured limits = %+v, want 1m stall and 3h ceiling", got)
	}
}
