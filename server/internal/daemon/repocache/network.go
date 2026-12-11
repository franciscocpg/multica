package repocache

import (
	"context"
	"fmt"
	"os/exec"
	"sync"
	"time"

	"github.com/multica-ai/multica/server/internal/daemon/processtree"
)

const (
	defaultGitStallTimeout = 5 * time.Minute
	defaultGitTimeout      = 2 * time.Hour
	maxNetworkOutputBytes  = 64 * 1024
)

type networkLimits struct {
	stall   time.Duration
	ceiling time.Duration
}

type networkLimitsKey struct{}

func withNetworkLimits(ctx context.Context, limits networkLimits) context.Context {
	return context.WithValue(ctx, networkLimitsKey{}, limits)
}

func networkLimitsFromContext(ctx context.Context) networkLimits {
	limits, _ := ctx.Value(networkLimitsKey{}).(networkLimits)
	if limits.stall <= 0 {
		limits.stall = defaultGitStallTimeout
	}
	if limits.ceiling <= 0 {
		limits.ceiling = defaultGitTimeout
	}
	return limits
}

type gitTimeoutError struct {
	reason string
}

func (e *gitTimeoutError) Error() string { return e.reason }

func (e *gitTimeoutError) Unwrap() error { return context.DeadlineExceeded }

func stalledError(stall time.Duration) error {
	return &gitTimeoutError{reason: fmt.Sprintf("git command stalled: no progress for %s", stall)}
}

func exceededError(ceiling time.Duration) error {
	return &gitTimeoutError{reason: fmt.Sprintf("git command exceeded %s", ceiling)}
}

func runGitNetworkCombinedOutputContext(ctx context.Context, args ...string) ([]byte, error) {
	return runProgressCommandContext(ctx, newGitCommand(args...), networkLimitsFromContext(ctx))
}

func runProgressCommandContext(parent context.Context, cmd *exec.Cmd, limits networkLimits) ([]byte, error) {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	ctx, cancelCeiling := context.WithTimeoutCause(ctx, limits.ceiling, exceededError(limits.ceiling))
	defer cancelCeiling()

	output := newProgressOutput(maxNetworkOutputBytes)
	cmd.Stdout = output
	cmd.Stderr = output
	stopWatching := watchForStall(ctx, output, limits.stall, func() { cancel(stalledError(limits.stall)) })
	err := processtree.Run(ctx, cmd, 5*time.Second)
	stopWatching()
	return output.Bytes(), err
}

func watchForStall(ctx context.Context, output *progressOutput, stall time.Duration, onStall func()) (stop func()) {
	done := make(chan struct{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		timer := time.NewTimer(stall)
		defer timer.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-timer.C:
				idle := time.Since(output.LastActivity())
				if idle >= stall {
					onStall()
					return
				}
				timer.Reset(stall - idle)
			}
		}
	}()
	return func() {
		close(done)
		<-finished
	}
}

type progressOutput struct {
	mu           sync.Mutex
	limit        int
	completed    []byte
	line         []byte
	overwrite    bool
	lastActivity time.Time
}

func newProgressOutput(limit int) *progressOutput {
	return &progressOutput{limit: limit, lastActivity: time.Now()}
}

func (o *progressOutput) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.lastActivity = time.Now()
	for _, b := range p {
		switch b {
		case '\n':
			o.completed = append(o.completed, o.line...)
			o.completed = append(o.completed, '\n')
			o.line = o.line[:0]
			o.overwrite = false
		case '\r':
			// git redraws a progress line in place with \r, so only the last
			// version of the line is kept instead of every intermediate counter.
			o.overwrite = true
		default:
			if o.overwrite {
				o.line = o.line[:0]
				o.overwrite = false
			}
			o.line = append(o.line, b)
		}
	}
	o.trimLocked()
	return len(p), nil
}

func (o *progressOutput) trimLocked() {
	if len(o.line) > o.limit {
		o.line = append(o.line[:0], o.line[len(o.line)-o.limit:]...)
	}
	if excess := len(o.completed) + len(o.line) - o.limit; excess > 0 {
		o.completed = append(o.completed[:0], o.completed[excess:]...)
	}
}

func (o *progressOutput) LastActivity() time.Time {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.lastActivity
}

func (o *progressOutput) Bytes() []byte {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]byte, 0, len(o.completed)+len(o.line))
	out = append(out, o.completed...)
	return append(out, o.line...)
}
