package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/kslamph/gotron/internal/forkfetch"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const upstreamLogInterval = 10 * time.Second

// deadlineTolerance is how far before a context deadline a cancellation may
// arrive and still be reported as that deadline expiring. On a gRPC server
// request the client's deadline is enforced by racing timers: the context
// deadline, the transport's stream-close timer (which cancels the context),
// and the client's own reset at its deadline. The latter two can land a few
// milliseconds before this process's context timer, by local scheduling and
// transport jitter alone, so 50ms gives an order of magnitude of headroom
// over that jitter while staying far below the deadlines clients set
// (seconds), which a tolerance of seconds would misclassify genuine early
// cancellations against. A cancel in this window is indistinguishable from
// the race it exists to absorb, and reporting it as the deadline is the
// useful answer.
const deadlineTolerance = 50 * time.Millisecond

// upstreamLog reports failed upstream calls: the first of a method at once,
// then at most one per upstreamLogInterval, so that a dead upstream cannot
// flood the log.
//
// It never writes an upstream's own text (status messages, response bodies,
// errors of a custom upstream), which may echo API keys; see describe.
type upstreamLog struct {
	logf func(string, ...any) // nil discards
	now  func() time.Time

	mu      sync.Mutex
	methods map[string]*methodLog
}

type methodLog struct {
	last       time.Time
	suppressed int
}

func newUpstreamLog(logf func(string, ...any)) *upstreamLog {
	return &upstreamLog{logf: logf, now: time.Now, methods: map[string]*methodLog{}}
}

// failed reports err from method, which began at start, unless the caller
// gave up on the call well before its deadline.
func (l *upstreamLog) failed(ctx context.Context, method string, start time.Time, err error) {
	if status.Code(err) == codes.NotFound || errors.Is(err, forkfetch.ErrNotFound) {
		return
	}
	if cancelled(ctx, err) {
		if deadlineExpired(ctx) {
			l.report(method, codes.DeadlineExceeded.String(), l.elapsedSince(start))
		}
		return
	}
	l.report(method, describe(err), l.elapsedSince(start))
}

// cancelled reports whether the caller, the transport, or the upstream
// cancelled the call, as opposed to it failing or its deadline expiring.
func cancelled(ctx context.Context, err error) bool {
	return errors.Is(ctx.Err(), context.Canceled) || errors.Is(err, context.Canceled) ||
		status.Code(err) == codes.Canceled
}

// deadlineExpired reports whether ctx had a deadline that has been reached,
// allowing deadlineTolerance for a cancellation that raced ahead of it.
//
// This deliberately reads the real clock, not the log's injectable one:
// context deadlines are computed from the real clock, while the injectable
// clock may be a fake in tests (throttle and elapsed accounting use it).
// Comparing a real deadline against a fake now would misclassify cancels
// whose deadlines are expressed in the other clock's time.
func deadlineExpired(ctx context.Context) bool {
	deadline, ok := ctx.Deadline()
	if !ok {
		return false
	}
	return !time.Now().Before(deadline.Add(-deadlineTolerance))
}

// elapsedSince is the call's duration on the log's clock, never negative:
// a fake clock may be reset between calls, but start is taken from the same
// clock within a call.
func (l *upstreamLog) elapsedSince(start time.Time) time.Duration {
	if d := l.now().Sub(start); d > 0 {
		return d
	}
	return 0
}

func (l *upstreamLog) report(method, reason string, elapsed time.Duration) {
	if l.logf == nil {
		return
	}
	method = strings.TrimPrefix(method, "/protocol.")
	now := l.now()
	l.mu.Lock()
	m := l.methods[method]
	if m == nil {
		m = &methodLog{}
		l.methods[method] = m
	} else if now.Sub(m.last) < upstreamLogInterval {
		m.suppressed++
		l.mu.Unlock()
		return
	}
	suppressed := m.suppressed
	m.last, m.suppressed = now, 0
	l.mu.Unlock()
	reason = fmt.Sprintf("%s after %s", reason, elapsed.Round(time.Millisecond))
	if suppressed > 0 {
		reason = fmt.Sprintf("%s (%d more since the last report)", reason, suppressed)
	}
	l.logf("fallback upstream: %s failed: %s", method, reason)
}

// describe classifies err using only text that is ours.
func describe(err error) string {
	switch {
	case errors.Is(err, ErrChainMismatch):
		return err.Error() // built by chainCheck from block ids
	case errors.Is(err, context.DeadlineExceeded):
		return codes.DeadlineExceeded.String()
	}
	var ue *forkfetch.UpstreamError
	if errors.As(err, &ue) {
		switch {
		case ue.Code != 0:
			return fmt.Sprintf("HTTP %d, rpc error %d", ue.Status, ue.Code)
		case ue.Status != 0:
			return fmt.Sprintf("HTTP %d", ue.Status)
		}
		return "transport error"
	}
	if s, ok := status.FromError(err); ok {
		return s.Code().String()
	}
	return "transport error"
}
