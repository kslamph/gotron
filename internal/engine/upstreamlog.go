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

// failed reports err from method, unless the caller gave up on the call.
func (l *upstreamLog) failed(ctx context.Context, method string, err error) {
	if errors.Is(ctx.Err(), context.Canceled) || errors.Is(err, context.Canceled) ||
		status.Code(err) == codes.Canceled || status.Code(err) == codes.NotFound ||
		errors.Is(err, forkfetch.ErrNotFound) {
		return
	}
	l.report(method, describe(err))
}

func (l *upstreamLog) report(method, reason string) {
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
