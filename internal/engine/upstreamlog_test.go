package engine

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/follower"
	"github.com/kslamph/gotron/internal/forkfetch"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const secret = "SECRET-API-KEY"

// downUpstream serves genesis as block 0 and empty messages otherwise, unless
// an error is set.
type downUpstream struct {
	grpc.ClientConnInterface
	genesis      *core.Block
	err, genErr  error
	genesisCalls int
	during       func() // run on non-genesis calls, before err is returned
}

func (u *downUpstream) Invoke(_ context.Context, method string, args, reply any, _ ...grpc.CallOption) error {
	if n, ok := args.(*api.NumberMessage); ok && n.Num == 0 && strings.HasSuffix(method, "/GetBlockByNum") {
		u.genesisCalls++
		if u.genErr != nil {
			return u.genErr
		}
		proto.Merge(reply.(proto.Message), u.genesis)
		return nil
	}
	if u.during != nil {
		u.during()
	}
	return u.err
}

type downStorage struct {
	forkfetch.StorageUpstream
	genesis tron.BlockID
	err     error
}

func (s downStorage) BlockHash(context.Context, uint64) (forkfetch.Hash, error) {
	return forkfetch.Hash(s.genesis), nil
}

func (s downStorage) StorageAt(context.Context, forkfetch.Address, forkfetch.Hash) (forkfetch.Hash, error) {
	return forkfetch.Hash{}, s.err
}

type logCapture struct {
	mu    sync.Mutex
	lines []string
}

func (c *logCapture) logf(format string, args ...any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lines = append(c.lines, fmt.Sprintf(format, args...))
}

// take returns and forgets the lines so far.
func (c *logCapture) take() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	lines := c.lines
	c.lines = nil
	return lines
}

func genesisID(t *testing.T) tron.BlockID {
	t.Helper()
	id, err := follower.ComputeBlockID(genesisBlock)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// newLocal is a follower backend that answers every read used here with fail.
func newLocal(t *testing.T, fail error) *backend.FakeBackend {
	t.Helper()
	local := backend.NewFakeBackend(backend.ModeFollower)
	t.Cleanup(local.Events().Close)
	if fail != nil {
		for _, m := range []string{"GetAccount", "ListWitnesses", "GetStorageAt"} {
			local.Fail[m] = fail
		}
	}
	return local
}

// followed is local with the genesis of genesisBlock.
type followed struct {
	*backend.FakeBackend
	id tron.BlockID
}

func (f followed) GenesisBlockID() tron.BlockID { return f.id }

func newNode(t *testing.T, fail error, u Upstreams) (*FallbackBackend, *logCapture, *time.Time) {
	t.Helper()
	logs := &logCapture{}
	u.Logf = logs.logf
	node := WithUpstreams(followed{newLocal(t, fail), genesisID(t)}, u)
	t.Cleanup(node.Close)
	clock := time.Unix(1000, 0)
	node.log.now = func() time.Time { return clock }
	return node, logs, &clock
}

func expect(t *testing.T, logs *logCapture, want ...string) {
	t.Helper()
	got := logs.take()
	if !slices.Equal(got, want) {
		t.Fatalf("logged %q, want %q", got, want)
	}
}

var errUnrouted = backend.ErrUnsupportedInFollowerMode

func TestUpstreamLogFailureAndThrottle(t *testing.T) {
	up := &downUpstream{genesis: genesisBlock, err: status.Error(codes.Unavailable, "bad key "+secret)}
	node, logs, clock := newNode(t, errUnrouted, Upstreams{Full: up})
	ctx := context.Background()
	account := func() {
		t.Helper()
		if _, err := node.GetAccount(ctx, tron.Address{0: 0x41}, false); !errors.Is(err, backend.ErrUpstream) {
			t.Fatalf("GetAccount: %v", err)
		}
	}
	account()
	expect(t, logs, "fallback upstream: Wallet/GetAccount failed: Unavailable after 0s")
	account()
	*clock = clock.Add(upstreamLogInterval - time.Second)
	account()
	expect(t, logs)
	if _, err := node.ListWitnesses(ctx, false); err == nil {
		t.Fatal("ListWitnesses succeeded")
	}
	expect(t, logs, "fallback upstream: Wallet/ListWitnesses failed: Unavailable after 0s")
	*clock = clock.Add(time.Second)
	account()
	expect(t, logs, "fallback upstream: Wallet/GetAccount failed: Unavailable after 0s (2 more since the last report)")
}

func TestUpstreamLogSilence(t *testing.T) {
	ctx := context.Background()
	addr := tron.Address{0: 0x41}

	// An empty upstream reply is ErrNotFound, not a failure.
	up := &downUpstream{genesis: genesisBlock}
	for _, miss := range []error{backend.ErrNotFound, errUnrouted} {
		node, logs, _ := newNode(t, miss, Upstreams{Full: up})
		if _, err := node.GetAccount(ctx, addr, false); !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("GetAccount: %v", err)
		}
		expect(t, logs)
	}

	// No upstream to route to.
	node, logs, _ := newNode(t, errUnrouted, Upstreams{})
	if _, err := node.GetAccount(ctx, addr, false); !errors.Is(err, errUnrouted) {
		t.Fatalf("GetAccount: %v", err)
	}
	expect(t, logs)

	// A local hit asks nothing.
	node, logs, _ = newNode(t, nil, Upstreams{Full: &downUpstream{genErr: status.Error(codes.Unavailable, "")}})
	_, _ = node.ListWitnesses(ctx, false)
	expect(t, logs)

	// The caller gave up.
	up = &downUpstream{genesis: genesisBlock, err: status.Error(codes.Canceled, "")}
	node, logs, _ = newNode(t, errUnrouted, Upstreams{Full: up})
	_, _ = node.GetAccount(ctx, addr, false)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, _ = node.GetAccount(cancelled, addr, false)
	expect(t, logs)
}

func TestUpstreamLogDeadline(t *testing.T) {
	up := &downUpstream{genesis: genesisBlock, err: status.Error(codes.DeadlineExceeded, "")}
	node, logs, _ := newNode(t, errUnrouted, Upstreams{Full: up})
	_, _ = node.ListWitnesses(context.Background(), false)
	expect(t, logs, "fallback upstream: Wallet/ListWitnesses failed: DeadlineExceeded after 0s")
}

func TestUpstreamLogUnverified(t *testing.T) {
	up := &downUpstream{genErr: status.Error(codes.Unavailable, secret)}
	node, logs, _ := newNode(t, errUnrouted, Upstreams{Solidity: up})
	if err := node.Verify(context.Background()); err != nil {
		t.Fatal(err)
	}
	expect(t, logs, "fallback upstream: WalletSolidity/GetBlockByNum (chain check) failed: Unavailable after 0s")
	_, _ = node.GetAccount(context.Background(), tron.Address{0: 0x41}, true)
	expect(t, logs, "fallback upstream: WalletSolidity/GetAccount failed: solidity node upstream: cannot verify its chain after 0s")
}

func TestUpstreamLogChainMismatch(t *testing.T) {
	other := &core.Block{BlockHeader: &core.BlockHeader{RawData: &core.BlockHeaderRaw{Timestamp: 2}}}
	up := &downUpstream{genesis: other}
	node, logs, clock := newNode(t, errUnrouted, Upstreams{Full: up})
	if err := node.Verify(context.Background()); !errors.Is(err, ErrChainMismatch) {
		t.Fatal(err)
	}
	check := func(method string) {
		t.Helper()
		got := logs.take()
		if len(got) != 1 || !strings.HasPrefix(got[0], "fallback upstream: "+method+" failed: ") ||
			!strings.Contains(got[0], "different chain") {
			t.Fatalf("logged %q", got)
		}
	}
	check("Wallet/GetBlockByNum (chain check)")
	// The verdict is cached, but the rejected reads are still reported.
	for range 3 {
		_, _ = node.ListWitnesses(context.Background(), false)
	}
	check("Wallet/ListWitnesses")
	*clock = clock.Add(upstreamLogInterval)
	_, _ = node.ListWitnesses(context.Background(), false)
	check("Wallet/ListWitnesses")
	if up.genesisCalls != 1 {
		t.Fatalf("genesis asked %d times", up.genesisCalls)
	}
}

func TestUpstreamLogStorage(t *testing.T) {
	for want, err := range map[string]error{
		"HTTP 401":                   &forkfetch.UpstreamError{Op: "eth_getStorageAt", Status: http.StatusUnauthorized, Message: secret},
		"HTTP 200, rpc error -32000": &forkfetch.UpstreamError{Status: 200, Code: -32000, Message: secret},
		"HTTP 404": fmt.Errorf("%w: %w", forkfetch.ErrStorageFetchUnavailable,
			&forkfetch.UpstreamError{Status: http.StatusNotFound, Message: secret}),
		"transport error":  errors.New("custom upstream says " + secret),
		"DeadlineExceeded": &forkfetch.UpstreamError{Err: context.DeadlineExceeded},
	} {
		node, logs, _ := newNode(t, errUnrouted, Upstreams{Storage: downStorage{genesis: genesisID(t), err: err}})
		_, _ = node.GetStorageAt(context.Background(), tron.Address{0: 0x41}, tron.Hash{})
		expect(t, logs, "fallback upstream: eth_getStorageAt failed: "+want+" after 0s")
	}
}

func TestUpstreamLogNilAndConcurrent(t *testing.T) {
	up := &downUpstream{genesis: genesisBlock, err: status.Error(codes.Unavailable, "")}
	quiet := WithUpstreams(followed{newLocal(t, errUnrouted), genesisID(t)}, Upstreams{Full: up})
	t.Cleanup(quiet.Close)
	_, _ = quiet.ListWitnesses(context.Background(), false)

	logs := &logCapture{}
	l := newUpstreamLog(logs.logf)
	clock := time.Unix(1000, 0)
	l.now = func() time.Time { return clock }
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			l.failed(context.Background(), "/protocol.Wallet/GetAccount", clock, status.Error(codes.Unavailable, ""))
		}()
	}
	wg.Wait()
	expect(t, logs, "fallback upstream: Wallet/GetAccount failed: Unavailable after 0s")
}

// raceContext has a real-clock deadline and a canned Err, reproducing the
// server-side race where a transport timer or client reset cancels the
// context (Err == Canceled) instead of its deadline timer firing.
type raceContext struct {
	context.Context
	deadline time.Time
	err      error
}

func (c raceContext) Deadline() (time.Time, bool) { return c.deadline, true }
func (c raceContext) Err() error                  { return c.err }

// newTestLog returns a log on a frozen fake clock. Deadlines in these tests
// are real-clock times, as context deadlines are; the fake governs only
// the throttle and the reported elapsed time.
func newTestLog() (*upstreamLog, *logCapture, *time.Time) {
	logs := &logCapture{}
	l := newUpstreamLog(logs.logf)
	clock := time.Unix(1000, 0)
	l.now = func() time.Time { return clock }
	return l, logs, &clock
}

func TestUpstreamLogCanceledAtDeadline(t *testing.T) {
	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	past := time.Now().Add(-time.Second)
	deadlineLine := "fallback upstream: Wallet/GetAccount failed: DeadlineExceeded after 0s"
	for name, tc := range map[string]struct {
		ctx  context.Context
		err  error
		want []string
	}{
		"canceled after the deadline": {
			ctx:  raceContext{Context: context.Background(), deadline: past, err: context.Canceled},
			err:  status.Error(codes.Canceled, ""),
			want: []string{deadlineLine},
		},
		"canceled within the tolerance": {
			ctx:  raceContext{Context: context.Background(), deadline: time.Now().Add(deadlineTolerance / 2), err: context.Canceled},
			err:  context.Canceled,
			want: []string{deadlineLine},
		},
		"deadline exceeded with a canceled status": {
			ctx:  raceContext{Context: context.Background(), deadline: past, err: context.DeadlineExceeded},
			err:  status.Error(codes.Canceled, ""),
			want: []string{deadlineLine},
		},
		"genuine deadline exceeded": {
			ctx:  raceContext{Context: context.Background(), deadline: past, err: context.DeadlineExceeded},
			err:  context.DeadlineExceeded,
			want: []string{deadlineLine},
		},
		"early cancel well before the deadline": {
			ctx: raceContext{Context: context.Background(), deadline: time.Now().Add(time.Minute), err: context.Canceled},
			err: status.Error(codes.Canceled, ""),
		},
		"cancel without a deadline": {
			ctx: cancelledCtx,
			err: status.Error(codes.Canceled, ""),
		},
		"canceled status without a deadline": {
			ctx: context.Background(),
			err: context.Canceled,
		},
		"NotFound after the deadline": {
			ctx: raceContext{Context: context.Background(), deadline: past, err: context.Canceled},
			err: status.Error(codes.NotFound, secret),
		},
		"forkfetch NotFound after the deadline": {
			ctx: raceContext{Context: context.Background(), deadline: past, err: context.Canceled},
			err: fmt.Errorf("missing: %w", forkfetch.ErrNotFound),
		},
	} {
		t.Run(name, func(t *testing.T) {
			l, logs, clock := newTestLog()
			l.failed(tc.ctx, "/protocol.Wallet/GetAccount", *clock, tc.err)
			expect(t, logs, tc.want...)
		})
	}
}

func TestUpstreamLogCanceledDeadlineThrottled(t *testing.T) {
	l, logs, clock := newTestLog()
	ctx := raceContext{Context: context.Background(), deadline: time.Now().Add(-time.Second), err: context.Canceled}
	err := status.Error(codes.Canceled, "")
	for range 3 {
		l.failed(ctx, "/protocol.Wallet/GetAccount", *clock, err)
	}
	expect(t, logs, "fallback upstream: Wallet/GetAccount failed: DeadlineExceeded after 0s")
	*clock = clock.Add(upstreamLogInterval)
	l.failed(ctx, "/protocol.Wallet/GetAccount", *clock, err)
	expect(t, logs, "fallback upstream: Wallet/GetAccount failed: DeadlineExceeded after 0s (2 more since the last report)")
}

func TestUpstreamLogElapsed(t *testing.T) {
	// Directly: the start is the beginning of the call, on the fake clock.
	l, logs, clock := newTestLog()
	start := *clock
	*clock = clock.Add(137 * time.Millisecond)
	l.failed(context.Background(), "/protocol.Wallet/GetAccount", start, status.Error(codes.Unavailable, ""))
	expect(t, logs, "fallback upstream: Wallet/GetAccount failed: Unavailable after 137ms")

	// Through the guarded call: start is taken before verification and the
	// upstream call, so time spent in either is reported.
	up := &downUpstream{genesis: genesisBlock, err: status.Error(codes.Unavailable, "")}
	node, logs, clock := newNode(t, errUnrouted, Upstreams{Full: up})
	up.during = func() { *clock = clock.Add(250 * time.Millisecond) }
	_, _ = node.GetAccount(context.Background(), tron.Address{0: 0x41}, false)
	expect(t, logs, "fallback upstream: Wallet/GetAccount failed: Unavailable after 250ms")
}
