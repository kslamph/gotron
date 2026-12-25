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
	expect(t, logs, "fallback upstream: Wallet/GetAccount failed: Unavailable")
	account()
	*clock = clock.Add(upstreamLogInterval - time.Second)
	account()
	expect(t, logs)
	if _, err := node.ListWitnesses(ctx, false); err == nil {
		t.Fatal("ListWitnesses succeeded")
	}
	expect(t, logs, "fallback upstream: Wallet/ListWitnesses failed: Unavailable")
	*clock = clock.Add(time.Second)
	account()
	expect(t, logs, "fallback upstream: Wallet/GetAccount failed: Unavailable (2 more since the last report)")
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
	expect(t, logs, "fallback upstream: Wallet/ListWitnesses failed: DeadlineExceeded")
}

func TestUpstreamLogUnverified(t *testing.T) {
	up := &downUpstream{genErr: status.Error(codes.Unavailable, secret)}
	node, logs, _ := newNode(t, errUnrouted, Upstreams{Solidity: up})
	if err := node.Verify(context.Background()); err != nil {
		t.Fatal(err)
	}
	expect(t, logs, "fallback upstream: WalletSolidity/GetBlockByNum (chain check) failed: Unavailable")
	_, _ = node.GetAccount(context.Background(), tron.Address{0: 0x41}, true)
	expect(t, logs, "fallback upstream: WalletSolidity/GetAccount failed: solidity node upstream: cannot verify its chain")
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
		expect(t, logs, "fallback upstream: eth_getStorageAt failed: "+want)
	}
}

func TestUpstreamLogNilAndConcurrent(t *testing.T) {
	up := &downUpstream{genesis: genesisBlock, err: status.Error(codes.Unavailable, "")}
	quiet := WithUpstreams(followed{newLocal(t, errUnrouted), genesisID(t)}, Upstreams{Full: up})
	t.Cleanup(quiet.Close)
	_, _ = quiet.ListWitnesses(context.Background(), false)

	logs := &logCapture{}
	l := newUpstreamLog(logs.logf)
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			l.failed(context.Background(), "/protocol.Wallet/GetAccount", status.Error(codes.Unavailable, ""))
		}()
	}
	wg.Wait()
	expect(t, logs, "fallback upstream: Wallet/GetAccount failed: Unavailable")
}
