package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/internal/follower"
	"github.com/kslamph/gotron/internal/forkfetch"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
)

// ErrChainMismatch means an upstream serves a different chain.
var ErrChainMismatch = errors.New("engine: upstream is on a different chain")

// Upstreams are the optional fallbacks of a follower.
type Upstreams struct {
	Full     grpc.ClientConnInterface  // a java-tron Wallet service
	Solidity grpc.ClientConnInterface  // a java-tron WalletSolidity service
	Storage  forkfetch.StorageUpstream // JSON-RPC, for GetStorageAt
	// Logf receives failed upstream calls, throttled per method; nil
	// discards them.
	Logf func(format string, args ...any)
}

// chainCheck compares an upstream's block 0 with the followed genesis. A
// verdict is remembered; a failure to ask is not, and is retried.
type chainCheck struct {
	name    string
	genesis tron.BlockID
	fetch   func(context.Context) (tron.BlockID, error)
	method  string // what fetch calls, for the log
	log     *upstreamLog

	mu   sync.Mutex
	done bool
	err  error
}

func (c *chainCheck) verify(ctx context.Context) error {
	c.mu.Lock()
	done, verdict := c.done, c.err
	c.mu.Unlock()
	if done {
		return verdict
	}
	start := c.log.now()
	id, err := c.fetch(ctx)
	if err != nil {
		c.log.failed(ctx, c.method+" (chain check)", start, err)
		if errors.Is(err, ErrChainMismatch) { // a NodePool's verdict
			c.mu.Lock()
			c.done, c.err = true, err
			c.mu.Unlock()
			return err
		}
		if e := ctx.Err(); e != nil {
			return e
		}
		return backend.Errorf(backend.ErrUpstream, "%s upstream: cannot verify its chain", c.name)
	}
	if id != c.genesis {
		verdict = fmt.Errorf("%w: %w", ErrChainMismatch, backend.Errorf(backend.ErrUpstream,
			"%s upstream has genesis %s, want %s", c.name, id.Hex(), c.genesis.Hex()))
		c.log.report(c.method+" (chain check)", describe(verdict), c.log.elapsedSince(start))
	}
	c.mu.Lock()
	c.done, c.err = true, verdict
	c.mu.Unlock()
	return verdict
}

// failed reports a call, begun at start, that could not be made or did not
// succeed. A failure to verify the chain is reported as such; verify has
// logged its cause.
func (c *chainCheck) failed(ctx context.Context, method string, start time.Time, err error) {
	var de *backend.Error
	if !errors.Is(err, ErrChainMismatch) && errors.As(err, &de) && de.Kind == backend.ErrUpstream {
		if cancelled(ctx, err) {
			if deadlineExpired(ctx) {
				c.log.report(method, codes.DeadlineExceeded.String(), c.log.elapsedSince(start))
			}
			return
		}
		c.log.report(method, de.Detail, c.log.elapsedSince(start))
		return
	}
	c.log.failed(ctx, method, start, err)
}

// guardedConn verifies the upstream before its first use.
type guardedConn struct {
	conn  grpc.ClientConnInterface
	check *chainCheck
}

func (g guardedConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	start := g.check.log.now()
	err := g.check.verify(ctx)
	if err == nil {
		err = g.conn.Invoke(ctx, method, args, reply, opts...)
	}
	if err != nil {
		g.check.failed(ctx, method, start, err)
	}
	return err
}

func (g guardedConn) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	start := g.check.log.now()
	var stream grpc.ClientStream
	err := g.check.verify(ctx)
	if err == nil {
		stream, err = g.conn.NewStream(ctx, desc, method, opts...)
	}
	if err != nil {
		g.check.failed(ctx, method, start, err)
	}
	return stream, err
}

type guardedStorage struct {
	forkfetch.StorageUpstream
	check *chainCheck
}

func (g guardedStorage) StorageAt(ctx context.Context, addr forkfetch.Address, slot forkfetch.Hash) (forkfetch.Hash, error) {
	start := g.check.log.now()
	var value forkfetch.Hash
	err := g.check.verify(ctx)
	if err == nil {
		value, err = g.StorageUpstream.StorageAt(ctx, addr, slot)
	}
	if err != nil {
		g.check.failed(ctx, "eth_getStorageAt", start, err)
	}
	return value, err
}

// FallbackBackend is a follower Backend with upstream fallback.
type FallbackBackend struct {
	backend.Backend
	checks []*chainCheck
	logs   *logStream // nil without live logs
	log    *upstreamLog
}

// WithUpstreams decorates local with backend.WithUpstreamFallback. No data is
// taken from an upstream until its genesis matches local's. With no upstreams
// it still adds local transaction building.
//
// A follower with a Full upstream also serves live logs, from that upstream's
// receipts (see logStream). It takes over the bus's log subscribe hook, so
// the caller must Close the result.
func WithUpstreams(local backend.Backend, u Upstreams) *FallbackBackend {
	out := &FallbackBackend{log: newUpstreamLog(u.Logf)}
	check := func(name, method string, fetch func(context.Context) (tron.BlockID, error)) *chainCheck {
		c := &chainCheck{name: name, genesis: local.GenesisBlockID(), fetch: fetch, method: method, log: out.log}
		out.checks = append(out.checks, c)
		return c
	}
	var full api.WalletClient
	var solidity api.WalletSolidityClient
	var opts []backend.FallbackOption
	if u.Full != nil {
		raw := api.NewWalletClient(u.Full)
		c := check("full node", api.Wallet_GetBlockByNum_FullMethodName, func(ctx context.Context) (tron.BlockID, error) {
			b, err := raw.GetBlockByNum(ctx, &api.NumberMessage{Num: 0})
			if err != nil {
				return tron.BlockID{}, err
			}
			return follower.ComputeBlockID(b)
		})
		full = api.NewWalletClient(guardedConn{u.Full, c})
	}
	if u.Solidity != nil {
		raw := api.NewWalletSolidityClient(u.Solidity)
		c := check("solidity node", api.WalletSolidity_GetBlockByNum_FullMethodName, func(ctx context.Context) (tron.BlockID, error) {
			b, err := raw.GetBlockByNum(ctx, &api.NumberMessage{Num: 0})
			if err != nil {
				return tron.BlockID{}, err
			}
			return follower.ComputeBlockID(b)
		})
		solidity = api.NewWalletSolidityClient(guardedConn{u.Solidity, c})
	}
	if u.Storage != nil {
		c := check("storage", "eth_getBlockByNumber", func(ctx context.Context) (tron.BlockID, error) {
			h, err := u.Storage.BlockHash(ctx, 0)
			return tron.BlockID(h), err
		})
		opts = append(opts, backend.WithStorageUpstream(guardedStorage{u.Storage, c}))
	}
	out.Backend = backend.WithUpstreamFallback(local, full, solidity, opts...)
	if full != nil && local.Mode() == backend.ModeFollower && local.Events() != nil {
		out.logs = newLogStream(local.Events(), full)
	}
	return out
}

// Verify checks every upstream now and returns an ErrChainMismatch if one is
// on another chain. An unreachable upstream is not an error: it is checked
// again before first use.
func (f *FallbackBackend) Verify(ctx context.Context) error {
	for _, c := range f.checks {
		if err := c.verify(ctx); errors.Is(err, ErrChainMismatch) {
			return err
		}
	}
	return nil
}

// SubscribeLogs streams live contract logs if there is a source of receipts,
// and otherwise is local's answer.
func (f *FallbackBackend) SubscribeLogs(ctx context.Context, q eventbus.LogFilter) (*eventbus.LogSubscription, error) {
	if f.logs == nil {
		return f.Backend.SubscribeLogs(ctx, q)
	}
	if f.logs.isClosed() {
		return nil, eventbus.ErrBusClosed
	}
	return f.Events().SubscribeLogs(ctx, q)
}

// Close stops the live log stream, ending its subscriptions, and waits for
// its goroutines. It is idempotent. The upstream connections stay open.
func (f *FallbackBackend) Close() {
	if f.logs != nil {
		f.logs.close()
	}
}
