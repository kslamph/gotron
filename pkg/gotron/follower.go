package gotron

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kslamph/gotron/internal/follower"
	"github.com/kslamph/gotron/pb/api"

	"google.golang.org/grpc"
)

const (
	// signerLoadTimeout bounds the first load of the witness signers.
	signerLoadTimeout = 30 * time.Second

	crossCheckInterval = time.Minute
	// crossCheckDepth is how far below the head blocks are compared.
	crossCheckDepth   = 3
	crossCheckTimeout = 10 * time.Second
)

// followerTiming overrides follower intervals in tests; zero means the
// default.
type followerTiming struct {
	signerRefresh, signerGap, signerOverlap time.Duration
	crossCheck, repairGrace, repairBackoff  time.Duration
}

// genesisConn takes nothing from an upstream until its block 0 matches the
// followed chain. It guards unary calls, the only ones made through it.
type genesisConn struct {
	grpc.ClientConnInterface
	genesis BlockID

	mu      sync.Mutex
	done    bool
	verdict error
}

// verify remembers a verdict, but not a failure to ask.
func (g *genesisConn) verify(ctx context.Context) error {
	g.mu.Lock()
	done, verdict := g.done, g.verdict
	g.mu.Unlock()
	if done {
		return verdict
	}
	b, err := api.NewWalletClient(g.ClientConnInterface).GetBlockByNum(ctx, &api.NumberMessage{Num: 0})
	if err != nil {
		return fmt.Errorf("verify the upstream's chain: %w", err)
	}
	id, err := follower.ComputeBlockID(b)
	if err != nil {
		return fmt.Errorf("verify the upstream's chain: %w", err)
	}
	if id != g.genesis {
		verdict = fmt.Errorf("%w: genesis %s, want %s", ErrChainMismatch, id.Hex(), g.genesis.Hex())
	}
	g.mu.Lock()
	g.done, g.verdict = true, verdict
	g.mu.Unlock()
	return verdict
}

func (g *genesisConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if err := g.verify(ctx); err != nil {
		return err
	}
	return g.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
}

// upstreamBlocks is the follower.BlockSource of an upstream full node.
type upstreamBlocks struct{ client api.WalletClient }

func (u upstreamBlocks) BlockByNum(ctx context.Context, num int64) (*Block, error) {
	b, err := u.client.GetBlockByNum(ctx, &api.NumberMessage{Num: num})
	if err != nil {
		return nil, err
	}
	if b.GetBlockHeader().GetRawData() == nil {
		return nil, errors.New("gotron: the upstream has no such block")
	}
	return b, nil
}

// crossChecker compares followed blocks with the upstream's. It only reports.
type crossChecker struct {
	source     follower.BlockSource
	eng        *follower.Engine
	logf       func(string, ...any)
	mismatches atomic.Int64
}

func (c *crossChecker) run(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = crossCheckInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.check(ctx)
		}
	}
}

func (c *crossChecker) check(ctx context.Context) {
	head, ok := c.eng.Head()
	if !ok {
		return
	}
	num := head.GetBlockHeader().GetRawData().GetNumber() - crossCheckDepth
	ours, ok := c.localID(num)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, crossCheckTimeout)
	defer cancel()
	block, err := c.source.BlockByNum(ctx, num)
	if err != nil || block.GetBlockHeader().GetRawData().GetNumber() != num {
		return
	}
	theirs, err := follower.ComputeBlockID(block)
	if err != nil || theirs == ours {
		return
	}
	// A reorg during the call is not a disagreement.
	if now, ok := c.localID(num); !ok || now != ours {
		return
	}
	c.mismatches.Add(1)
	c.logf("follower: block %d is %s here but %s at the upstream", num, ours.Hex(), theirs.Hex())
}

func (c *crossChecker) localID(num int64) (BlockID, bool) {
	b, ok := c.eng.BlockByNum(num)
	if !ok {
		return BlockID{}, false
	}
	id, err := follower.ComputeBlockID(b)
	return id, err == nil
}

// FollowerEngineStats are the counters of the follower engine.
type FollowerEngineStats = follower.Stats

// FollowerStats is a snapshot of a follower.
type FollowerStats struct {
	FollowerEngineStats
	UpstreamMismatches    int64 // followed blocks the upstream disagreed with
	SignerRefreshFailures int64
	SignerCount           int // active witnesses whose signers are loaded
}

// FollowerStats returns the follower's counters, or false outside follower
// mode or when the node is not running.
func (n *Node) FollowerStats() (FollowerStats, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.stopped || n.backend == nil || n.followerStats == nil {
		return FollowerStats{}, false
	}
	return n.followerStats(), true
}

func (n *Node) logf(format string, args ...any) {
	if n.o.logf != nil {
		n.o.logf(format, args...)
	}
}
