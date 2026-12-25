package follower

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/encoding/protowire"

	"google.golang.org/protobuf/proto"
)

const testAnchor = 1000

var errNotYet = errors.New("block not available")

// fakeSource serves a canonical chain by height.
type fakeSource struct {
	mu     sync.Mutex
	blocks map[int64]*core.Block
	down   bool
	calls  int
	// hang, when set, receives once per call, which then blocks until its
	// context ends.
	hang chan struct{}
}

func newFakeSource(blocks []*core.Block) *fakeSource {
	s := &fakeSource{blocks: make(map[int64]*core.Block)}
	for _, b := range blocks {
		s.blocks[b.GetBlockHeader().GetRawData().GetNumber()] = b
	}
	return s
}

func (s *fakeSource) BlockByNum(ctx context.Context, num int64) (*core.Block, error) {
	s.mu.Lock()
	s.calls++
	b, down, hang := s.blocks[num], s.down, s.hang
	s.mu.Unlock()
	if hang != nil {
		select {
		case hang <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if down || b == nil {
		return nil, errNotYet
	}
	return b, nil
}

func (s *fakeSource) setDown(down bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.down = down
}

func (s *fakeSource) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// syncTransport is a transport that also implements BlockSyncer.
type syncTransport struct {
	fakeTransport
	chain   []*core.Block // canonical, ascending
	ids     []tron.BlockID
	hang    chan struct{}
	smu     sync.Mutex
	summary []tron.BlockID // last received
}

func newSyncTransport(t *testing.T, chain []*core.Block) *syncTransport {
	t.Helper()
	s := &syncTransport{chain: chain}
	for _, b := range chain {
		s.ids = append(s.ids, blockIDOf(t, b))
	}
	return s
}

func (s *syncTransport) SyncBlocks(ctx context.Context, summary []tron.BlockID, deliver func([]*core.Block) error) error {
	s.smu.Lock()
	s.summary = slices.Clone(summary)
	s.smu.Unlock()
	if s.hang != nil {
		select {
		case s.hang <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return ctx.Err()
	}
	for i := len(summary) - 1; i >= 0; i-- {
		at := slices.Index(s.ids, summary[i])
		if at < 0 {
			continue
		}
		for rest := s.chain[at+1:]; len(rest) > 0; {
			n := min(50, len(rest))
			if err := deliver(rest[:n]); err != nil {
				return err
			}
			rest = rest[n:]
		}
		return nil
	}
	return errors.New("no common block")
}

func buildChain(t *testing.T, cb *chainBuilder, ws []witnessKey, n int) []*core.Block {
	t.Helper()
	out := make([]*core.Block, n)
	for i := range out {
		out[i] = cb.block(ws[i%len(ws)], nil)
	}
	return out
}

var (
	longOnce  sync.Once
	longBlock []*core.Block
)

// longChain returns the first n of 1000 signed blocks from testAnchor, built
// once and shared: callers must not modify them.
func longChain(t *testing.T, n int) []*core.Block {
	t.Helper()
	longOnce.Do(func() {
		ws := defaultWitnesses(4)
		longBlock = buildChain(t, newChain(t, ws, testAnchor), ws, 1000)
	})
	if len(longBlock) != 1000 {
		t.Fatal("shared chain was not built")
	}
	return longBlock[:n:n]
}

// forkFrom builds n blocks on top of parent, signed differently from
// buildChain so they never collide with it.
func forkFrom(t *testing.T, cb *chainBuilder, parent *core.Block, ws []witnessKey, n int) []*core.Block {
	t.Helper()
	id := blockIDOf(t, parent)
	height := parent.GetBlockHeader().GetRawData().GetNumber()
	out := make([]*core.Block, n)
	for i := range out {
		height++
		// buildChain from testAnchor signs with ws[(height-testAnchor)%len].
		out[i] = cb.blockFrom(height, id, ws[(height-testAnchor+1)%int64(len(ws))], nil)
		id = blockIDOf(t, out[i])
	}
	return out
}

// forgedOrphan is a validly signed block whose parent does not exist.
func forgedOrphan(t *testing.T, cb *chainBuilder, w witnessKey, height int64, salt byte) *core.Block {
	t.Helper()
	return cb.blockFrom(height, tron.BlockID{0: 0xFF, 31: salt}, w, nil)
}

func repairConfig(src BlockSource) Config {
	return Config{
		WitnessMode:      WitnessStrict,
		Workers:          1,
		BlockSource:      src,
		RepairGrace:      10 * time.Millisecond,
		RepairBackoffMin: 5 * time.Millisecond,
		RepairBackoffMax: 40 * time.Millisecond,
	}
}

// longConfig is repairConfig without witness-signature recovery, which
// dominates the long-chain tests under -race; the shorter repair tests cover
// it with WitnessStrict.
func longConfig(src BlockSource) Config {
	cfg := repairConfig(src)
	cfg.WitnessMode = WitnessOff
	return cfg
}

func startRepairEngine(t *testing.T, cfg Config, transport P2PTransport) (*Engine, *eventbus.BlockSubscription) {
	t.Helper()
	bus := eventbus.New(eventbus.Config{})
	sub := subscribeBlocks(t, bus, 0)
	eng := NewEngine(cfg, bus, transport)
	if err := eng.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(eng.Stop)
	return eng, sub
}

func feed(t *testing.T, eng *Engine, blocks ...*core.Block) {
	t.Helper()
	for _, b := range blocks {
		if err := eng.HandleBlock(b); err != nil {
			t.Fatal(err)
		}
	}
}

// expectHeights requires the next events to be BlockNew for chain, in order.
func expectHeights(t *testing.T, sub *eventbus.BlockSubscription, chain []*core.Block) {
	t.Helper()
	for _, want := range chain {
		ev := recvBlock(t, sub)
		if ev.Type != eventbus.BlockNew || ev.BlockID != blockIDOf(t, want) {
			t.Fatalf("event %s@%d, want NEW@%d", btypeName(ev.Type), ev.Height,
				want.GetBlockHeader().GetRawData().GetNumber())
		}
	}
}

func waitHealed(t *testing.T, eng *Engine, height int64) Stats {
	t.Helper()
	waitFor(t, "head to catch up", func() bool {
		s := eng.Stats()
		return s.HeadHeight == height && s.HeadLag == 0 && !s.Stalled && s.LastRepairError == ""
	})
	return eng.Stats()
}

func TestRepairOneMissingBlock(t *testing.T) {
	t.Parallel()
	chain := longChain(t, 1000)
	eng, sub := startRepairEngine(t, longConfig(newFakeSource(chain)), nil)
	feed(t, eng, chain[:500]...)
	feed(t, eng, chain[501:]...)
	expectHeights(t, sub, chain)
	s := waitHealed(t, eng, testAnchor+999)
	if s.HighestSeen != testAnchor+999 || s.BackfilledBlocks == 0 || s.BackfillAttempts == 0 || s.LastBlockAtMs == 0 {
		t.Fatalf("stats = %+v", s)
	}
}

func TestRepairGapLargerThanBuffer(t *testing.T) {
	t.Parallel()
	chain := longChain(t, 600)
	eng, sub := startRepairEngine(t, longConfig(newFakeSource(chain)), nil)
	feed(t, eng, chain[0], chain[599])
	expectHeights(t, sub, chain)
	if s := waitHealed(t, eng, testAnchor+599); s.BackfilledBlocks != 598 {
		t.Fatalf("backfilled = %d, want 598", s.BackfilledBlocks)
	}
}

func TestRepairBufferAlreadyFull(t *testing.T) {
	t.Parallel()
	ws := defaultWitnesses(4)
	cb := newChain(t, ws, testAnchor)
	chain := buildChain(t, cb, ws, 30)
	cfg := repairConfig(newFakeSource(chain))
	cfg.MaxBufferedBlocks = 8
	// Fill before Start so that repair cannot run until the buffer is full.
	bus := eventbus.New(eventbus.Config{})
	sub := subscribeBlocks(t, bus, 0)
	eng := NewEngine(cfg, bus, nil)
	t.Cleanup(eng.Stop)
	feed(t, eng, chain[0])
	for i := range 8 {
		feed(t, eng, forgedOrphan(t, cb, ws[0], testAnchor+5+int64(i), byte(i)))
	}
	feed(t, eng, chain[2:]...) // chain[1] missed; all of these are dropped
	if s := eng.Stats(); s.BufferedDropped == 0 {
		t.Fatalf("buffer not full: %+v", s)
	}
	if err := eng.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	expectHeights(t, sub, chain)
	waitHealed(t, eng, testAnchor+29)
}

// orphanedHead sets up a head on a branch of depth orphans above common
// blocks, then announces only the canonical tip.
func orphanedHead(t *testing.T, cfg Config, common, orphans int) (eng *Engine, sub *eventbus.BlockSubscription, src *fakeSource, canon, orphaned []*core.Block) {
	t.Helper()
	ws := defaultWitnesses(4)
	cb := newChain(t, ws, testAnchor)
	canon = buildChain(t, cb, ws, common+orphans+5)
	orphaned = forkFrom(t, cb, canon[common-1], ws, orphans)
	src = newFakeSource(canon)
	cfg.BlockSource = src
	eng, sub = startRepairEngine(t, cfg, nil)
	feed(t, eng, canon[:common]...)
	feed(t, eng, orphaned...)
	expectHeights(t, sub, canon[:common])
	expectHeights(t, sub, orphaned)
	feed(t, eng, canon[len(canon)-1])
	return eng, sub, src, canon, orphaned
}

func expectReorg(t *testing.T, sub *eventbus.BlockSubscription, canon, orphaned []*core.Block, common int) {
	t.Helper()
	ev := recvBlock(t, sub)
	if ev.Type != eventbus.BlockReorg || !slices.Equal(ev.RemovedBlocks, orphaned) {
		t.Fatalf("event %s@%d removed=%d, want REORG removing %d", btypeName(ev.Type), ev.Height,
			len(ev.RemovedBlocks), len(orphaned))
	}
	expectHeights(t, sub, canon[common:])
}

func TestRepairHeadOnOrphanedBranch(t *testing.T) {
	t.Parallel()
	eng, sub, _, canon, orphaned := orphanedHead(t, repairConfig(nil), 5, 3)
	expectReorg(t, sub, canon, orphaned, 5)
	if s := waitHealed(t, eng, testAnchor+int64(len(canon))-1); s.Reorgs != 1 {
		t.Fatalf("stats = %+v", s)
	}
}

// The deepest repairable fork has its common ancestor on the last retained
// height, which takes exactly RecentBlocks fetched blocks to reach.
func TestRepairDeepestForkInWindow(t *testing.T) {
	t.Parallel()
	cfg := repairConfig(nil)
	cfg.RecentBlocks = 8
	eng, sub, _, canon, orphaned := orphanedHead(t, cfg, 5, 7)
	expectReorg(t, sub, canon, orphaned, 5)
	waitHealed(t, eng, testAnchor+int64(len(canon))-1)
}

func TestRepairNoCommonAncestorStalls(t *testing.T) {
	t.Parallel()
	cfg := repairConfig(nil)
	cfg.RecentBlocks = 8
	cfg.RepairBackoffMin, cfg.RepairBackoffMax = 20*time.Millisecond, 20*time.Millisecond
	start := time.Now()
	eng, sub, src, _, orphaned := orphanedHead(t, cfg, 5, 8)
	head := orphaned[len(orphaned)-1]
	waitFor(t, "stalled and retrying", func() bool {
		s := eng.Stats()
		return s.Stalled && s.BackfillAttempts >= 3
	})
	if got, ok := eng.Head(); !ok || got != head {
		t.Fatal("head moved without a common ancestor")
	}
	s := eng.Stats()
	calls := src.callCount()
	if s.LastRepairError == "" || s.BackfillFailures == 0 || s.Reorgs != 0 {
		t.Fatalf("stats = %+v", s)
	}
	if bound := (int(time.Since(start)/cfg.RepairBackoffMin) + 2) * cfg.RecentBlocks; calls > bound {
		t.Fatalf("%d fetches, want <= %d", calls, bound)
	}
	select {
	case ev := <-sub.C():
		t.Fatalf("unexpected event %s@%d", btypeName(ev.Type), ev.Height)
	default:
	}
}

func TestRepairSourceRecovers(t *testing.T) {
	t.Parallel()
	ws := defaultWitnesses(4)
	chain := buildChain(t, newChain(t, ws, testAnchor), ws, 20)
	src := newFakeSource(chain)
	src.setDown(true)
	eng, sub := startRepairEngine(t, repairConfig(src), nil)
	feed(t, eng, chain[0], chain[19])
	waitFor(t, "stalled", func() bool { return eng.Stats().Stalled })
	if s := eng.Stats(); s.HeadHeight != testAnchor || s.HeadLag != 19 || s.BackfillFailures < stallAfter || s.LastRepairError == "" {
		t.Fatalf("stats = %+v", s)
	}
	src.setDown(false)
	expectHeights(t, sub, chain)
	waitHealed(t, eng, testAnchor+19)
}

func TestRepairNoSourceStalls(t *testing.T) {
	t.Parallel()
	ws := defaultWitnesses(4)
	chain := buildChain(t, newChain(t, ws, testAnchor), ws, 3)
	eng, _ := startRepairEngine(t, repairConfig(nil), &fakeTransport{})
	feed(t, eng, chain[0], chain[2])
	waitFor(t, "stalled", func() bool { return eng.Stats().Stalled })
	feed(t, eng, chain[1]) // late gossip still heals
	waitHealed(t, eng, testAnchor+2)
}

func TestRepairForgedOrphanIsBounded(t *testing.T) {
	t.Parallel()
	ws := defaultWitnesses(4)
	cb := newChain(t, ws, testAnchor)
	chain := buildChain(t, cb, ws, 5)
	src := newFakeSource(chain) // nothing beyond the initial head
	cfg := repairConfig(src)
	cfg.RepairBackoffMin, cfg.RepairBackoffMax = 20*time.Millisecond, 80*time.Millisecond
	eng, _ := startRepairEngine(t, cfg, nil)
	feed(t, eng, chain...)
	start := time.Now()
	feed(t, eng, forgedOrphan(t, cb, ws[0], testAnchor+500, 1))

	// Idle head: 20, 40, then 80ms apart.
	time.Sleep(250 * time.Millisecond)
	calls := src.callCount()
	if bound := int(time.Since(start)/cfg.RepairBackoffMax) + 4; calls == 0 || calls > bound {
		t.Fatalf("idle: %d fetches, want 1..%d", calls, bound)
	}
	if s := eng.Stats(); s.HeadHeight != testAnchor+4 || s.HighestSeen != testAnchor+500 {
		t.Fatalf("stats = %+v", s)
	}
}

// Gossip that keeps moving the head resets the backoff; the minimum spacing
// between attempts must still hold.
func TestRepairForgedOrphanWithGossipIsBounded(t *testing.T) {
	t.Parallel()
	ws := defaultWitnesses(4)
	cb := newChain(t, ws, testAnchor)
	chain := buildChain(t, cb, ws, 60)
	src := newFakeSource(nil)
	cfg := repairConfig(src)
	cfg.RepairGrace = time.Millisecond // well below the gossip interval
	cfg.RepairBackoffMin, cfg.RepairBackoffMax = 100*time.Millisecond, 100*time.Millisecond
	eng, _ := startRepairEngine(t, cfg, nil)
	feed(t, eng, chain[0])
	start := time.Now()
	feed(t, eng, forgedOrphan(t, cb, ws[0], testAnchor+500, 1))
	for _, b := range chain[1:] {
		time.Sleep(5 * time.Millisecond)
		feed(t, eng, b)
	}
	calls := src.callCount()
	if bound := int(time.Since(start)/cfg.RepairBackoffMin) + 2; calls == 0 || calls > bound {
		t.Fatalf("%d fetches, want 1..%d", calls, bound)
	}
	if s := eng.Stats(); s.HeadHeight != testAnchor+59 || s.HighestSeen != testAnchor+500 {
		t.Fatalf("stats = %+v", s)
	}
}

func TestRepairStopDuringBlockedFetch(t *testing.T) {
	t.Parallel()
	ws := defaultWitnesses(4)
	chain := buildChain(t, newChain(t, ws, testAnchor), ws, 3)
	for name, blocked := range map[string]func(chan struct{}) (Config, P2PTransport){
		"source": func(hang chan struct{}) (Config, P2PTransport) {
			src := newFakeSource(chain)
			src.hang = hang
			return repairConfig(src), nil
		},
		"syncer": func(hang chan struct{}) (Config, P2PTransport) {
			tr := newSyncTransport(t, chain)
			tr.hang = hang
			return repairConfig(nil), tr
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			hang := make(chan struct{}, 1)
			cfg, transport := blocked(hang)
			cfg.RepairFetchTimeout = time.Hour
			eng, _ := startRepairEngine(t, cfg, transport)
			feed(t, eng, chain[0], chain[2])
			select {
			case <-hang:
			case <-time.After(10 * time.Second):
				t.Fatal("repair never fetched")
			}
			// Gossip is not held up by the fetch.
			feed(t, eng, chain[0])
			done := make(chan struct{})
			go func() { eng.Stop(); close(done) }()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("Stop did not return")
			}
			if s := eng.Stats(); s.BackfillFailures != 0 {
				t.Fatalf("cancellation counted as failure: %+v", s)
			}
		})
	}
}

// A hung source times out and the syncer is used instead.
func TestRepairHungSourceFallsThrough(t *testing.T) {
	t.Parallel()
	ws := defaultWitnesses(4)
	chain := buildChain(t, newChain(t, ws, testAnchor), ws, 5)
	src := newFakeSource(chain)
	src.hang = make(chan struct{}, 1)
	cfg := repairConfig(src)
	cfg.RepairFetchTimeout = 20 * time.Millisecond
	eng, sub := startRepairEngine(t, cfg, newSyncTransport(t, chain))
	feed(t, eng, chain[0], chain[4])
	expectHeights(t, sub, chain)
	waitHealed(t, eng, testAnchor+4)
}

func TestRepairViaBlockSyncer(t *testing.T) {
	t.Parallel()
	for name, source := range map[string]BlockSource{
		"syncer only":   nil,
		"source errors": newFakeSource(nil),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			chain := longChain(t, 600)
			tr := newSyncTransport(t, chain)
			eng, sub := startRepairEngine(t, longConfig(source), tr)
			feed(t, eng, chain[:100]...)
			feed(t, eng, chain[599])
			expectHeights(t, sub, chain)
			waitHealed(t, eng, testAnchor+599)

			tr.smu.Lock()
			defer tr.smu.Unlock()
			if len(tr.summary) == 0 || len(tr.summary) > maxSummary {
				t.Fatalf("summary length %d", len(tr.summary))
			}
			if tr.summary[0] != tr.ids[0] || tr.summary[len(tr.summary)-1] != tr.ids[99] {
				t.Fatal("summary does not span oldest retained to head")
			}
			last := -1
			for _, id := range tr.summary {
				at := slices.Index(tr.ids, id)
				if at <= last {
					t.Fatal("summary not canonical ascending")
				}
				last = at
			}
		})
	}
}

// Forks filling the per-height limit must not keep the real block out: gap
// repair is exempt from the limit.
func TestRepairPastFullHeight(t *testing.T) {
	t.Parallel()
	for _, viaPeers := range []bool{false, true} {
		t.Run(fmt.Sprintf("peers=%v", viaPeers), func(t *testing.T) {
			t.Parallel()
			ws := defaultWitnesses(4)
			chain := buildChain(t, newChain(t, ws, testAnchor), ws, 40)
			cfg, transport := repairConfig(newFakeSource(chain)), P2PTransport(nil)
			if viaPeers {
				cfg, transport = repairConfig(nil), newSyncTransport(t, chain)
			}
			eng, _ := startRepairEngine(t, cfg, transport)
			feed(t, eng, chain[0])
			// Two full heights, so that the real chain's second block, which
			// decides the reorg, is crowded out as well.
			for i := range int64(DefaultMaxBlocksPerHeight) {
				fork := blockAt(t, testAnchor+1, blockIDOf(t, chain[0]), ws[0], slotTime(testAnchor+1)+i+1)
				feed(t, eng, fork, blockAt(t, testAnchor+2, blockIDOf(t, fork), ws[0], slotTime(testAnchor+2)+i+1))
			}
			feed(t, eng, chain[1:]...)
			waitHealed(t, eng, testAnchor+39)
			if head, _ := eng.tracker.Head(); blockIDOf(t, head) != blockIDOf(t, chain[39]) {
				t.Fatal("head is not on the real chain")
			}
		})
	}
}

// pqSigned replaces b's signature by a post-quantum one, as Nile witnesses do.
func pqSigned(b *core.Block) *core.Block {
	b = proto.Clone(b).(*core.Block)
	b.BlockHeader.WitnessSignature = nil
	b.BlockHeader.ProtoReflect().SetUnknown(protowire.AppendBytes(
		protowire.AppendTag(nil, pqAuthSigField, protowire.BytesType), []byte{8, 1}))
	return b
}

type allowAll struct{}

func (allowAll) AllowSigner(_, _ tron.Address) bool { return true }

// A block signed with a post-quantum key must not stop the follower. With a
// signer policy only the trusted source can supply it.
func TestPostQuantumBlock(t *testing.T) {
	t.Parallel()
	ws := defaultWitnesses(4)
	chain := buildChain(t, newChain(t, ws, testAnchor), ws, 10)
	chain[4] = pqSigned(chain[4])

	cfg := repairConfig(newFakeSource(chain))
	cfg.WitnessMode, cfg.SignerPolicy = WitnessSignerPolicy, allowAll{}
	eng, sub := startRepairEngine(t, cfg, nil)
	feed(t, eng, chain[:4]...)
	if err := eng.HandleBlock(chain[4]); !errors.Is(err, ErrInvalidBlock) {
		t.Fatalf("unverifiable gossip: %v", err)
	}
	feed(t, eng, chain[5:]...)
	expectHeights(t, sub, chain)
	waitHealed(t, eng, testAnchor+9)

	cfg = repairConfig(nil)
	cfg.WitnessMode = WitnessRecoveredOnly
	eng, sub = startRepairEngine(t, cfg, nil)
	feed(t, eng, chain...)
	expectHeights(t, sub, chain)
	unsigned := pqSigned(chain[9])
	unsigned.BlockHeader.ProtoReflect().SetUnknown(nil)
	if _, err := validateBlock(unsigned, tron.BlockID{}, cfg); !errors.Is(err, ErrInvalidBlock) {
		t.Fatalf("unsigned block: %v", err)
	}
}
