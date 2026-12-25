package follower

import (
	"context"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/internal/p2p"
)

// Live end-to-end check: real Nile P2P -> follower.Engine -> EventBus.
// Opt in with GOTRON_LIVE_FOLLOWER=1.
//
//	GOTRON_LIVE_FOLLOWER_DURATION  overall budget (default 45s)
//	GOTRON_LIVE_FOLLOWER_PEERS     outbound peer target (default 3)
//
// The test proves at least one real Nile block passes the full
// validation path (txTrieRoot per java-tron, witness-signature
// recovery with 65..68 slicing) and is published as BlockNew. It
// never broadcasts transactions.
func TestLiveNileFollower(t *testing.T) {
	if os.Getenv("GOTRON_LIVE_FOLLOWER") != "1" {
		t.Skip("set GOTRON_LIVE_FOLLOWER=1 to dial Nile")
	}
	duration := 45 * time.Second
	if v := os.Getenv("GOTRON_LIVE_FOLLOWER_DURATION"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			t.Fatal(err)
		}
		duration = d
	}
	peers := 3
	if v := os.Getenv("GOTRON_LIVE_FOLLOWER_PEERS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			t.Fatal(err)
		}
		peers = n
	}

	bus := eventbus.New(eventbus.Config{})
	defer bus.Close()
	blockSub, err := bus.SubscribeBlocks(context.Background(), eventbus.BlockFilter{
		IncludeTransactions: true, BufferSize: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer blockSub.Close()
	txSub, err := bus.SubscribePendingTxs(context.Background(), eventbus.PendingTxFilter{BufferSize: 8192})
	if err != nil {
		t.Fatal(err)
	}
	defer txSub.Close()

	eng, err := NewWithManager(Config{
		WitnessMode: WitnessRecoveredOnly,
		P2PMaxPeers: peers,
		Workers:     4,
		Logf:        t.Logf,
	}, bus, p2p.Nile())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()
	if err := eng.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer eng.Stop()

	deadline := time.Now().Add(duration)
	var firstBlockHeight int64 = -1
	var txTrieRootVerified int
	pendingSeen := 0
loop:
	for time.Now().Before(deadline) {
		remaining := time.Until(deadline)
		select {
		case ev := <-blockSub.C():
			if ev.Type != eventbus.BlockNew {
				continue
			}
			// Published blocks already passed ValidateTxTrieRoot in
			// the tracker; recompute here as an independent check
			// on the bus-delivered (transaction-carrying) copy.
			if err := ValidateTxTrieRoot(ev.Block); err != nil {
				t.Fatalf("live block %d failed txTrieRoot recheck: %v", ev.Height, err)
			}
			txTrieRootVerified++
			if firstBlockHeight < 0 {
				firstBlockHeight = ev.Height
				t.Logf("LIVE first verified block height=%d id=%s txs=%d", ev.Height, ev.BlockID.Hex(), len(ev.Block.Transactions))
			}
			if txTrieRootVerified >= 2 {
				break loop
			}
		case <-txSub.C():
			pendingSeen++
		case <-time.After(min(remaining, 2*time.Second)):
			// Periodic progress log; loop re-checks the deadline.
			s := eng.Stats()
			t.Logf("LIVE waiting: peers=%d head=%d(%v) procs=%d verifiedTxs=%d invalidTxs=%d invalidBlocks=%d",
				s.ConnectedPeers, s.HeadHeight, s.HasHead, s.BlocksProcessed,
				s.PendingVerified, s.PendingInvalid, s.InvalidBlocks)
		}
	}
	s := eng.Stats()
	t.Logf("LIVE summary: peers=%d head=%d solid=%d(%v) blocksProcessed=%d reorgs=%d pendingVerified=%d pendingInvalid=%d txTrieRootVerified=%d pendingSeen=%d",
		s.ConnectedPeers, s.HeadHeight, s.SolidHeight, s.HasSolid, s.BlocksProcessed,
		s.Reorgs, s.PendingVerified, s.PendingInvalid, txTrieRootVerified, pendingSeen)
	if firstBlockHeight < 0 {
		if s.ConnectedPeers == 0 {
			t.Skipf("no Nile peers connected within %s; live check inconclusive", duration)
		}
		t.Fatalf("connected to %d peers but no valid block within %s", s.ConnectedPeers, duration)
	}
	if head, ok := eng.Head(); !ok || head.GetBlockHeader().GetRawData().GetNumber() < firstBlockHeight {
		t.Fatal("engine Head() does not reflect the verified live block")
	}
}

// Live gap repair: the follower is denied three gossiped Nile blocks and must
// pull them from its peers with SYNC_BLOCK_CHAIN, publish contiguous heights,
// and keep receiving gossip afterwards. Same opt-in as TestLiveNileFollower;
// it broadcasts nothing.
func TestLiveNileGapRepair(t *testing.T) {
	if os.Getenv("GOTRON_LIVE_FOLLOWER") != "1" {
		t.Skip("set GOTRON_LIVE_FOLLOWER=1 to dial Nile")
	}
	const budget = 75 * time.Second
	bus := eventbus.New(eventbus.Config{})
	defer bus.Close()
	sub := subscribeBlocks(t, bus, 0)

	var (
		eng     *Engine
		mu      sync.Mutex
		first   int64 // first gossiped height; +2..+4 are withheld
		denied  = map[int64]bool{}
		gossips = map[int64]bool{}
	)
	m, err := p2p.NewManager(p2p.Config{
		Network: p2p.Nile(), MaxPeers: 4, Logf: t.Logf,
		OnBlock: func(ev p2p.BlockEvent) {
			h := ev.Block.GetBlockHeader().GetRawData().GetNumber()
			mu.Lock()
			if first == 0 {
				first = h
			}
			drop := h >= first+2 && h <= first+4
			if drop {
				denied[h] = true
			} else {
				gossips[h] = true
			}
			mu.Unlock()
			if !drop {
				eng.OnBlock(ev)
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	eng = NewEngine(Config{Logf: t.Logf}, bus, m)
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	if err := eng.Start(ctx); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	defer func() { cancel(); m.Close(); wg.Wait(); eng.Stop() }()
	wg.Add(1)
	go func() {
		defer wg.Done()
		m.Bootstrap(ctx)
		if ctx.Err() == nil {
			_ = m.Run(ctx)
		}
	}()

	var last, healedAt int64
	for {
		select {
		case <-ctx.Done():
			s := eng.Stats()
			mu.Lock()
			defer mu.Unlock()
			if first == 0 {
				t.Skipf("no Nile block within %s; inconclusive", budget)
			}
			t.Fatalf("not healed: first=%d denied=%v last=%d healedAt=%d stats=%+v", first, denied, last, healedAt, s)
		case ev := <-sub.C():
			if ev.Type == eventbus.BlockReorg {
				last = ev.Height - 1
			}
			if ev.Type != eventbus.BlockNew {
				continue
			}
			if last != 0 && ev.Height != last+1 {
				t.Fatalf("height %d follows %d", ev.Height, last)
			}
			last = ev.Height
			s := eng.Stats()
			mu.Lock()
			t.Logf("LIVE block %d gossiped=%v withheld=%v peers=%d backfilled=%d attempts=%d lag=%d",
				last, gossips[last], denied[last], s.ConnectedPeers, s.BackfilledBlocks, s.BackfillAttempts, s.HeadLag)
			if healedAt == 0 && last >= first+4 && s.HeadLag == 0 {
				healedAt = last
			}
			done := healedAt != 0 && last >= healedAt+3 && gossips[last]
			mu.Unlock()
			if done {
				if s.BackfilledBlocks < 3 {
					t.Fatalf("backfilled %d blocks, want at least the 3 withheld", s.BackfilledBlocks)
				}
				return
			}
		}
	}
}
