package gotron

import (
	"context"
	"os"
	"testing"
	"time"
)

// Opt-in: GOTRON_LIVE_FOLLOWER=1 go test -run LiveNileSignerPolicy -v ./pkg/gotron
//
// Follows Nile in the default mode with a fallback, where only the upstream's
// active witnesses may sign blocks, and reads live logs. A wrong signer list
// would show as invalid blocks, which gap repair would otherwise mask by
// fetching them from the upstream. It broadcasts nothing.
func TestLiveNileSignerPolicy(t *testing.T) {
	if os.Getenv("GOTRON_LIVE_FOLLOWER") != "1" {
		t.Skip("set GOTRON_LIVE_FOLLOWER=1 to dial Nile")
	}
	cfg := DefaultConfig(ModeFollower)
	cfg.Network = NetworkNile
	cfg.P2P.MaxPeers = 4
	cfg.Fallback.GRPC = "grpc.nile.trongrid.io:50051"
	n, err := New(cfg, WithLogger(t.Logf))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 130*time.Second)
	defer cancel()
	if err := n.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer n.Stop(context.Background())
	blocks := must(n.SubscribeBlocks(ctx, BlockSubOpts{EventTypes: []BlockEventType{BlockNew}}))
	logs := must(n.SubscribeLogs(ctx, LogFilter{}))

	seen, events, pq := 0, 0, 0                            // pq: post-quantum signed, refused as gossip
	for blockC, logC := blocks.C(), logs.C(); seen < 28 || // a full round of witnesses
		events == 0; {
		select {
		case ev, ok := <-blockC:
			if !ok {
				t.Fatalf("blocks ended: %v", blocks.Err())
			}
			seen++
			if len(ev.Block.GetBlockHeader().GetWitnessSignature()) == 0 {
				pq++
			}
		case _, ok := <-logC:
			if !ok {
				t.Fatalf("logs ended: %v", logs.Err())
			}
			events++
		case <-ctx.Done():
			s, _ := n.FollowerStats()
			t.Fatalf("blocks=%d logs=%d stats=%+v", seen, events, s)
		}
	}
	s, _ := n.FollowerStats()
	t.Logf("LIVE blocks=%d pq=%d logs=%d stats=%+v", seen, pq, events, s)
	if (pq == 0 && s.InvalidBlocks != 0) || s.BackfilledBlocks > int64(3*pq) || s.UpstreamMismatches != 0 || s.SignerCount == 0 {
		t.Fatalf("gossiped blocks were rejected: %+v", s)
	}
}
