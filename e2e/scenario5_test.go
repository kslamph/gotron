package e2e

import (
	"encoding/hex"
	"testing"

	tronlib "github.com/kslamph/tronlib/v2"
	tronapi "github.com/kslamph/tronlib/v2/pb/api"
	troncore "github.com/kslamph/tronlib/v2/pb/core"
	tronrpc "github.com/kslamph/tronlib/v2/rpc"

	"google.golang.org/protobuf/proto"
)

// fetchBlockAsCore reads block num from a tronlib client and rebuilds a
// core.Block wire message from the BlockExtention (header + transactions).
func fetchBlockAsCore(t *testing.T, cli *tronlib.Client, num int64) []byte {
	t.Helper()
	ext, err := tronrpc.GetBlockByNum2(cli.Raw(), testCtx(t), &tronapi.NumberMessage{Num: num})
	if err != nil {
		t.Fatalf("get block %d: %v", num, err)
	}
	blk := &troncore.Block{BlockHeader: ext.GetBlockHeader()}
	for _, te := range ext.GetTransactions() {
		blk.Transactions = append(blk.Transactions, te.GetTransaction())
	}
	raw, err := proto.Marshal(blk)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// Scenario 5 — follower mode + upstream fallback + P2P broadcast &
// streaming. Upstream Node A (devnet) is the fallback; follower Node F
// shares A's genesis ID, receives A's real blocks and a pending tx
// through its injected fake P2P transport, streams them on
// StreamService, routes a tronlib broadcast through the transport, and
// transparently falls back to A for account state.
func TestScenario5FollowerFallbackStreaming(t *testing.T) {
	procA, cliA := startDevnet(t)
	ctx := testCtx(t)

	// Give A some history: one transfer (block 1).
	gift, err := cliA.Account(alice()).TransferTRX(ctx, bob(), tronlib.TRX(1))
	if err != nil {
		t.Fatal(err)
	}
	signedGift, err := gift.Sign(aliceKey)
	if err != nil {
		t.Fatal(err)
	}
	broadcast(t, cliA, signedGift)
	tipA, err := cliA.ChainTip(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if tipA < 1 {
		t.Fatalf("upstream tip = %d, want >= 1", tipA)
	}
	aliceOnA := balanceOf(t, cliA, alice())

	// Follower Node F: custom network anchored at A's genesis, fallback
	// gRPC = A's main port, fake P2P transport injected by nodehelper.
	procF := startNodeProc(t,
		"-mode", "follower",
		"-genesis-id", procA.GenesisID,
		"-fallback-grpc", procA.GRPC,
	)
	cliF := dialTronlib(t, procF.GRPC)

	// Subscribe on F BEFORE feeding anything.
	procF.call(t, map[string]any{"cmd": "subscribe_blocks", "start_block": 0})
	procF.call(t, map[string]any{"cmd": "subscribe_pending"})

	// Feed A's real blocks 1..tip through the transport. The follower
	// verifies witness signatures + txTrieRoot and republishes them on
	// StreamService.
	for n := int64(1); n <= int64(tipA); n++ {
		raw := fetchBlockAsCore(t, cliA, n)
		procF.call(t, map[string]any{"cmd": "feed_block", "block_hex": hex.EncodeToString(raw)})
	}
	for n := int64(1); n <= int64(tipA); n++ {
		height := n
		ev := recvEvent(t, procF.BlockEvents, "block", func(ev map[string]any) bool {
			h, _ := ev["height"].(float64)
			return int64(h) == height
		})
		t.Logf("follower streamed A block %d (id=%v)", height, ev["block_id"])
	}

	// A pending tx arrives gossip-style through the transport: build it
	// with tronlib against F (the follower head now serves as the
	// reference block), sign it, and inject it as a peer would.
	pending, err := cliF.Account(alice()).TransferTRX(ctx, dave(), tronlib.TRX(2))
	if err != nil {
		t.Fatalf("build pending tx via follower: %v", err)
	}
	signedPending, err := pending.Sign(aliceKey)
	if err != nil {
		t.Fatal(err)
	}
	pendingRaw, err := proto.Marshal(signedPending.Transaction())
	if err != nil {
		t.Fatal(err)
	}
	feedResp := procF.call(t, map[string]any{"cmd": "feed_tx", "block_hex": "", "tx_hex": hex.EncodeToString(pendingRaw)})
	_ = feedResp
	pev := recvEvent(t, procF.PendingEvents, "pending tx", func(ev map[string]any) bool {
		return ev["tx_id"] == signedPending.ID()
	})
	_ = pev
	t.Logf("follower streamed injected pending tx %s", signedPending.ID())

	// Broadcast a fresh signed tx through tronlib connected to F: the
	// follower must route it to the P2P transport (recorded by the fake).
	own, err := cliF.Account(alice()).TransferTRX(ctx, dave(), tronlib.TRX(3))
	if err != nil {
		t.Fatalf("build own broadcast tx via follower: %v", err)
	}
	signedOwn, err := own.Sign(aliceKey)
	if err != nil {
		t.Fatal(err)
	}
	rec, err := cliF.Broadcast(ctx, signedOwn)
	if err != nil {
		t.Fatalf("broadcast via follower: %v", err)
	}
	if !rec.OK() {
		t.Fatalf("follower broadcast rejected: code=%v node=%s", rec.Code, rec.NodeCode)
	}
	sent := procF.call(t, map[string]any{"cmd": "sent_txs"})
	sentIDs, _ := sent["txids"].([]any)
	found := false
	for _, id := range sentIDs {
		if id.(string) == signedOwn.ID() {
			found = true
		}
	}
	if !found {
		t.Fatalf("transport did not record broadcast tx %s; sent=%v", signedOwn.ID(), sentIDs)
	}
	t.Logf("follower routed broadcast %s to P2P transport (%d recorded)", signedOwn.ID(), len(sentIDs))

	// Transparent upstream fallback: F holds no account state, but
	// tronlib reads through F return A's exact balances.
	if got := balanceOf(t, cliF, alice()); got != aliceOnA {
		t.Fatalf("alice balance via follower fallback = %v, want upstream %v", got, aliceOnA)
	}
	stB, err := cliF.Account(bob()).State(ctx)
	if err != nil {
		t.Fatalf("bob state via follower fallback: %v", err)
	}
	if !stB.Exists {
		t.Fatal("bob state via fallback does not exist")
	}
	if want := balanceOf(t, cliA, bob()); stB.Balance != want {
		t.Fatalf("bob balance via fallback = %v, want upstream %v", stB.Balance, want)
	}
	t.Logf("fallback reads exact: alice=%v bob=%v SUN", aliceOnA, stB.Balance)
}
