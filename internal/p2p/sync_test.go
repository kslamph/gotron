package p2p

import (
	"testing"
	"time"

	"github.com/kslamph/gotron/pb/core"
)

// P2-17: a burst of chain inventory must not turn into a burst of requests,
// and HeadMirror never asks.
func TestUnsolicitedChainInventory(t *testing.T) {
	state := peerState()
	_, next := testBlock(101)
	reply := &core.ChainInventory{Ids: []*core.ChainInventory_BlockId{
		{Hash: state.Head.Bytes(), Number: 100}, {Hash: next.Bytes(), Number: 101},
	}}
	for _, tc := range []struct {
		name     string
		strategy HeadStrategy
		rounds   uint64
	}{
		{"mirror", HeadMirror, 0},
		{"genesis-sync", HeadGenesisSync, 2}, // the initial one and one follow-up
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newFakeServer(t, state)
			m := newTestManager(t, Config{Strategy: tc.strategy})
			p, n := dialFake(t, m, s)
			var req core.BlockInventory
			if tc.rounds > 0 {
				n.expect(t, MsgSyncBlockChain, &req)
			}
			for range 50 {
				n.send(t, MsgChainInventory, reply)
			}
			if tc.rounds > 0 {
				n.expect(t, MsgSyncBlockChain, &req)
			}
			n.quiet(t, syncRetryGap+200*time.Millisecond)
			if got := p.Stats().ChainSyncRounds; got != tc.rounds {
				t.Fatalf("sync rounds = %d, want %d", got, tc.rounds)
			}
		})
	}
}

// A HeadGenesisSync follow-up that fires after a session went further must not
// be sent: java-tron would disconnect us.
func TestStaleChainRequestIsSkipped(t *testing.T) {
	_, from := testBlock(100)
	p := &Peer{}
	p.sync.lastHeight.Store(101)
	p.requestChain(from) // sends nothing
	if p.Stats().ChainSyncRounds != 0 || p.chain.Load() != chainIdle {
		t.Fatalf("rounds %d slot %d", p.Stats().ChainSyncRounds, p.chain.Load())
	}
}
