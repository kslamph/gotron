package gotron

import (
	"context"
	"testing"
	"time"

	"github.com/kslamph/gotron/internal/follower"
	"github.com/kslamph/gotron/internal/p2p"
	"github.com/kslamph/gotron/internal/p2p/p2ptest"
	"github.com/kslamph/gotron/pb/core"
)

// The node builds its own p2p.Manager, so it needs the checks wired too: a
// transaction or block with a bad signature is asked for again from another peer.
func TestFollowerNodeRefetchesRejectedData(t *testing.T) {
	cfg := followerConfig()
	cfg.RPC = RPCConfig{}
	network := p2p.Network{ID: 7, Genesis: must(cfg.network()).Genesis}
	a, b := p2ptest.Listen(t, network, 0), p2ptest.Listen(t, network, 0)
	cfg.P2P.NetworkID = network.ID
	cfg.P2P.DisableDiscovery = true
	cfg.P2P.SeedNodes = []string{a.Addr, b.Addr}
	n := must(New(cfg))
	if err := n.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.Stop(context.Background()) })
	a.Wait(t)
	b.Wait(t)

	forged := &core.Transaction{
		RawData:   &core.TransactionRaw{Contract: []*core.Transaction_Contract{{}}},
		Signature: [][]byte{make([]byte, 65)},
	}
	id := must(follower.TxIDOf(forged))
	inv := &core.Inventory{Type: core.Inventory_TRX, Ids: [][]byte{id.Bytes()}}
	a.Send(t, p2p.MsgInventory, inv)
	if !a.Fetched(3 * time.Second) {
		t.Fatal("tx not requested")
	}
	a.Send(t, p2p.MsgTransactions, &core.Transactions{Transactions: []*core.Transaction{forged}})
	b.Send(t, p2p.MsgInventory, inv)
	if !b.Fetched(3 * time.Second) {
		t.Fatal("tx not requested from the second peer")
	}

	block, bid := signedBlock(t, 1, must(cfg.network()).Genesis)
	block.BlockHeader.WitnessSignature = make([]byte, 65)
	inv = &core.Inventory{Type: core.Inventory_BLOCK, Ids: [][]byte{bid.Bytes()}}
	a.Send(t, p2p.MsgInventory, inv)
	if !a.Fetched(3 * time.Second) {
		t.Fatal("block not requested")
	}
	a.Send(t, p2p.MsgBlock, block)
	b.Send(t, p2p.MsgInventory, inv)
	if !b.Fetched(3 * time.Second) {
		t.Fatal("block not requested from the second peer")
	}
}
