package gotron

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

// remoteChain serves one account and one TRC-20 whose holder owns supply.
type remoteChain struct {
	holder, token tron.Address
	code          []byte
	supply        uint64
	genesis, head ForkBlockHeader
	storageDown   atomic.Bool
}

func (r *remoteChain) Account(_ context.Context, a ForkAddress) (*ForkAccount, error) {
	switch tron.Address(a) {
	case r.holder:
		return &ForkAccount{Address: a, Balance: 5_000_000_000}, nil
	case r.token:
		return &ForkAccount{Address: a, Type: "Contract"}, nil
	}
	return nil, ForkNotFound
}

func (r *remoteChain) Contract(_ context.Context, a ForkAddress) (*ForkContract, error) {
	if tron.Address(a) != r.token {
		return nil, ForkNotFound
	}
	return &ForkContract{
		Address: a, OriginAddress: ForkAddress(r.holder), RuntimeCode: r.code, ConsumeUserResourcePercent: 100,
	}, nil
}

func (r *remoteChain) AssetIssue(context.Context, string) (*ForkAssetIssue, error) {
	return nil, ForkNotFound
}

func (r *remoteChain) ChainParameters(context.Context) (ForkChainParameters, error) {
	return ForkChainParameters{"getEnergyFee": 100}, nil
}

func (r *remoteChain) NowBlock(context.Context) (*ForkBlockHeader, error) {
	h := r.head
	return &h, nil
}

func (r *remoteChain) BlockByNum(_ context.Context, n uint64) (*ForkBlockHeader, error) {
	h := r.genesis
	if n == r.head.Number {
		h = r.head
	}
	return &h, nil
}

func (r *remoteChain) BlockHash(_ context.Context, n uint64) (ForkHash, error) {
	h, _ := r.BlockByNum(context.Background(), n)
	return h.ID, nil
}

// StorageAt answers for the holder's balance slot; other slots are zero.
func (r *remoteChain) StorageAt(_ context.Context, a ForkAddress, slot ForkHash) (ForkHash, error) {
	if r.storageDown.Load() {
		return ForkHash{}, errors.New("https://secret-key@upstream: down")
	}
	if tron.Address(a) == r.token && slot == ForkHash(tvmSlot(r.holder, tokenBalanceMapping)) {
		return ForkHash(wordUint(r.supply)), nil
	}
	return ForkHash{}, nil
}

var tokenBalanceMapping byte

// deployToken gets the TRC-20 runtime code and balance mapping position from a
// scratch devnet.
func deployToken(t *testing.T, supply uint64) []byte {
	t.Helper()
	ctx := testContext(t)
	n := startNode(t, devConfig())
	alice := aliceKey.Address()
	id := send(t, n, aliceKey, core.Transaction_Contract_CreateSmartContract, &core.CreateSmartContract{
		OwnerAddress: alice.Bytes(),
		NewContract: &core.SmartContract{
			OriginAddress: alice.Bytes(), Bytecode: tokenCode(t, supply), ConsumeUserResourcePercent: 100, OriginEnergyLimit: 10_000_000,
		},
	}, 10_000_000_000)
	token := must(tron.AddressFromBytes(must(n.TransactionInfo(ctx, id)).ContractAddress))
	b := must(n.Backend())
	for i := byte(0); ; i++ {
		if i == 4 {
			t.Fatal("balance mapping not found")
		}
		if must(b.GetStorageAt(ctx, token, tron.Hash(tvmSlot(alice, i)))) == tron.Hash(wordUint(supply)) {
			tokenBalanceMapping = i
			break
		}
	}
	return must(b.GetContractInfo(ctx, token)).Runtimecode
}

func TestForkOverRemoteState(t *testing.T) {
	ctx := testContext(t)
	holder, bob := aliceKey.Address(), bobKey.Address()
	const anchor = 100
	remote := &remoteChain{
		holder: holder, token: testKey(0x77).Address(), supply: 1000, code: deployToken(t, 1000),
		genesis: ForkBlockHeader{ID: ForkHash(tron.NewBlockID(0, sha256.Sum256([]byte("g")))), Timestamp: 1_600_000_000_000},
		head: ForkBlockHeader{
			Number: anchor, ID: ForkHash(tron.NewBlockID(anchor, sha256.Sum256([]byte("h")))),
			Timestamp: 1_700_000_000_000, Version: 1,
		},
	}
	n := startNode(t, DefaultConfig(ModeFork), WithForkUpstreams(remote, remote))
	b := must(n.Backend())
	if n.Mode() != ModeFork || n.GenesisBlockID() != BlockID(remote.genesis.ID) {
		t.Fatal("fork identity")
	}

	balanceOf := func(who tron.Address) []byte {
		t.Helper()
		r := must(n.SimulateCall(ctx, &core.TriggerSmartContract{
			ContractAddress: remote.token.Bytes(), Data: selector("balanceOf(address)", wordAddr(who)),
		}, CallOpts{}))
		if r.Err() != nil {
			t.Fatal(r.Err())
		}
		return r.ReturnData
	}
	if !bytes.Equal(balanceOf(holder), wordUint(1000)) {
		t.Fatalf("remote balance %x", balanceOf(holder))
	}

	// A fetch failing during execution is no verdict, and hides the upstream.
	tx, _, err := n.CreateTransaction(ctx, core.Transaction_Contract_TriggerSmartContract, &core.TriggerSmartContract{
		OwnerAddress: holder.Bytes(), ContractAddress: remote.token.Bytes(),
		Data: selector("transfer(address,uint256)", wordAddr(testKey(0x66).Address()), wordUint(1)),
	}, TxOptions{FeeLimit: 100_000_000})
	if err != nil {
		t.Fatal(err)
	}
	remote.storageDown.Store(true)
	if r, err := n.Broadcast(ctx, signTx(t, tx, aliceKey)); !errors.Is(err, ErrUpstream) || strings.Contains(err.Error(), "secret") {
		t.Fatalf("broadcast during outage: %+v %v", r, err)
	}
	remote.storageDown.Store(false)

	send(t, n, aliceKey, core.Transaction_Contract_TriggerSmartContract, &core.TriggerSmartContract{
		OwnerAddress: holder.Bytes(), ContractAddress: remote.token.Bytes(),
		Data: selector("transfer(address,uint256)", wordAddr(bob), wordUint(250)),
	}, 100_000_000)
	for who, want := range map[tron.Address]uint64{holder: 750, bob: 250} {
		slot := tron.Hash(tvmSlot(who, tokenBalanceMapping))
		if got := must(b.GetStorageAt(ctx, remote.token, slot)); got != tron.Hash(wordUint(want)) {
			t.Fatalf("overlay slot = %x, want %d", got, want)
		}
	}

	logs := must(n.GetLogs(ctx, LogQuery{FromBlock: anchor + 1, ToBlock: LatestBlock}))
	if len(logs) != 1 || logs[0].ContractAddress != remote.token {
		t.Fatalf("logs %+v", logs)
	}
	// Ranges and listings the fork cannot answer completely are errors.
	if _, err := n.GetLogs(ctx, LogQuery{FromBlock: 0, ToBlock: LatestBlock}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("pre-anchor logs: %v", err)
	}
	if _, err := b.BlocksByRange(ctx, anchor-1, anchor+1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("pre-anchor range: %v", err)
	}
	if _, err := b.ListWitnesses(ctx, false); !errors.Is(err, ErrRejected) {
		t.Fatalf("witness list: %v", err)
	}
}
