package eventbus

import (
	"bytes"
	"testing"

	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
	anypb "google.golang.org/protobuf/types/known/anypb"
)

// --- helpers ---------------------------------------------------------------

func addr(b byte) tron.Address {
	var a tron.Address
	a[0] = tron.AddressPrefix
	for i := 1; i < len(a); i++ {
		a[i] = b
	}
	return a
}

func mustAny(t *testing.T, msg proto.Message) *anypb.Any {
	t.Helper()
	a, err := anypb.New(msg)
	if err != nil {
		t.Fatalf("anypb.New(%T): %v", msg, err)
	}
	return a
}

func txOf(t *testing.T, ct core.Transaction_Contract_ContractType, msg proto.Message) *core.Transaction {
	t.Helper()
	return &core.Transaction{RawData: &core.TransactionRaw{
		Contract: []*core.Transaction_Contract{{Type: ct, Parameter: mustAny(t, msg)}},
	}}
}

func transferTx(t *testing.T, owner, to tron.Address) *core.Transaction {
	return txOf(t, core.Transaction_Contract_TransferContract,
		&core.TransferContract{OwnerAddress: owner.Bytes(), ToAddress: to.Bytes(), Amount: 7})
}

func triggerTx(t *testing.T, owner, contract tron.Address) *core.Transaction {
	return txOf(t, core.Transaction_Contract_TriggerSmartContract,
		&core.TriggerSmartContract{OwnerAddress: owner.Bytes(), ContractAddress: contract.Bytes(), CallValue: 3})
}

func freezeV2Tx(t *testing.T, owner tron.Address) *core.Transaction {
	return txOf(t, core.Transaction_Contract_FreezeBalanceV2Contract,
		&core.FreezeBalanceV2Contract{OwnerAddress: owner.Bytes(), FrozenBalance: 100, Resource: core.ResourceCode_BANDWIDTH})
}

func delegateTx(t *testing.T, owner, receiver tron.Address) *core.Transaction {
	return txOf(t, core.Transaction_Contract_DelegateResourceContract,
		&core.DelegateResourceContract{OwnerAddress: owner.Bytes(), ReceiverAddress: receiver.Bytes(), Balance: 55, Resource: core.ResourceCode_ENERGY})
}

func containsAddr(list []tron.Address, want tron.Address) bool {
	for _, a := range list {
		if a == want {
			return true
		}
	}
	return false
}

// --- ExtractTxMetadata -----------------------------------------------------

func TestExtractTxMetadata(t *testing.T) {
	owner, other := addr(0x11), addr(0x22)

	cases := []struct {
		name      string
		tx        *core.Transaction
		wantTypes []core.Transaction_Contract_ContractType
		wantAddrs []tron.Address
	}{
		{"transfer", transferTx(t, owner, other),
			[]core.Transaction_Contract_ContractType{core.Transaction_Contract_TransferContract},
			[]tron.Address{owner, other}},
		{"trigger", triggerTx(t, owner, other),
			[]core.Transaction_Contract_ContractType{core.Transaction_Contract_TriggerSmartContract},
			[]tron.Address{owner, other}},
		{"freezeV2", freezeV2Tx(t, owner),
			[]core.Transaction_Contract_ContractType{core.Transaction_Contract_FreezeBalanceV2Contract},
			[]tron.Address{owner}},
		{"delegate", delegateTx(t, owner, other),
			[]core.Transaction_Contract_ContractType{core.Transaction_Contract_DelegateResourceContract},
			[]tron.Address{owner, other}},
		{"undelegate", txOf(t, core.Transaction_Contract_UnDelegateResourceContract,
			&core.UnDelegateResourceContract{OwnerAddress: owner.Bytes(), ReceiverAddress: other.Bytes()}),
			[]core.Transaction_Contract_ContractType{core.Transaction_Contract_UnDelegateResourceContract},
			[]tron.Address{owner, other}},
		{"transferAsset", txOf(t, core.Transaction_Contract_TransferAssetContract,
			&core.TransferAssetContract{AssetName: []byte("_"), OwnerAddress: owner.Bytes(), ToAddress: other.Bytes()}),
			[]core.Transaction_Contract_ContractType{core.Transaction_Contract_TransferAssetContract},
			[]tron.Address{owner, other}},
		{"createSmart", txOf(t, core.Transaction_Contract_CreateSmartContract,
			&core.CreateSmartContract{OwnerAddress: owner.Bytes(),
				NewContract: &core.SmartContract{ContractAddress: other.Bytes()}}),
			[]core.Transaction_Contract_ContractType{core.Transaction_Contract_CreateSmartContract},
			[]tron.Address{owner, other}},
		{"accountCreate", txOf(t, core.Transaction_Contract_AccountCreateContract,
			&core.AccountCreateContract{OwnerAddress: owner.Bytes(), AccountAddress: other.Bytes()}),
			[]core.Transaction_Contract_ContractType{core.Transaction_Contract_AccountCreateContract},
			[]tron.Address{owner, other}},
		{"voteWitness", txOf(t, core.Transaction_Contract_VoteWitnessContract,
			&core.VoteWitnessContract{OwnerAddress: owner.Bytes()}),
			[]core.Transaction_Contract_ContractType{core.Transaction_Contract_VoteWitnessContract},
			[]tron.Address{owner}},
		{"withdraw", txOf(t, core.Transaction_Contract_WithdrawBalanceContract,
			&core.WithdrawBalanceContract{OwnerAddress: owner.Bytes()}),
			[]core.Transaction_Contract_ContractType{core.Transaction_Contract_WithdrawBalanceContract},
			[]tron.Address{owner}},
		{"freezeV1_receiver", txOf(t, core.Transaction_Contract_FreezeBalanceContract,
			&core.FreezeBalanceContract{OwnerAddress: owner.Bytes(), ReceiverAddress: other.Bytes()}),
			[]core.Transaction_Contract_ContractType{core.Transaction_Contract_FreezeBalanceContract},
			[]tron.Address{owner, other}},
		{"selfTransfer_dedup", transferTx(t, owner, owner),
			[]core.Transaction_Contract_ContractType{core.Transaction_Contract_TransferContract},
			[]tron.Address{owner}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			md := ExtractTxMetadata(tc.tx)
			if len(md.ContractTypes) != len(tc.wantTypes) {
				t.Fatalf("types = %v, want %v", md.ContractTypes, tc.wantTypes)
			}
			for i := range tc.wantTypes {
				if md.ContractTypes[i] != tc.wantTypes[i] {
					t.Fatalf("types[%d] = %v, want %v (all %v)", i, md.ContractTypes[i], tc.wantTypes[i], md.ContractTypes)
				}
			}
			if len(md.TouchedAddresses) != len(tc.wantAddrs) {
				t.Fatalf("addrs = %v, want %v", md.TouchedAddresses, tc.wantAddrs)
			}
			for _, want := range tc.wantAddrs {
				if !containsAddr(md.TouchedAddresses, want) {
					t.Fatalf("addrs %v missing %v", md.TouchedAddresses, want)
				}
			}
		})
	}
}

func TestExtractTxMetadataMultiContract(t *testing.T) {
	owner, a, b := addr(0x11), addr(0x22), addr(0x33)
	tx := transferTx(t, owner, a)
	tx.RawData.Contract = append(tx.RawData.Contract,
		&core.Transaction_Contract{Type: core.Transaction_Contract_TriggerSmartContract,
			Parameter: mustAny(t, &core.TriggerSmartContract{OwnerAddress: owner.Bytes(), ContractAddress: b.Bytes()})})
	md := ExtractTxMetadata(tx)
	if len(md.ContractTypes) != 2 || md.ContractTypes[1] != core.Transaction_Contract_TriggerSmartContract {
		t.Fatalf("types = %v", md.ContractTypes)
	}
	// owner (deduped), a, b
	if len(md.TouchedAddresses) != 3 {
		t.Fatalf("addrs = %v, want 3 deduped", md.TouchedAddresses)
	}
	for _, w := range []tron.Address{owner, a, b} {
		if !containsAddr(md.TouchedAddresses, w) {
			t.Fatalf("missing %v in %v", w, md.TouchedAddresses)
		}
	}
}

func TestExtractTxMetadataEmptyAndNil(t *testing.T) {
	for name, tx := range map[string]*core.Transaction{
		"nil":         nil,
		"noRaw":       {},
		"noContracts": {RawData: &core.TransactionRaw{}},
		"nilContract": {RawData: &core.TransactionRaw{Contract: []*core.Transaction_Contract{nil}}},
		"noParam":     {RawData: &core.TransactionRaw{Contract: []*core.Transaction_Contract{{Type: core.Transaction_Contract_TransferContract}}}},
	} {
		md := ExtractTxMetadata(tx)
		if len(md.TouchedAddresses) != 0 {
			t.Errorf("%s: addrs = %v, want empty", name, md.TouchedAddresses)
		}
	}
	// Type is still recorded even without a decodable parameter.
	md := ExtractTxMetadata(&core.Transaction{RawData: &core.TransactionRaw{
		Contract: []*core.Transaction_Contract{{Type: core.Transaction_Contract_TransferContract}}}})
	if len(md.ContractTypes) != 1 || md.ContractTypes[0] != core.Transaction_Contract_TransferContract {
		t.Errorf("noParam types = %v", md.ContractTypes)
	}
}

func TestExtractTxMetadataFallbackUnpack(t *testing.T) {
	owner, to := addr(0x44), addr(0x55)
	raw, err := proto.Marshal(&core.TransferContract{OwnerAddress: owner.Bytes(), ToAddress: to.Bytes()})
	if err != nil {
		t.Fatal(err)
	}
	// Unresolvable type URL: UnmarshalNew fails, enum-driven fallback must work.
	tx := &core.Transaction{RawData: &core.TransactionRaw{Contract: []*core.Transaction_Contract{{
		Type:      core.Transaction_Contract_TransferContract,
		Parameter: &anypb.Any{TypeUrl: "type.example.invalid/Nope", Value: raw},
	}}}}
	md := ExtractTxMetadata(tx)
	if !containsAddr(md.TouchedAddresses, owner) || !containsAddr(md.TouchedAddresses, to) {
		t.Fatalf("fallback addrs = %v, want owner+to", md.TouchedAddresses)
	}
}

func TestExtractTxMetadataSkipsInvalidAddresses(t *testing.T) {
	tx := txOf(t, core.Transaction_Contract_TransferContract,
		&core.TransferContract{OwnerAddress: []byte("short"), ToAddress: addr(0x66).Bytes()})
	md := ExtractTxMetadata(tx)
	if len(md.TouchedAddresses) != 1 || !containsAddr(md.TouchedAddresses, addr(0x66)) {
		t.Fatalf("addrs = %v", md.TouchedAddresses)
	}
}

func TestTxIDFor(t *testing.T) {
	tx := transferTx(t, addr(1), addr(2))
	id1, id2 := TxIDFor(tx), TxIDFor(tx)
	if id1.IsZero() || id1 != id2 {
		t.Fatalf("TxID unstable/zero: %v %v", id1, id2)
	}
	if other := TxIDFor(transferTx(t, addr(1), addr(3))); other == id1 {
		t.Fatal("different txs share TxID")
	}
	if TxIDFor(nil).IsZero() == false || TxIDFor(&core.Transaction{}).IsZero() == false {
		t.Fatal("nil tx must yield zero TxID")
	}
}

// --- header-only projection ------------------------------------------------

func sampleBlock(n int64, txs int) *core.Block {
	b := &core.Block{BlockHeader: &core.BlockHeader{RawData: &core.BlockHeaderRaw{Number: n, Timestamp: 1000 + n}}}
	for i := 0; i < txs; i++ {
		b.Transactions = append(b.Transactions, &core.Transaction{})
	}
	return b
}

func TestBlockEventHeaderOnlyProjection(t *testing.T) {
	ev := BlockEvent{Type: BlockReorg, Height: 9, Block: sampleBlock(9, 3),
		RemovedBlocks: []*core.Block{sampleBlock(8, 2)}}

	ho := ev.HeaderOnly()
	if ho.Block == nil || len(ho.Block.Transactions) != 0 {
		t.Fatalf("header-only block txs = %v", ho.Block)
	}
	if ho.Block.BlockHeader != ev.Block.BlockHeader {
		t.Fatal("header-only copy should share the immutable header")
	}
	if len(ho.RemovedBlocks) != 1 || len(ho.RemovedBlocks[0].Transactions) != 0 {
		t.Fatalf("header-only removed = %v", ho.RemovedBlocks)
	}
	// Original untouched.
	if len(ev.Block.Transactions) != 3 || len(ev.RemovedBlocks[0].Transactions) != 2 {
		t.Fatal("projection mutated the shared block")
	}
	// Mutating the copy's header pointer slot must not affect original.
	ho.Block = sampleBlock(99, 0)
	if ev.Block.BlockHeader.RawData.Number != 9 {
		t.Fatal("original disturbed")
	}
	// Project(true) is the identity (zero-copy).
	if got := ev.Project(true); got.Block != ev.Block {
		t.Fatal("Project(true) should return event unchanged")
	}
	if got := ev.Project(false); len(got.Block.Transactions) != 0 || len(ev.Block.Transactions) != 3 {
		t.Fatal("Project(false) wrong")
	}
	if (BlockEvent{}).HeaderOnly().Block != nil {
		t.Fatal("nil block must stay nil")
	}
}

// --- log event construction --------------------------------------------------

func TestNewContractLogEventCopies(t *testing.T) {
	caddr := addr(0x77)
	topic := bytes.Repeat([]byte{0xAB}, 32)
	raw := &core.TransactionInfo_Log{Address: caddr.Bytes(), Topics: [][]byte{topic}, Data: []byte{1, 2, 3}}
	ev := NewContractLogEvent(tron.BlockID{}, 5, tron.TxID{}, 2, raw)
	if ev.ContractAddress != caddr || ev.Height != 5 || ev.LogIndex != 2 {
		t.Fatalf("ev = %+v", ev)
	}
	if len(ev.Topics) != 1 || ev.Topics[0][0] != 0xAB || ev.Topics[0][31] != 0xAB {
		t.Fatalf("topics = %v", ev.Topics)
	}
	raw.Topics[0][0] = 0x00
	raw.Data[0] = 0xFF
	if ev.Topics[0][0] != 0xAB || ev.Data[0] != 1 {
		t.Fatal("event must copy topics/data, not alias raw log")
	}
}
