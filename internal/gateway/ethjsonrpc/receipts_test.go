package ethjsonrpc

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

// seedTwoTxBlock installs block 1 with two transfers, each with logs.
func seedTwoTxBlock(t *testing.T, fb *backend.FakeBackend) (ids []tron.TxID, blockID tron.BlockID) {
	t.Helper()
	block := &core.Block{BlockHeader: &core.BlockHeader{RawData: &core.BlockHeaderRaw{
		Number: 1, Timestamp: 1_700_000_001_000, ParentHash: fb.GenesisID.Bytes(),
	}}}
	for i, nLogs := range []int{2, 1} {
		tx, id, err := backend.BuildTransaction(core.Transaction_Contract_TransferContract, &core.TransferContract{
			OwnerAddress: tron.FromEVM(ownerEVM).Bytes(), ToAddress: tron.FromEVM(toEVM).Bytes(), Amount: int64(i + 1),
		}, backend.BuildTxOpts{RefBlockID: fb.GenesisID, TimestampMs: 1_700_000_000_000})
		if err != nil {
			t.Fatal(err)
		}
		info := &core.TransactionInfo{Id: id.Bytes(), BlockNumber: 1,
			Receipt: &core.ResourceReceipt{EnergyUsageTotal: int64(100 * (i + 1))}}
		for j := 0; j < nLogs; j++ {
			info.Log = append(info.Log, &core.TransactionInfo_Log{Address: contractEVM[:], Data: []byte{byte(j)}})
		}
		block.Transactions = append(block.Transactions, tx)
		fb.Txs[id], fb.Infos[id] = tx, info
		ids = append(ids, id)
	}
	blockID, err := tronjson.BlockID(block.GetBlockHeader())
	if err != nil {
		t.Fatal(err)
	}
	fb.Blocks = append(fb.Blocks, block)
	return ids, blockID
}

func TestGetBlockReceipts(t *testing.T) {
	fb := newFake(t)
	ids, blockID := seedTwoTxBlock(t, fb)
	h := NewHandler(fb)

	var want []json.RawMessage
	for _, id := range ids {
		want = append(want, callOK(t, h, "eth_getTransactionReceipt", `["0x`+id.Hex()+`"]`))
	}
	wantJSON, _ := json.Marshal(want)

	for _, param := range []string{`"0x1"`, `"latest"`, `"0x` + blockID.Hex() + `"`, `"` + blockID.Hex() + `"`,
		`{"blockHash":"0x` + blockID.Hex() + `"}`, `{"blockNumber":"0x1"}`} {
		got := callOK(t, h, "eth_getBlockReceipts", "["+param+"]")
		if !bytes.Equal(got, wantJSON) {
			t.Fatalf("%s:\n got %s\nwant %s", param, got, wantJSON)
		}
	}
	var recs []receiptObject
	if err := json.Unmarshal(wantJSON, &recs); err != nil {
		t.Fatal(err)
	}
	if recs[1].CumulativeGasUsed != "0x12c" || recs[1].Logs[0].LogIndex != "0x2" {
		t.Fatalf("second receipt: %+v", recs[1])
	}

	infoCalls := 0
	before := len(fb.Calls())
	callOK(t, h, "eth_getBlockReceipts", `["0x1"]`)
	for _, c := range fb.Calls()[before:] {
		if c == "TransactionInfosByBlockNum" {
			infoCalls++
		}
	}
	if infoCalls != 1 {
		t.Fatalf("TransactionInfosByBlockNum called %d times", infoCalls)
	}

	for _, param := range []string{`"0x9"`, `"0x` + zeroHex(32) + `"`} {
		if got := callOK(t, h, "eth_getBlockReceipts", "["+param+"]"); string(got) != "null" {
			t.Fatalf("%s: got %s, want null", param, got)
		}
	}
	if got := callOK(t, h, "eth_getBlockReceipts", `["earliest"]`); string(got) != "[]" {
		t.Fatalf("empty block: got %s", got)
	}
	expectError(t, h, "eth_getBlockReceipts", `[]`, -32602)
	expectError(t, h, "eth_getBlockReceipts", `[null]`, -32602)
	expectError(t, h, "eth_getBlockReceipts", `["nope"]`, -32602)

	fb.Update(func() { delete(fb.Infos, ids[0]) })
	expectError(t, h, "eth_getBlockReceipts", `["0x1"]`, -32603)
}
