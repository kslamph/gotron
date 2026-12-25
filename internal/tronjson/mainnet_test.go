package tronjson

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"

	"github.com/kslamph/gotron/pb/core"
)

// The fixtures are api.trongrid.io /wallet/getblockbynum responses for block
// 70000000 (java-tron output), cut down to one transaction per contract type.
func TestMainnetBlockByteForByte(t *testing.T) {
	for name, visible := range map[string]bool{"false": false, "true": true} {
		t.Run("visible="+name, func(t *testing.T) {
			data, err := os.ReadFile("testdata/mainnet_block_70000000.visible_" + name + ".json")
			if err != nil {
				t.Fatal(err)
			}
			var fix struct {
				BlockID string            `json:"blockID"`
				Header  json.RawMessage   `json:"block_header"`
				Txs     []json.RawMessage `json:"transactions"`
			}
			if err := json.Unmarshal(data, &fix); err != nil {
				t.Fatal(err)
			}
			in := UnmarshalOptions{Visible: visible}
			block := &core.Block{BlockHeader: &core.BlockHeader{}}
			if err := UnmarshalMessage(fix.Header, block.BlockHeader, in); err != nil {
				t.Fatal(err)
			}
			for i, raw := range fix.Txs {
				tx, err := UnmarshalTransaction(raw, in)
				if err != nil {
					t.Fatalf("tx %d: %v", i, err)
				}
				var want struct {
					TxID string `json:"txID"`
				}
				if err := json.Unmarshal(raw, &want); err != nil {
					t.Fatal(err)
				}
				id, err := TxID(tx)
				if err != nil {
					t.Fatal(err)
				}
				if got := string(hexString(id[:])); got != `"`+want.TxID+`"` {
					t.Errorf("tx %d: txID %s, want %s", i, got, want.TxID)
				}
				block.Transactions = append(block.Transactions, tx)
			}
			got, err := MarshalBlock(block, MarshalOptions{Visible: visible})
			if err != nil {
				t.Fatal(err)
			}
			var want bytes.Buffer
			if err := json.Compact(&want, data); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want.Bytes()) {
				t.Errorf("block mismatch\n got: %s\nwant: %s", got, want.Bytes())
			}
		})
	}
}
