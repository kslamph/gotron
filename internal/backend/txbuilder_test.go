package backend

import (
	"bytes"
	"errors"
	"testing"

	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
)

func testRef() tron.BlockID {
	var id tron.BlockID
	for i := range id {
		id[i] = byte(i)
	}
	return id
}

func TestBuildTransactionProposalDeterminism(t *testing.T) {
	params := map[int64]int64{}
	for i := range int64(64) {
		params[i] = i * 7
	}
	opts := BuildTxOpts{RefBlockID: testRef(), TimestampMs: 1000, FeeLimit: 5, PermissionID: 2, Memo: []byte("m")}
	msg := &core.ProposalCreateContract{OwnerAddress: bytes.Repeat([]byte{0x41}, 21), Parameters: params}
	const typ = core.Transaction_Contract_ProposalCreateContract

	tx, id, err := BuildTransaction(typ, msg, opts)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := proto.MarshalOptions{Deterministic: true}.Marshal(tx)
	for range 100 {
		again, id2, err := BuildTransaction(typ, proto.Clone(msg), opts)
		if err != nil {
			t.Fatal(err)
		}
		got, _ := proto.MarshalOptions{Deterministic: true}.Marshal(again)
		if id2 != id || !bytes.Equal(got, want) {
			t.Fatal("transaction is not deterministic")
		}
	}
	// The wire order of the packed map entries is ascending by key.
	packed, _ := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	if !bytes.Equal(tx.RawData.Contract[0].Parameter.Value, packed) {
		t.Fatal("Any value is not the deterministic encoding")
	}
	if tid, _ := tronjson.TxID(tx); tid != id {
		t.Fatal("txID mismatch")
	}
	raw := tx.RawData
	ref := testRef()
	if !bytes.Equal(raw.RefBlockBytes, ref[6:8]) || !bytes.Equal(raw.RefBlockHash, ref[8:16]) {
		t.Fatalf("ref block %x %x", raw.RefBlockBytes, raw.RefBlockHash)
	}
	if raw.Expiration != 1000+DefaultExpirationMs || raw.FeeLimit != 5 || raw.Contract[0].PermissionId != 2 || string(raw.Data) != "m" {
		t.Fatalf("raw %v", raw)
	}
	if got := raw.Contract[0].Parameter.TypeUrl; got != "type.googleapis.com/protocol.ProposalCreateContract" {
		t.Fatal(got)
	}
}

func TestBuildTransactionRejects(t *testing.T) {
	ok := BuildTxOpts{RefBlockID: testRef(), TimestampMs: 1}
	msg := &core.TransferContract{}
	const typ = core.Transaction_Contract_TransferContract
	var typedNil *core.TransferContract
	for name, c := range map[string]struct {
		t    core.Transaction_Contract_ContractType
		m    proto.Message
		opts BuildTxOpts
	}{
		"nil":       {typ, nil, ok},
		"typed nil": {typ, typedNil, ok},
		"mismatch":  {core.Transaction_Contract_TriggerSmartContract, msg, ok},
		"unknown":   {9999, msg, ok},
		"no ref":    {typ, msg, BuildTxOpts{TimestampMs: 1}},
		"no time":   {typ, msg, BuildTxOpts{RefBlockID: testRef()}},
		"bad fee":   {typ, msg, BuildTxOpts{RefBlockID: testRef(), TimestampMs: 1, FeeLimit: -1}},
	} {
		if _, _, err := BuildTransaction(c.t, c.m, c.opts); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
