package tronjson

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
)

func newTx(t *testing.T, typ core.Transaction_Contract_ContractType, msg proto.Message) *core.Transaction {
	t.Helper()
	a, err := anypb.New(msg)
	if err != nil {
		t.Fatal(err)
	}
	return &core.Transaction{
		RawData: &core.TransactionRaw{
			RefBlockBytes: []byte{1, 2}, RefBlockHash: []byte{3}, Expiration: 5, Timestamp: 4, FeeLimit: 100,
			Contract: []*core.Transaction_Contract{{Type: typ, Parameter: a}},
		},
		Signature: [][]byte{{0xab}},
	}
}

func contracts(t *testing.T) map[string]*core.Transaction {
	o, p := owner.Bytes(), other.Bytes()
	perm := &core.Permission{PermissionName: "owner", Threshold: 1, Keys: []*core.Key{{Address: p, Weight: 1}}}
	txs := map[string]*core.Transaction{
		"transfer": newTx(t, core.Transaction_Contract_TransferContract,
			&core.TransferContract{OwnerAddress: o, ToAddress: p, Amount: 1}),
		"trigger": newTx(t, core.Transaction_Contract_TriggerSmartContract,
			&core.TriggerSmartContract{OwnerAddress: o, ContractAddress: p, Data: []byte{0xa9}}),
		"freeze": newTx(t, core.Transaction_Contract_FreezeBalanceV2Contract,
			&core.FreezeBalanceV2Contract{OwnerAddress: o, FrozenBalance: 1, Resource: core.ResourceCode_ENERGY}),
		"permission": newTx(t, core.Transaction_Contract_AccountPermissionUpdateContract,
			&core.AccountPermissionUpdateContract{OwnerAddress: o, Owner: perm, Actives: []*core.Permission{perm}}),
		"create": newTx(t, core.Transaction_Contract_AccountCreateContract,
			&core.AccountCreateContract{OwnerAddress: o, AccountAddress: p}),
	}
	txs["permission"].RawData.Contract[0].PermissionId = 2
	return txs
}

func TestTransactionWrappers(t *testing.T) {
	for name, tx := range contracts(t) {
		for _, v := range both {
			mo := MarshalOptions{Visible: v}
			out, err := MarshalTransaction(tx, mo)
			if err != nil {
				t.Fatal(err)
			}
			id, _ := TxID(tx)
			s := string(out)
			wantAll(t, s, `"owner_address":"`+hexAddr[v]+`"`, `"txID":"`+id.Hex()+`"`, `"raw_data_hex":"0a020102`,
				`"parameter":{"value":{`, `"type_url":"type.googleapis.com/protocol.`, `"signature":["ab"]`)
			if strings.Contains(s, `"visible"`) {
				t.Errorf("%s: unexpected visible", name)
			}
			back, err := UnmarshalTransaction(out, UnmarshalOptions{Visible: v})
			if err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(back, tx) {
				t.Errorf("%s visible=%v: round trip\n%s", name, v, out)
			}
			created, err := MarshalCreateTransaction(tx, mo)
			if err != nil {
				t.Fatal(err)
			}
			flag := map[bool]string{false: `,"visible":false}`, true: `,"visible":true}`}[v]
			if !strings.HasSuffix(string(created), flag) {
				t.Errorf("%s: %s", name, created)
			}
		}
	}
	out, _ := MarshalTransaction(contracts(t)["permission"], MarshalOptions{})
	wantAll(t, string(out), `"type":"AccountPermissionUpdateContract","Permission_id":2}`)
	// Enum value 0 is still printed by the wrapper.
	out, _ = MarshalTransaction(contracts(t)["create"], MarshalOptions{})
	wantAll(t, string(out), `"type":"AccountCreateContract"}`)
}

func TestDeployContractAddress(t *testing.T) {
	tx := newTx(t, core.Transaction_Contract_CreateSmartContract, &core.CreateSmartContract{
		OwnerAddress: owner.Bytes(), NewContract: &core.SmartContract{OriginAddress: owner.Bytes(), Name: "c"}})
	for _, v := range both {
		out, err := MarshalTransaction(tx, MarshalOptions{Visible: v})
		if err != nil {
			t.Fatal(err)
		}
		id, _ := TxID(tx)
		addr := string(hexString(deployedAddress(id[:], owner.Bytes())))
		if len(addr) != 44 || !strings.HasPrefix(addr, `"41`) {
			t.Fatalf("address %s", addr)
		}
		wantAll(t, string(out), `"origin_address":"`+hexAddr[v]+`"`, `"contract_address":`+addr+`,"raw_data_hex"`)
		back, err := UnmarshalTransaction(out, UnmarshalOptions{Visible: v})
		if err != nil || !proto.Equal(back, tx) {
			t.Errorf("round trip: %v", err)
		}
	}
}

func TestUnprintableContracts(t *testing.T) {
	// A type without an actuator prints no value.
	tx := newTx(t, core.Transaction_Contract_GetContract, &core.TransferContract{Amount: 1})
	out, _ := MarshalTransaction(tx, MarshalOptions{})
	wantAll(t, string(out), `"parameter":{"type_url":`)
	// A type_url that does not match the contract type drops the contract.
	tx = newTx(t, core.Transaction_Contract_TransferAssetContract, &core.TransferContract{Amount: 1})
	out, _ = MarshalTransaction(tx, MarshalOptions{})
	wantAll(t, string(out), `"contract":[]`)
}

func TestUnmarshalTransactionErrors(t *testing.T) {
	for in, want := range map[string]error{
		`[]`:                             ErrInvalidJSON,
		`{}`:                             ErrMissingRawData,
		`{"raw_data":{}}`:                ErrMissingContract,
		`{"raw_data":1}`:                 ErrInvalidJSON,
		`{"raw_data":{"contract":[]}} x`: ErrInvalidJSON,
	} {
		if _, err := UnmarshalTransaction([]byte(in), UnmarshalOptions{}); !errors.Is(err, want) {
			t.Errorf("%s: %v, want %v", in, err, want)
		}
	}
	_, err := UnmarshalTransaction([]byte(`{"raw_data":{"contract":[{},{}]}}`), UnmarshalOptions{})
	if err == nil || !strings.HasSuffix(err.Error(), "actual :2") {
		t.Errorf("two contracts: %v", err)
	}
	deep := `{"raw_data":` + strings.Repeat("[", 30) + strings.Repeat("]", 30) + `}`
	if _, err := UnmarshalTransaction([]byte(deep), UnmarshalOptions{}); err == nil || !strings.Contains(err.Error(), "recursion") {
		t.Errorf("deep: %v", err)
	}
	// Java drops an unparseable contract instead of failing.
	bad := `{"raw_data":{"contract":[{"type":"TransferContract","parameter":{"value":{"amount":"x"}}}]}}`
	tx, err := UnmarshalTransaction([]byte(bad), UnmarshalOptions{})
	if err != nil || len(tx.GetRawData().GetContract()) != 0 {
		t.Errorf("bad contract: %v %v", tx, err)
	}
}

func TestExtentionAndNested(t *testing.T) {
	tx := contracts(t)["transfer"]
	id, _ := TxID(tx)
	ext := &api.TransactionExtention{Transaction: tx, Txid: id[:], ConstantResult: [][]byte{{1}},
		Result: &api.Return{Result: true}, EnergyUsed: 3}
	for _, v := range both {
		out, err := MarshalTransactionExtention(ext, MarshalOptions{Visible: v})
		if err != nil {
			t.Fatal(err)
		}
		wantAll(t, string(out), `{"transaction":{"raw_data":`, `"txid":"`+id.Hex()+`"`, `"constant_result":["01"]`,
			`"owner_address":"`+hexAddr[v]+`"`, `"visible":`, `"energy_used":3`)

		w := &api.TransactionSignWeight{Transaction: ext, CurrentWeight: 1, ApprovedList: [][]byte{owner.Bytes()}}
		out, err = MarshalTransactionSignWeight(w, MarshalOptions{Visible: v})
		if err != nil {
			t.Fatal(err)
		}
		wantAll(t, string(out), `"approved_list":["`+hexAddr[v]+`"]`, `"raw_data_hex"`)
		l := &api.TransactionApprovedList{Transaction: ext, ApprovedList: [][]byte{owner.Bytes()}}
		out, err = MarshalTransactionApprovedList(l, MarshalOptions{Visible: v})
		if err != nil {
			t.Fatal(err)
		}
		wantAll(t, string(out), `"approved_list":["`+hexAddr[v]+`"]`, `"raw_data_hex"`)
		roundTrip(t, ext, v) // message layer keeps Any as hex
	}
	// A failed result leaves the transaction unexpanded.
	ext.Result = &api.Return{}
	out, _ := MarshalTransactionExtention(ext, MarshalOptions{})
	if strings.Contains(string(out), "txID") {
		t.Errorf("expanded: %s", out)
	}
}

func TestBlocks(t *testing.T) {
	header := &core.BlockHeader{RawData: &core.BlockHeaderRaw{Number: 7, WitnessAddress: owner.Bytes(), ParentHash: []byte{9}, TxTrieRoot: []byte{8}}}
	id, _ := BlockID(header)
	if !strings.HasPrefix(id.Hex(), "0000000000000007") {
		t.Fatalf("blockID %s", id.Hex())
	}
	tx := contracts(t)["transfer"]
	for _, v := range both {
		mo := MarshalOptions{Visible: v}
		block := &core.Block{BlockHeader: header, Transactions: []*core.Transaction{tx}}
		out, err := MarshalBlock(block, mo)
		if err != nil {
			t.Fatal(err)
		}
		wantAll(t, string(out), `{"blockID":"`+id.Hex()+`","block_header":{"raw_data":{"txTrieRoot":"08","parentHash":"09","number":7,"witness_address":"`+hexAddr[v]+`"}},"transactions":[{`)
		ext := &api.BlockExtention{BlockHeader: header, Blockid: id[:], Transactions: []*api.TransactionExtention{{Transaction: tx}}}
		extOut, err := MarshalBlockExtention(ext, mo)
		if err != nil || string(extOut) != string(out) {
			t.Errorf("extention: %v\n%s", err, extOut)
		}
		list, err := MarshalBlockList(&api.BlockList{Block: []*core.Block{block}}, mo)
		if err != nil || string(list) != `{"block":[`+string(out)+`]}` {
			t.Errorf("list: %v", err)
		}
		roundTrip(t, block, v)
		roundTrip(t, ext, v)
	}
	out, _ := MarshalBlock(&core.Block{BlockHeader: header}, MarshalOptions{})
	if strings.Contains(string(out), "transactions") {
		t.Errorf("empty block: %s", out)
	}
}

func TestTransactionInfo(t *testing.T) {
	info := &core.TransactionInfo{
		Id: []byte{1}, BlockNumber: 2, ContractAddress: other.Bytes(), ContractResult: [][]byte{{}},
		Receipt:    &core.ResourceReceipt{EnergyUsageTotal: 5, Result: core.Transaction_Result_SUCCESS},
		Log:        []*core.TransactionInfo_Log{{Address: owner.EVM().Bytes(), Topics: [][]byte{{0xdd}}, Data: []byte{0xee}}},
		ResMessage: []byte("REVERT"),
	}
	for _, v := range both {
		out, err := MarshalTransactionInfo(info, MarshalOptions{Visible: v})
		if err != nil {
			t.Fatal(err)
		}
		logAddr := map[bool]string{false: owner.Hex()[2:], true: ownerB}[v]
		wantAll(t, string(out), `"log":[{"address":"`+logAddr+`","topics":["dd"],"data":"ee"}]`,
			`"contractResult":[""]`, `"receipt":{"energy_usage_total":5,"result":"SUCCESS"}`)
		list, err := MarshalTransactionInfoList(&api.TransactionInfoList{TransactionInfo: []*core.TransactionInfo{info}}, MarshalOptions{Visible: v})
		if err != nil || string(list) != "["+string(out)+"]" {
			t.Errorf("list: %v %s", err, list)
		}
	}
	// The stored 20-byte log address round-trips only as hex; the printed
	// visible=true form carries the 21-byte address (see above).
	roundTrip(t, info, false)
	if len(info.Log[0].Address) != 20 {
		t.Error("input mutated")
	}
}

// Parameter order is part of txID. The expected bytes are field 2 entries
// {key,value} in request order.
func TestProposalParameterOrder(t *testing.T) {
	for in, want := range map[string]string{
		`[{"key":2,"value":22},{"key":1,"value":11}]`:                     "12040802101612040801100b",
		`[{"key":2,"value":9},{"key":10,"value":1},{"key":2,"value":22}]`: "1204080210161204080a1001",
		`{"key":1,"value":11}`:                                            "12040801100b",
	} {
		body := `{"raw_data":{"contract":[{"type":"ProposalCreateContract","parameter":{"value":{"parameters":` + in + `}}}]}}`
		tx, err := UnmarshalTransaction([]byte(body), UnmarshalOptions{})
		if err != nil || len(tx.GetRawData().GetContract()) != 1 {
			t.Fatal(tx, err)
		}
		if got := fmt.Sprintf("%x", tx.RawData.Contract[0].Parameter.Value); got != want {
			t.Errorf("%s: %s, want %s", in, got, want)
		}
	}
	// Printed order matches deterministic encoding, so txID round-trips.
	a := &anypb.Any{}
	msg := &core.ProposalCreateContract{OwnerAddress: owner.Bytes(), Parameters: map[int64]int64{10: 1, 2: 3}}
	if err := anypb.MarshalFrom(a, msg, deterministic); err != nil {
		t.Fatal(err)
	}
	tx := &core.Transaction{RawData: &core.TransactionRaw{Contract: []*core.Transaction_Contract{
		{Type: core.Transaction_Contract_ProposalCreateContract, Parameter: a}}}}
	out, err := MarshalTransaction(tx, MarshalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	wantAll(t, string(out), `"parameters":[{"key":2,"value":3},{"key":10,"value":1}]`)
	back, err := UnmarshalTransaction(out, UnmarshalOptions{})
	if err != nil || !proto.Equal(back, tx) {
		t.Errorf("round trip: %v\n%s", err, out)
	}
}

func TestTransactionReceipt(t *testing.T) {
	info := &core.TransactionInfo{Id: []byte{1}, Receipt: &core.ResourceReceipt{NetUsage: 2}}
	for in, want := range map[*core.TransactionInfo]string{info: `{"Receipt":{"net_usage":2}}`, {}: `{}`, nil: `{}`} {
		if out, err := MarshalTransactionReceipt(in, MarshalOptions{}); err != nil || string(out) != want {
			t.Errorf("got %s %v, want %s", out, err, want)
		}
	}
}

func TestCreateRequestHelpers(t *testing.T) {
	tx := contracts(t)["transfer"]
	SetPermissionID(tx, 0)
	SetPermissionID(tx, 3)
	if tx.RawData.Contract[0].PermissionId != 3 {
		t.Error("permission id")
	}
	if err := SetExtraData(tx, "hi", true); err != nil || string(tx.RawData.Data) != "hi" {
		t.Errorf("visible: %v", err)
	}
	if err := SetExtraData(tx, "0x6162", false); err != nil || string(tx.RawData.Data) != "ab" {
		t.Errorf("hex: %v", err)
	}
	if SetExtraData(tx, "zz", false) == nil {
		t.Error("accepted bad hex")
	}
}

func TestNilMessages(t *testing.T) {
	o := MarshalOptions{}
	for _, err := range []error{
		second(MarshalMessage(nil, o)), second(MarshalTransaction(nil, o)), second(MarshalBlock(nil, o)),
		second(MarshalCreateTransaction(nil, o)), second(MarshalTransactionExtention(nil, o)),
		second(MarshalTransactionInfo(nil, o)), second(MarshalTransactionInfoList(nil, o)),
		second(MarshalBlockList(nil, o)), second(MarshalBlockExtention(nil, o)),
		second(MarshalTransactionSignWeight(nil, o)), second(MarshalTransactionApprovedList(nil, o)),
		UnmarshalMessage(nil, nil, UnmarshalOptions{}),
	} {
		if err == nil {
			t.Error("nil accepted")
		}
	}
}

func second(_ []byte, err error) error { return err }
