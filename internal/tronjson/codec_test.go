package tronjson

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

var (
	owner   = tron.MustParseHex("41a614f803b6fd780986a42c78ec9c7f77e6ded13c")
	other   = tron.MustParseHex("410000000000000000000000000000000000000001")
	ownerB  = owner.Base58()
	otherB  = other.Base58()
	both    = []bool{false, true}
	hexAddr = map[bool]string{false: owner.Hex(), true: ownerB}
)

// roundTrip marshals msg, parses the output with fn and compares.
func roundTrip(t *testing.T, msg proto.Message, visible bool) string {
	t.Helper()
	out, err := MarshalMessage(msg, MarshalOptions{Visible: visible})
	if err != nil {
		t.Fatal(err)
	}
	got := msg.ProtoReflect().New().Interface()
	if err := UnmarshalMessage(out, got, UnmarshalOptions{Visible: visible}); err != nil {
		t.Fatalf("visible=%v: %v\n%s", visible, err, out)
	}
	if !proto.Equal(got, msg) {
		t.Fatalf("visible=%v: round trip mismatch\n%s\n got: %v\nwant: %v", visible, out, got, msg)
	}
	return string(out)
}

func wantAll(t *testing.T, got string, parts ...string) {
	t.Helper()
	for _, p := range parts {
		if !strings.Contains(got, p) {
			t.Errorf("missing %s in %s", p, got)
		}
	}
}

// Every table entry must name a bytes field of the compiled protos.
func TestFieldTablesResolve(t *testing.T) {
	// Listed by java-tron but absent from the protos (dead entries).
	absent := map[protoreflect.FullName]bool{
		"protocol.DeferredTransaction.senderAddress":              true,
		"protocol.DeferredTransaction.receiverAddress":            true,
		"protocol.CancelDeferredTransactionContract.ownerAddress": true,
	}
	seen := map[protoreflect.FullName]bool{}
	for _, table := range []map[protoreflect.FullName]bool{addressFields, nameFields} {
		for name := range table {
			d, err := protoregistry.GlobalFiles.FindDescriptorByName(name)
			if err != nil {
				seen[name] = true
				continue
			}
			if fd, ok := d.(protoreflect.FieldDescriptor); !ok || fd.Kind() != protoreflect.BytesKind {
				t.Logf("not a bytes field: %s", name)
			}
		}
	}
	for name := range seen {
		if !absent[name] {
			t.Errorf("table entry does not resolve: %s", name)
		}
	}
}

func TestAccount(t *testing.T) {
	perm := func(typ core.Permission_PermissionType, id int32, name string) *core.Permission {
		return &core.Permission{Type: typ, Id: id, PermissionName: name, Threshold: 2,
			Operations: []byte{0x7f, 0xff}, Keys: []*core.Key{{Address: owner.Bytes(), Weight: 1}, {Address: other.Bytes(), Weight: 1}}}
	}
	acc := &core.Account{
		AccountName:      []byte("café 😀 <&>"),
		Address:          owner.Bytes(),
		Balance:          9007199254740993,
		AssetV2:          map[string]int64{"1000002": 0, "1000001": 7},
		FrozenV2:         []*core.Account_FreezeV2{{Amount: 5}, {Type: core.ResourceCode_ENERGY, Amount: 6}},
		UnfrozenV2:       []*core.Account_UnFreezeV2{{Type: core.ResourceCode_ENERGY, UnfreezeAmount: 1, UnfreezeExpireTime: 2}},
		OwnerPermission:  perm(core.Permission_Owner, 0, "owner"),
		ActivePermission: []*core.Permission{perm(core.Permission_Active, 2, "active")},
		AssetIssued_ID:   []byte("1000001"),
	}
	for _, v := range both {
		out := roundTrip(t, acc, v)
		wantAll(t, out,
			`"address":"`+hexAddr[v]+`"`,
			`"balance":9007199254740993`,
			`"assetV2":[{"key":"1000001","value":7},{"key":"1000002","value":0}]`,
			`"frozenV2":[{"amount":5},{"type":"ENERGY","amount":6}]`,
			`"operations":"7fff"`,
			`{"address":"`+hexAddr[v]+`","weight":1}`,
		)
	}
	out := roundTrip(t, acc, true)
	wantAll(t, out, `"account_name":"café \ud83d\ude00 <&>"`, `"asset_issued_ID":"1000001"`)
	out = roundTrip(t, acc, false)
	wantAll(t, out, `"account_name":"636166c3a920f09f9880203c263e"`, `"asset_issued_ID":"31303030303031"`)

	// Field-number order: account_name(1) precedes address(3), balance(4).
	if !strings.HasPrefix(out, `{"account_name":`) {
		t.Errorf("order: %s", out)
	}
	// printAccount shows asset_issued_ID as text in both modes.
	for _, v := range both {
		b, err := MarshalAccount(acc, MarshalOptions{Visible: v})
		if err != nil {
			t.Fatal(err)
		}
		wantAll(t, string(b), `"asset_issued_ID":"1000001"`)
	}
	if b, _ := MarshalAccount(nil, MarshalOptions{}); string(b) != "{}" {
		t.Errorf("nil account: %s", b)
	}
	b, _ := MarshalMessage(acc, MarshalOptions{Int64AsString: true})
	wantAll(t, string(b), `"balance":"9007199254740993"`, `"value":"7"`, `"weight":"1"`, `"threshold":"2"`, `"id":2`)
}

func TestByteClasses(t *testing.T) {
	// Non-21-byte genesis "address" still encodes; >128 bytes falls back to hex.
	w := &core.Witness{Address: []byte("A new system"), Url: "http://x"}
	out, _ := MarshalMessage(w, MarshalOptions{Visible: true})
	wantAll(t, string(out), `"address":"`+base58Check([]byte("A new system"))+`"`, `"url":"http://x"`)
	long := make([]byte, 129)
	out, _ = MarshalMessage(&core.Witness{Address: long}, MarshalOptions{Visible: true})
	wantAll(t, string(out), strings.Repeat("00", 129))
	if got := base58Check(owner.Bytes()); got != ownerB {
		t.Errorf("base58Check = %s, want %s", got, ownerB)
	}
	// Invalid UTF-8 in a name field is hex.
	out, _ = MarshalMessage(&core.Account{AccountName: []byte{0xff}}, MarshalOptions{Visible: true})
	wantAll(t, string(out), `"account_name":"ff"`)
	// Return.message is text only when visible.
	ret := &api.Return{Code: api.Return_CONTRACT_VALIDATE_ERROR, Message: []byte("bad\n")}
	wantAll(t, roundTrip(t, ret, true), `{"code":"CONTRACT_VALIDATE_ERROR","message":"bad\n"}`)
	wantAll(t, roundTrip(t, ret, false), `"message":"6261640a"`)
	// The memo is not in the tables: hex even when visible.
	raw := &core.TransactionRaw{Data: []byte("hi")}
	wantAll(t, roundTrip(t, raw, true), `{"data":"6869"}`)
}

func TestSmartContractAndChainParameters(t *testing.T) {
	sc := &core.SmartContract{OriginAddress: owner.Bytes(), ContractAddress: other.Bytes(), Bytecode: []byte{0x60}, Name: "T",
		Abi: &core.SmartContract_ABI{Entrys: []*core.SmartContract_ABI_Entry{{Name: "f", Type: core.SmartContract_ABI_Entry_Function,
			StateMutability: core.SmartContract_ABI_Entry_View, Inputs: []*core.SmartContract_ABI_Entry_Param{{Name: "a", Type: "uint256"}}}}}}
	wantAll(t, roundTrip(t, sc, true), `"origin_address":"`+ownerB+`"`, `"contract_address":"`+otherB+`"`, `"bytecode":"60"`)
	wantAll(t, roundTrip(t, sc, false), `"origin_address":"`+owner.Hex()+`"`, `"stateMutability":"View"`)
	cp := &core.ChainParameters{ChainParameter: []*core.ChainParameters_ChainParameter{{Key: "getEnergyFee", Value: 100}, {Key: "getAllowX"}}}
	for _, v := range both {
		want := `{"chainParameter":[{"key":"getEnergyFee","value":100},{"key":"getAllowX"}]}`
		if out := roundTrip(t, cp, v); out != want {
			t.Errorf("got %s", out)
		}
	}
}

func TestDefaultValueMessages(t *testing.T) {
	out, err := MarshalMessage(&core.TransactionBalanceTrace{}, MarshalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	want := `{"transaction_identifier":"","operation":[],"type":"","status":""}`
	if string(out) != want {
		t.Errorf("got %s", out)
	}
}

func TestAnyIsPlainInMessageLayer(t *testing.T) {
	a, err := anypb.New(&core.TransferContract{Amount: 1})
	if err != nil {
		t.Fatal(err)
	}
	c := &core.Transaction_Contract{Type: core.Transaction_Contract_TransferContract, Parameter: a}
	for _, v := range both {
		wantAll(t, roundTrip(t, c, v), `"type_url":"type.googleapis.com/protocol.TransferContract","value":"1801"`)
	}
}

func TestUnmarshalLeniency(t *testing.T) {
	msg := &core.TransferContract{}
	in := `{ # comment
	  "unknown": {"a":[1,{"b":"c"}], "e": {}}, "visible": true,
	  "owner_address": "0x` + owner.Hex() + `", "to_address": null, "amount": 0x10,}`
	if err := UnmarshalMessage([]byte(in), msg, UnmarshalOptions{}); err != nil {
		t.Fatal(err)
	}
	if msg.Amount != 16 || len(msg.OwnerAddress) != 21 || msg.ToAddress != nil {
		t.Errorf("got %v", msg)
	}
	res := &core.Account_FreezeV2{}
	if err := UnmarshalMessage([]byte(`{"type":"ENERGY","amount":[1,010]}`), res, UnmarshalOptions{}); err != nil || res.Amount != 8 {
		t.Errorf("array/octal: %v %v", res, err)
	}
	if err := UnmarshalMessage([]byte(`{"type":1}`), res, UnmarshalOptions{}); err != nil || res.Type != core.ResourceCode_ENERGY {
		t.Errorf("enum number: %v %v", res, err)
	}
	acc := &core.Account{}
	if err := UnmarshalMessage([]byte(`{"account_name":"\ud83d\ude00\/"}`), acc, UnmarshalOptions{Visible: true}); err != nil || string(acc.AccountName) != "😀/" {
		t.Errorf("surrogates: %q %v", acc.AccountName, err)
	}
}

func TestLineTerminatorsAndLoneSurrogate(t *testing.T) {
	msg := &core.Account{}
	in := "# c\r{\"account_name\":\"a\\ud800b\"}"
	if err := UnmarshalMessage([]byte(in), msg, UnmarshalOptions{Visible: true}); err != nil || string(msg.AccountName) != "a?b" {
		t.Errorf("got %q %v", msg.AccountName, err)
	}
	if UnmarshalMessage([]byte("{\"x\":\"a\\\nb\"}"), msg, UnmarshalOptions{}) == nil {
		t.Error("string continued across lines")
	}
}

func TestUnmarshalErrors(t *testing.T) {
	cases := []struct {
		name, in, want string
		visible        bool
	}{
		{"quoted int", `{"amount":"5"}`, "Couldn't parse integer", false},
		{"float", `{"amount":1.5}`, "Couldn't parse integer", false},
		{"overflow", `{"amount":9223372036854775808}`, "out of range", false},
		{"bad hex", `{"owner_address":"zz"}`, "INVALID hex String", false},
		{"base58 when not visible", `{"owner_address":"` + ownerB + `"}`, "INVALID hex String", false},
		{"hex when visible", `{"owner_address":"` + owner.Hex() + `"}`, "invalid address for field: protocol.TransferContract.owner_address", true},
		{"empty address", `{"owner_address":""}`, "invalid address", true},
		{"bad checksum", `{"owner_address":"` + ownerB[:33] + `1"}`, "invalid address", true},
		{"trailing", `{} {}`, "end of the stream", false},
		{"truncated", `{"amount":1`, "", false},
		{"empty", ``, `Expected "{"`, false},
		{"deep", strings.Repeat(`{"x":`, 30) + "1" + strings.Repeat("}", 30), "recursion limit", false},
		{"deep arrays", `{"x":` + strings.Repeat("[", 30), "recursion limit", false},
		{"tokens", `{"x":[` + strings.Repeat("1,", DefaultMaxTokens) + `1]}`, "Token count", false},
		{"invalid utf8", "{\"x\":\"\xff\"}", "invalid UTF-8", false},
	}
	for _, c := range cases {
		err := UnmarshalMessage([]byte(c.in), &core.TransferContract{}, UnmarshalOptions{Visible: c.visible})
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want %q", c.name, err, c.want)
		}
	}
	err := UnmarshalMessage([]byte(`{}`), &core.TransferContract{}, UnmarshalOptions{MaxBytes: 1})
	if err == nil || !strings.Contains(err.Error(), "body size is too big") {
		t.Errorf("size: %v", err)
	}
	var pe *ParseError
	err = UnmarshalMessage([]byte("{\n \"amount\": true}"), &core.TransferContract{}, UnmarshalOptions{})
	if !errors.As(err, &pe) || pe.Line != 2 || pe.Column != 12 {
		t.Errorf("position: %v", err)
	}
	for _, in := range []string{`{"account_name":"\q"}`, `{"account_name":"\u12"}`, `{"account_name":"x`} {
		if UnmarshalMessage([]byte(in), &core.Account{}, UnmarshalOptions{Visible: true}) == nil {
			t.Errorf("accepted %s", in)
		}
	}
	if err := UnmarshalMessage([]byte(`{"type":"NOPE"}`), &core.Account_FreezeV2{}, UnmarshalOptions{}); err == nil {
		t.Error("accepted unknown enum")
	}
}

func TestVisibleFlag(t *testing.T) {
	req := func(method, target, ctype string) *http.Request {
		r := httptest.NewRequest(method, target, nil)
		r.Header.Set("Content-Type", ctype)
		return r
	}
	cases := []struct {
		name string
		r    *http.Request
		body string
		want bool
	}{
		{"get query", req("GET", "/x?visible=TRUE", ""), "", true},
		{"get ignores body", req("GET", "/x", ""), `{"visible":true}`, false},
		{"post body", req("POST", "/x", ""), `{"visible":true}`, true},
		{"post string", req("POST", "/x", ""), `{"visible":"True"}`, true},
		{"post ignores query", req("POST", "/x?visible=true", ""), `{}`, false},
		{"post number", req("POST", "/x", ""), `{"visible":1}`, false},
		{"form", req("POST", "/x", "application/x-www-form-urlencoded"), `a=1&visible=true`, true},
		{"garbage", req("POST", "/x", ""), `{`, false},
		{"post query endpoint", req("POST", "/wallet/getnowblock?visible=true", ""), `{}`, true},
		{"post query endpoint ignores body", req("POST", "/walletsolidity/listwitnesses", ""), `{"visible":true}`, false},
		{"lenient body", req("POST", "/x", ""), `{'a-b':007,"visible":true,}`, true},
		{"single quotes", req("POST", "/x", ""), `{'visible':'true'}`, true},
		{"nested only", req("POST", "/x", ""), `{"a":{"visible":true}}`, false},
		{"last wins", req("POST", "/x", ""), `{"visible":true,"visible":false}`, false},
		{"nil request", nil, `{"visible":true}`, true},
	}
	for _, c := range cases {
		if got := ExtractVisibleFlag(c.r, []byte(c.body)); got != c.want {
			t.Errorf("%s = %v", c.name, got)
		}
	}
	if got := string(ErrorJSON(`a "b"`)); got != `{"Error":"a \"b\""}` {
		t.Errorf("ErrorJSON = %s", got)
	}
	if got := string(ErrorJSON("")); got != `{"Error":"internal server error"}` {
		t.Errorf("ErrorJSON = %s", got)
	}
}
