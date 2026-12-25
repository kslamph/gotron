package engine

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/devchain"
	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/internal/gateway/ethjsonrpc"
	"github.com/kslamph/gotron/internal/gateway/streamgrpc"
	"github.com/kslamph/gotron/internal/gateway/trngrpc"
	"github.com/kslamph/gotron/internal/gateway/trnhttp"
	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pb/core"
	v1 "github.com/kslamph/gotron/pb/gotron/v1"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

func post(t *testing.T, h http.Handler, path, body string) []byte {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Body.Bytes()
}

// rpc calls a JSON-RPC method and returns the result, or the error message.
func rpc(t *testing.T, h http.Handler, method, params string) (string, string) {
	t.Helper()
	var r struct {
		Result json.RawMessage
		Error  *backend.RPCError
	}
	body := post(t, h, "/", fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":%q,"params":%s}`, method, params))
	must(t, json.Unmarshal(body, &r))
	if r.Error != nil {
		return "", r.Error.Message
	}
	return string(r.Result), ""
}

func streamClient(t *testing.T, b backend.Backend) v1.StreamServiceClient {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	v1.RegisterStreamServiceServer(srv, streamgrpc.NewStreamServiceServer(b))
	go func() { _ = srv.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	must(t, err)
	t.Cleanup(func() { conn.Close(); srv.Stop() })
	return v1.NewStreamServiceClient(conn)
}

// entryPoints submits tx through every client-facing broadcast surface. Each
// reports whether it was accepted, and the reply.
func entryPoints(t *testing.T, d *DevBackend) map[string]func(*core.Transaction) (bool, string) {
	t.Helper()
	eth := ethjsonrpc.NewHandler(d)
	t.Cleanup(eth.Close)
	web := trnhttp.NewHandler(d)
	wallet := trngrpc.NewWalletServer(d)
	stream := streamClient(t, d)
	rawHex := func(tx *core.Transaction) string {
		b, err := proto.Marshal(tx)
		must(t, err)
		return hex.EncodeToString(b)
	}
	ethSend := func(method string) func(*core.Transaction) (bool, string) {
		return func(tx *core.Transaction) (bool, string) {
			res, msg := rpc(t, eth, method, `["0x`+rawHex(tx)+`"]`)
			return res != "", res + msg
		}
	}
	httpSend := func(path, body string) (bool, string) {
		out := post(t, web, path, body)
		var r struct{ Result bool }
		_ = json.Unmarshal(out, &r)
		return r.Result, string(out)
	}
	return map[string]func(*core.Transaction) (bool, string){
		"backend": func(tx *core.Transaction) (bool, string) {
			r := broadcast(t, d, tx)
			return r.Accepted, r.Message
		},
		"eth_sendRawTransaction":  ethSend("eth_sendRawTransaction"),
		"tron_sendRawTransaction": ethSend("tron_sendRawTransaction"),
		"broadcasttransaction": func(tx *core.Transaction) (bool, string) {
			b, err := tronjson.MarshalTransaction(tx, tronjson.MarshalOptions{})
			must(t, err)
			return httpSend("/wallet/broadcasttransaction", string(b))
		},
		"broadcasthex": func(tx *core.Transaction) (bool, string) {
			return httpSend("/wallet/broadcasthex", `{"transaction":"`+rawHex(tx)+`"}`)
		},
		"grpc": func(tx *core.Transaction) (bool, string) {
			r, err := wallet.BroadcastTransaction(ctx, tx)
			must(t, err)
			return r.Result, r.Code.String()
		},
		"grpc hex": func(tx *core.Transaction) (bool, string) {
			r, err := wallet.BroadcastHex(ctx, rawHex(tx))
			must(t, err)
			return r.Result, r.Code.String()
		},
		"stream": func(tx *core.Transaction) (bool, string) {
			s, err := stream.BroadcastStream(ctx)
			must(t, err)
			must(t, s.Send(tx))
			ack, err := s.Recv()
			must(t, err)
			must(t, s.CloseSend())
			return ack.Accepted, ack.ErrorMessage
		},
	}
}

// Unsigned and wrongly signed transactions of unlocked and impersonated
// owners are refused everywhere, including copies of a transaction the node
// itself is holding unsigned.
func TestBroadcastStillVerifiesSignatures(t *testing.T) {
	d := newDev(t, DevConfig{Strategy: devchain.StrategyManual, UnlockedAccounts: []tron.Address{alice.Address()}})
	must(t, d.SetAccountBalance(ctx, carol.Address(), 1_000_000_000))
	must(t, d.Impersonate(ctx, carol.Address()))
	pending, err := d.SubscribePendingTxs(ctx, eventbus.PendingTxFilter{})
	must(t, err)
	to := bob.Address()
	txs := map[string]*core.Transaction{}
	for name, owner := range map[string]tron.Address{"unlocked": alice.Address(), "impersonated": carol.Address()} {
		send(t, d, backend.SendTxRequest{From: owner, To: &to, Value: 1_000_000})
		held := (<-pending.C()).Tx
		txs[name+" held"] = proto.Clone(held).(*core.Transaction)
		txs[name+" fresh"] = build(t, d, core.Transaction_Contract_TransferContract, &core.TransferContract{
			OwnerAddress: owner.Bytes(), ToAddress: to.Bytes(), Amount: 2_000_000,
		}, backend.BuildTxOpts{})
	}
	entries := entryPoints(t, d)
	for entry, submit := range entries {
		for name, tx := range txs {
			unsigned := proto.Clone(tx).(*core.Transaction)
			for kind, bad := range map[string]*core.Transaction{
				"unsigned":  unsigned,
				"wrong key": sign(t, proto.Clone(tx).(*core.Transaction), bob),
			} {
				ok, reply := submit(bad)
				if ok || !strings.Contains(strings.ToLower(reply), "sig") {
					t.Errorf("%s, %s %s: accepted=%v %s", entry, name, kind, ok, reply)
				}
			}
		}
	}
	if d.chain.MempoolSize() != 2 {
		t.Fatalf("mempool = %d", d.chain.MempoolSize())
	}
	// The same harness does accept a correctly signed transaction.
	var amount int64
	for entry, submit := range entries {
		amount++
		if ok, reply := submit(sign(t, transfer(t, d, amount, backend.BuildTxOpts{}), alice)); !ok {
			t.Errorf("%s rejected a signed transaction: %s", entry, reply)
		}
	}
}

func TestJSONRPCControls(t *testing.T) {
	d := newDev(t, DevConfig{UnlockedAccounts: []tron.Address{alice.Address()}})
	h := ethjsonrpc.NewHandler(d)
	t.Cleanup(h.Close)
	ok := func(method, params, want string) {
		t.Helper()
		if res, msg := rpc(t, h, method, params); msg != "" || res != want {
			t.Fatalf("%s %s = %s %s, want %s", method, params, res, msg, want)
		}
	}
	a, c := alice.Address().EVM().Hex(), carol.Address().EVM().Hex()
	contract := testKey(0x44).Address()
	k := contract.EVM().Hex()
	seconds := headTs(t, d)/1000 + 1000

	ok("eth_accounts", `[]`, `["`+a+`"]`)

	ok("evm_setNextBlockTimestamp", fmt.Sprintf(`[%d]`, seconds), "null")
	ok("evm_mine", `[]`, "null")
	if got := headTs(t, d); got != seconds*1000 {
		t.Fatal("timestamp", got)
	}
	ok("anvil_setNextBlockTimestamp", fmt.Sprintf(`["0x%x"]`, seconds+100), "null")
	ok("anvil_mine", `["0x2"]`, "null")
	if got, n := headTs(t, d), height(head(t, d)); got <= (seconds+100)*1000 || n != 3 {
		t.Fatal(got, n)
	}
	// evm_mine takes an absolute time, as a number or in an object.
	ok("evm_mine", fmt.Sprintf(`[%d]`, seconds+200), "null")
	if got, n := headTs(t, d), height(head(t, d)); got != (seconds+200)*1000 || n != 4 {
		t.Fatal(got, n)
	}
	ok("evm_mine", fmt.Sprintf(`[{"timestamp":%d,"blocks":2}]`, seconds+300), "null")
	if got, n := headTs(t, d), height(head(t, d)); got <= (seconds+300)*1000 || n != 6 {
		t.Fatal(got, n)
	}
	for _, method := range []string{"evm_mine", "evm_setNextBlockTimestamp"} {
		if _, msg := rpc(t, h, method, fmt.Sprintf(`[%d]`, seconds)); msg == "" {
			t.Fatal(method, "accepted a past time")
		}
	}

	ok("anvil_getAutomine", `[]`, "true")
	ok("evm_setAutomine", `[false]`, "true")
	ok("anvil_getAutomine", `[]`, "false")
	ok("evm_setAutomine", `[true]`, "true")

	code := "0x" + hex.EncodeToString(returnsSlot0)
	ok("hardhat_setCode", fmt.Sprintf(`[%q,%q]`, k, code), "true")
	ok("anvil_setCode", fmt.Sprintf(`[%q,%q]`, k, code), "null")
	ok("hardhat_setStorageAt", fmt.Sprintf(`[%q,"0x0","0x%064x"]`, k, 7), "true")
	ok("anvil_setStorageAt", fmt.Sprintf(`[%q,"0x1","0x%064x"]`, k, 8), "true")
	ok("eth_getCode", fmt.Sprintf(`[%q]`, k), `"`+code+`"`)
	ok("eth_call", fmt.Sprintf(`[{"to":%q}]`, k), fmt.Sprintf(`"0x%064x"`, 7))

	ok("anvil_setBalance", fmt.Sprintf(`[%q,"0x174876e800"]`, c), "null")
	transferArgs := fmt.Sprintf(`[{"from":%q,"to":%q,"value":"0xf4240"}]`, c, bob.Address().EVM().Hex())
	for _, prefix := range []string{"hardhat_", "anvil_"} {
		want := map[string]string{"hardhat_": "true", "anvil_": "null"}[prefix]
		ok(prefix+"impersonateAccount", `["`+c+`"]`, want)
		if _, msg := rpc(t, h, "eth_sendTransaction", transferArgs); msg != "" {
			t.Fatal(msg)
		}
		ok(prefix+"stopImpersonatingAccount", `["`+c+`"]`, want)
		if _, msg := rpc(t, h, "eth_sendTransaction", transferArgs); !strings.Contains(msg, "neither unlocked nor impersonated") {
			t.Fatal(msg)
		}
	}
	// value is SUN, as eth_getBalance.
	ok("eth_getBalance", `["`+bob.Address().EVM().Hex()+`"]`, `"0x1e8480"`)

	// Deploy, then call with a gas limit.
	res, msg := rpc(t, h, "eth_sendTransaction", fmt.Sprintf(`[{"from":%q,"data":"0x%x"}]`, a, creationOf(storesCalldata)))
	if msg != "" {
		t.Fatal(msg)
	}
	var id string
	must(t, json.Unmarshal([]byte(res), &id))
	raw, err := hex.DecodeString(strings.TrimPrefix(id, "0x"))
	must(t, err)
	deployed, err := tron.AddressFromBytes(receipt(t, d, tron.TxID(raw)).ContractAddress)
	must(t, err)
	if _, msg := rpc(t, h, "eth_sendTransaction", fmt.Sprintf(`[{"from":%q,"to":%q,"gas":"0x186a0","input":"0x%064x"}]`,
		a, deployed.EVM().Hex(), 6)); msg != "" {
		t.Fatal(msg)
	}
	if v, _ := d.GetStorageAt(ctx, deployed, tron.Hash{}); v != word(6) {
		t.Fatalf("slot %x", v)
	}
	b := head(t, d).Transactions[0].GetRawData()
	if b.FeeLimit != 100_000*100 {
		t.Fatal("fee limit", b.FeeLimit)
	}

	ok("tron_setReward", fmt.Sprintf(`[%q,"0x2a"]`, a), "null")
	if r, _ := d.GetReward(ctx, alice.Address(), false); r != 42 {
		t.Fatal("reward", r)
	}
}

func TestJSONRPCWithDisableAdmin(t *testing.T) {
	d := newDev(t, DevConfig{DisableAdmin: true, UnlockedAccounts: []tron.Address{alice.Address()}})
	h := ethjsonrpc.NewHandler(d)
	t.Cleanup(h.Close)
	if res, msg := rpc(t, h, "eth_accounts", `[]`); res != "[]" {
		t.Fatal(res, msg)
	}
	for _, m := range []string{"eth_sendTransaction", "evm_setAutomine", "evm_setNextBlockTimestamp", "anvil_getAutomine",
		"hardhat_setCode", "hardhat_setStorageAt", "hardhat_impersonateAccount", "tron_setReward"} {
		if _, msg := rpc(t, h, m, `[{}]`); !strings.Contains(msg, "admin") {
			t.Errorf("%s: %q", m, msg)
		}
	}
}
