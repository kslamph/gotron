package gotron

import (
	"io"
	"net/http"
	"strings"
	"testing"
)

func jsonRPC(t *testing.T, addr, body string) string {
	t.Helper()
	resp, err := http.Post("http://"+addr, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	return string(must(io.ReadAll(resp.Body)))
}

// miner.unlocked_accounts can send without a signature over JSON-RPC, other
// accounts cannot, and rpc.disable_admin turns the feature off.
func TestUnlockedAccounts(t *testing.T) {
	alice, bob := aliceKey.Address(), bobKey.Address()
	const accounts = `{"jsonrpc":"2.0","id":1,"method":"eth_accounts","params":[]}`
	sendFrom := func(from, to Address) string {
		return `{"jsonrpc":"2.0","id":1,"method":"eth_sendTransaction","params":[{"from":"` +
			from.EVM().Hex() + `","to":"` + to.EVM().Hex() + `","value":"0x7b"}]}`
	}
	cfg := devConfig()
	cfg.RPC.JSONRPC = "127.0.0.1:0"
	cfg.Miner.UnlockedAccounts = []string{alice.Base58()}

	n := startNode(t, cfg)
	if got := jsonRPC(t, n.JSONRPCAddr(), accounts); !strings.Contains(got, alice.EVM().Hex()) || strings.Contains(got, bob.EVM().Hex()) {
		t.Fatalf("eth_accounts: %s", got)
	}
	if got := jsonRPC(t, n.JSONRPCAddr(), sendFrom(alice, bob)); !strings.Contains(got, `"result":"0x`) {
		t.Fatalf("unlocked send: %s", got)
	}
	if got := jsonRPC(t, n.JSONRPCAddr(), sendFrom(bob, alice)); !strings.Contains(got, `"error"`) {
		t.Fatalf("locked account sent: %s", got)
	}

	cfg.RPC.DisableAdmin = true
	n = startNode(t, cfg)
	if got := jsonRPC(t, n.JSONRPCAddr(), sendFrom(alice, bob)); !strings.Contains(got, `"error"`) {
		t.Fatalf("sent with admin disabled: %s", got)
	}

	cfg.Miner.UnlockedAccounts = []string{"nonsense"}
	if _, err := New(cfg); err == nil || !strings.Contains(err.Error(), "unlocked_accounts") {
		t.Fatalf("bad address: %v", err)
	}
}
