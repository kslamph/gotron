package trnhttp

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/kslamph/gotron/internal/engine"
	"github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"
)

func devKey(t *testing.T, b string) *crypto.PrivateKey {
	t.Helper()
	k, err := crypto.ParsePrivateKeyHex(strings.Repeat(b, 32))
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// send builds with /wallet/<name>, signs the reply and broadcasts it,
// returning the broadcast response.
func send(t *testing.T, h http.Handler, k *crypto.PrivateKey, name, body string) map[string]any {
	t.Helper()
	_, raw, m := do(t, h, "POST", "/wallet/"+name, body)
	id, _ := m["txID"].(string)
	if id == "" {
		t.Fatalf("%s: %s", name, raw)
	}
	b, err := hex.DecodeString(id)
	if err != nil {
		t.Fatal(err)
	}
	var h32 tron.Hash
	copy(h32[:], b)
	sig, err := crypto.Sign(h32, k)
	if err != nil {
		t.Fatal(err)
	}
	m["signature"] = []string{hex.EncodeToString(sig[:])}
	signed, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	_, _, res := do(t, h, "POST", "/wallet/broadcasttransaction", string(signed))
	return res
}

func TestIssuerContractsThroughHTTP(t *testing.T) {
	alice, bob := devKey(t, "11"), devKey(t, "22")
	a, b := alice.Address().Hex(), bob.Address().Hex()
	cfg := engine.DevConfig{
		DataDir: t.TempDir(),
		Premine: map[tron.Address]tron.SUN{alice.Address(): 100_000_000_000, bob.Address(): 100_000_000_000},
	}
	d, err := engine.NewDev(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	h := NewHandler(d)
	mustSend := func(k *crypto.PrivateKey, name, body string) {
		t.Helper()
		if res := send(t, h, k, name, body); res["result"] != true {
			t.Fatalf("%s rejected: %v", name, res)
		}
	}
	get := func(path, body string) map[string]any {
		t.Helper()
		_, _, m := do(t, h, "POST", path, body)
		return m
	}

	start := time.Now().UnixMilli() + 3_600_000
	issue, _ := json.Marshal(map[string]any{
		"owner_address": a, "name": "476f6c64", "abbr": "47", "url": "75", "total_supply": 1000,
		"trx_num": 1, "num": 1, "start_time": start, "end_time": start + 3_600_000,
		"frozen_supply": []map[string]any{{"frozen_amount": 100, "frozen_days": 1}},
	})
	mustSend(alice, "createassetissue", string(issue))
	mustSend(alice, "updateasset", `{"owner_address":"`+a+`","url":"6e6577","description":"64","new_limit":5,"new_public_limit":6}`)
	if m := get("/wallet/getassetissuebyid", `{"value":"1000001"}`); m["url"] != "6e6577" || m["free_asset_net_limit"] != float64(5) {
		t.Fatalf("updated asset %v", m)
	}

	if _, err := d.Mine(context.Background(), 1, 3_601_000); err != nil {
		t.Fatal(err)
	}
	mustSend(bob, "participateassetissue", `{"owner_address":"`+b+`","to_address":"`+a+`","asset_name":"`+hex.EncodeToString([]byte("1000001"))+`","amount":40}`)
	if _, err := d.Mine(context.Background(), 1, 90_000_000); err != nil {
		t.Fatal(err)
	}
	mustSend(alice, "unfreezeasset", `{"owner_address":"`+a+`"}`)

	// Text ids when visible, hex otherwise.
	mustSend(alice, "setaccountid", `{"owner_address":"`+alice.Address().Base58()+`","account_id":"Alice-Id-1","visible":true}`)
	mustSend(alice, "createwitness", `{"owner_address":"`+a+`","url":"6f6c64"}`)
	mustSend(alice, "updatewitness", `{"owner_address":"`+a+`","update_url":"6e6577"}`)

	check := func() {
		t.Helper()
		lower := hex.EncodeToString([]byte("alice-id-1"))
		for _, path := range []string{"/wallet/getaccountbyid", "/walletsolidity/getaccountbyid"} {
			// bob's address must be ignored.
			m := get(path, `{"account_id":"`+lower+`","address":"`+b+`"}`)
			if m["address"] != a {
				t.Fatalf("%s: %v", path, m)
			}
		}
		_, _, m := do(t, h, "GET", "/wallet/getaccountbyid?visible=true&account_id=ALICE-ID-1", "")
		if m["address"] != alice.Address().Base58() {
			t.Fatalf("GET by id %v", m)
		}
		if _, raw, m := do(t, h, "POST", "/wallet/getaccountbyid", `{"account_id":"6e6f626f64793939","address":"`+b+`"}`); len(m) != 0 {
			t.Fatalf("unknown id returned %s", raw)
		}
		acc := get("/wallet/getaccount", `{"address":"`+a+`"}`)
		if v := acc["assetV2"].([]any)[0].(map[string]any)["value"]; v != float64(960) || acc["frozen_supply"] != nil {
			t.Fatalf("issuer %v", acc)
		}
		ws, err := d.ListWitnesses(context.Background(), false)
		if err != nil || ws[len(ws)-1].Url != "new" {
			t.Fatalf("witnesses %v %v", ws, err)
		}
	}
	check()

	if res := send(t, h, bob, "setaccountid", `{"owner_address":"`+b+`","account_id":"`+hex.EncodeToString([]byte("ALICE-id-1"))+`"}`); res["result"] == true {
		t.Fatalf("duplicate id accepted: %v", res)
	}

	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if d, err = engine.NewDev(cfg); err != nil {
		t.Fatal(err)
	}
	h = NewHandler(d)
	check()
}
