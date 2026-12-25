package forkfetch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	genesisID = "0000000000000000d698d4192c56cb6be724a558448e2684802de4d6cd8690dc"
	headNum   = 100
	contractX = "41eca9bc828a3005b9a3b909f2cc5c2a54794de05f"
	accountX  = "410000000000000000000000000000000000000001"
	absentX   = "41ffffffffffffffffffffffffffffffffffffff12"
)

func blockID(n int) string { return fmt.Sprintf("%016x%032x%016x", n, 0, 0xabcdef0000000000+uint64(n)) }

// node mocks both /wallet/* and /jsonrpc.
type node struct {
	mu      sync.Mutex
	calls   map[string]int
	wallet  map[string]string // method|arg -> body
	rpc     func(method string, params []any) (status int, body string)
	gate    chan struct{} // if set, account and storage requests wait on it
	entered chan struct{}
	srv     *httptest.Server
}

func newNode(t *testing.T) *node {
	n := &node{calls: map[string]int{}, wallet: map[string]string{}, entered: make(chan struct{}, 100)}
	header := func(num int, id, witness string) string {
		return fmt.Sprintf(`{"blockID":"%s","block_header":{"raw_data":{"number":%d,"timestamp":%d,"witness_address":"%s","version":41}}}`,
			id, num, 1000*num, witness)
	}
	n.wallet["getblock|0"] = header(0, genesisID, "41206e65772073797374656d")
	n.wallet["getblock|"] = header(headNum, blockID(headNum), accountX)
	n.wallet["getblock|100"] = n.wallet["getblock|"]
	n.wallet["getblock|50"] = header(50, blockID(50), accountX)
	n.wallet["getaccount|"+accountX] = `{"address":"` + accountX + `","balance":9007199254740993,
		"assetV2":[{"key":"1000001","value":7}],"frozenV2":[{"amount":5},{"type":"ENERGY","amount":6}],
		"owner_permission":{"permission_name":"owner","threshold":1,"keys":[{"address":"` + accountX + `","weight":1}]},
		"active_permission":[{"type":"Active","id":2,"operations":"7fff","keys":[{"address":"` + accountX + `","weight":1}]}],
		"account_resource":{"latest_consume_time_for_energy":123},"unmodelled":true}`
	n.wallet["getcontractinfo|"+contractX] = `{"smart_contract":{"contract_address":"` + contractX + `","origin_address":"` + accountX + `",
		"bytecode":"600a600c","consume_user_resource_percent":30,"origin_energy_limit":1000,"version":1,
		"code_hash":"` + strings.Repeat("11", 32) + `","abi":{"entrys":[]}},"runtimecode":"6001","contract_state":{"energy_factor":4}}`
	n.wallet["getassetissuebyid|1000001"] = `{"id":"1000001","owner_address":"` + accountX + `","name":"414243","precision":6,"total_supply":10}`
	n.wallet["getchainparameters|"] = `{"chainParameter":[{"key":"getEnergyFee","value":100},{"key":"getAllowX"}]}`
	n.rpc = func(method string, params []any) (int, string) {
		switch method {
		case "eth_getBlockByNumber":
			return 200, `{"result":{"hash":"0x` + genesisID + `"}}`
		case "eth_getStorageAt":
			slot := params[1].(string)
			if strings.HasSuffix(slot, "07") {
				return 200, `{"result":"0x` + strings.Repeat("0", 63) + `6"}`
			}
			return 200, `{"result":"0x` + strings.Repeat("0", 64) + `"}`
		}
		return 200, `{"error":{"code":-32601,"message":"method not found"}}`
	}
	n.srv = httptest.NewServer(http.HandlerFunc(n.serve))
	t.Cleanup(n.srv.Close)
	return n
}

func (n *node) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var req map[string]any
	_ = json.Unmarshal(body, &req)
	var key string
	if r.URL.Path == "/jsonrpc" {
		key, _ = req["method"].(string)
	} else {
		arg := ""
		for _, k := range []string{"address", "value", "id_or_num"} {
			if v, ok := req[k].(string); ok {
				arg = v
			}
		}
		key = strings.TrimPrefix(r.URL.Path, "/wallet/") + "|" + arg
	}
	n.mu.Lock()
	n.calls[key]++
	gate, rpc, resp, found := n.gate, n.rpc, n.wallet[key], false
	_, found = n.wallet[key]
	n.mu.Unlock()
	if gate != nil && (key == "eth_getStorageAt" || strings.HasPrefix(key, "getaccount|")) {
		n.entered <- struct{}{}
		<-gate
	}
	if r.URL.Path == "/jsonrpc" {
		params, _ := req["params"].([]any)
		status, b := rpc(key, params)
		w.WriteHeader(status)
		io.WriteString(w, b)
		return
	}
	if !found {
		resp = "{}"
	}
	io.WriteString(w, resp)
}

func (n *node) count(key string) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.calls[key]
}

func (n *node) config() Config {
	return Config{
		Native:  NewHTTPNative(HTTPConfig{URL: n.srv.URL}),
		Storage: NewJSONRPC(HTTPConfig{URL: n.srv.URL + "/jsonrpc"}),
	}
}

func newFetcher(t *testing.T, cfg Config) *Fetcher {
	t.Helper()
	f, err := New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func addr(t *testing.T, s string) Address {
	t.Helper()
	a, err := ParseAddress(s)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func slot(b byte) (h Hash) { h[31] = b; return }

func TestParseAddress(t *testing.T) {
	for _, s := range []string{contractX, "0x" + contractX, contractX[2:], "0x" + contractX[2:]} {
		if a, err := ParseAddress(s); err != nil || a.Hex() != contractX {
			t.Errorf("%q: %v %v", s, a.Hex(), err)
		}
	}
	for _, s := range []string{"", "0x", "41", "42" + contractX[2:], contractX + "00", "zz" + contractX[2:]} {
		if _, err := ParseAddress(s); err == nil {
			t.Errorf("%q accepted", s)
		}
	}
}

func TestMetadataDecodeAndCache(t *testing.T) {
	n := newNode(t)
	f := newFetcher(t, n.config())
	ctx := context.Background()

	for range 2 {
		a, err := f.Account(ctx, addr(t, accountX))
		if err != nil {
			t.Fatal(err)
		}
		if a.Balance != 9007199254740993 || a.AssetV2["1000001"] != 7 || a.FrozenV2[0].Type != "" ||
			a.FrozenV2[1].Amount != 6 || a.OwnerPermission.Keys[0].Weight != 1 ||
			a.Resource.LatestConsumeTimeForEnergy != 123 || !strings.Contains(string(a.Raw), "unmodelled") {
			t.Fatalf("account: %+v", a)
		}
		// Mutation must not reach the cache.
		a.AssetV2["1000001"] = 0
		a.FrozenV2[1].Amount = 0
		a.OwnerPermission.Keys[0].Weight = 0
		a.ActivePermissions[0].Operations[0] = 0
		a.Raw[0] = 0

		c, err := f.Contract(ctx, addr(t, contractX))
		if err != nil {
			t.Fatal(err)
		}
		if c.ConsumeUserResourcePercent != 30 || c.OriginEnergyLimit != 1000 || c.Version != 1 ||
			c.State.EnergyFactor != 4 || c.CodeHash[0] != 0x11 || c.OriginAddress.Hex() != accountX ||
			fmt.Sprintf("%x %x", c.CreationCode, c.RuntimeCode) != "600a600c 6001" {
			t.Fatalf("contract: %+v", c)
		}
		c.RuntimeCode[0] = 0

		as, err := f.AssetIssue(ctx, "1000001")
		if err != nil || string(as.Name) != "ABC" || as.Precision != 6 {
			t.Fatalf("asset: %+v %v", as, err)
		}
		p, err := f.ChainParameters(ctx)
		if err != nil || p["getEnergyFee"] != 100 || len(p) != 2 {
			t.Fatalf("params: %v %v", p, err)
		}
		p["getEnergyFee"] = 0

		// Absence is cached too.
		if _, err := f.Account(ctx, addr(t, absentX)); !errors.Is(err, ErrNotFound) {
			t.Fatalf("absent: %v", err)
		}
		if code, err := f.Code(ctx, addr(t, absentX)); err != nil || len(code) != 0 {
			t.Fatalf("absent code: %x %v", code, err)
		}
	}
	for _, k := range []string{"getaccount|" + accountX, "getaccount|" + absentX, "getcontractinfo|" + contractX,
		"getcontractinfo|" + absentX, "getassetissuebyid|1000001", "getchainparameters|"} {
		if got := n.count(k); got != 1 {
			t.Errorf("%s: %d calls", k, got)
		}
	}
}

func TestStorageCacheIncludingZero(t *testing.T) {
	n := newNode(t)
	f := newFetcher(t, n.config())
	for range 3 {
		for s, want := range map[byte]byte{7: 6, 0: 0} {
			got, err := f.StorageAt(context.Background(), addr(t, contractX), slot(s))
			if err != nil || got != slot(want) {
				t.Fatalf("slot %d: %x %v", s, got, err)
			}
		}
	}
	if got := n.count("eth_getStorageAt"); got != 2 {
		t.Errorf("%d storage calls", got)
	}
}

func TestSingleflightSurvivesCancelledCaller(t *testing.T) {
	n := newNode(t)
	f := newFetcher(t, n.config())
	gate := make(chan struct{})
	n.mu.Lock()
	n.gate = gate
	n.mu.Unlock()

	a := addr(t, contractX)
	ctx, cancel := context.WithCancel(context.Background())
	leader := make(chan error, 1)
	go func() {
		_, err := f.StorageAt(ctx, a, slot(7))
		leader <- err
	}()
	<-n.entered

	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if v, err := f.StorageAt(context.Background(), a, slot(7)); err != nil || v != slot(6) {
				t.Errorf("follower: %x %v", v, err)
			}
		}()
	}
	cancel()
	select {
	case err := <-leader:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("leader: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancelled caller still blocked")
	}
	close(gate)
	wg.Wait()
	if got := n.count("eth_getStorageAt"); got != 1 {
		t.Errorf("%d storage calls", got)
	}
}

func TestStorageErrorsAreNotCached(t *testing.T) {
	n := newNode(t)
	f := newFetcher(t, n.config())
	good := n.rpc
	a := addr(t, contractX)
	for name, resp := range map[string]struct {
		status int
		body   string
	}{
		"rate limit": {429, `{"Error":"rate limit"}`},
		"forbidden":  {403, `denied`},
		"rpc error":  {200, `{"error":{"code":-32602,"message":"bad"}}`},
		"short word": {200, `{"result":"0x01"}`},
		"no prefix":  {200, `{"result":"` + strings.Repeat("0", 64) + `"}`},
		"null":       {200, `{"result":null}`},
		"html":       {200, `<html>`},
		"redirect":   {302, ``},
	} {
		n.mu.Lock()
		n.rpc = func(string, []any) (int, string) { return resp.status, resp.body }
		n.mu.Unlock()
		_, err := f.StorageAt(context.Background(), a, slot(7))
		var ue *UpstreamError
		if !errors.As(err, &ue) || errors.Is(err, ErrStorageFetchUnavailable) || errors.Is(err, ErrNotFound) {
			t.Errorf("%s: %v", name, err)
		}
	}
	n.mu.Lock()
	n.rpc = good
	n.mu.Unlock()
	if v, err := f.StorageAt(context.Background(), a, slot(7)); err != nil || v != slot(6) {
		t.Fatalf("after recovery: %x %v", v, err)
	}
}

func TestWithoutJSONRPC(t *testing.T) {
	n := newNode(t)
	missing := n.config()
	missing.Storage = nil
	notFound := n.config()
	notFound.Storage = NewJSONRPC(HTTPConfig{URL: n.srv.URL + "/jsonrpc"})
	n.rpc = func(string, []any) (int, string) { return 404, "not found" }

	for name, cfg := range map[string]Config{"none": missing, "404": notFound} {
		f := newFetcher(t, cfg)
		ctx := context.Background()
		if _, err := f.StorageAt(ctx, addr(t, contractX), slot(1)); !errors.Is(err, ErrStorageFetchUnavailable) ||
			!strings.Contains(err.Error(), "--fork-jsonrpc") {
			t.Errorf("%s: %v", name, err)
		}
		if code, err := f.Code(ctx, addr(t, contractX)); err != nil || len(code) != 2 {
			t.Errorf("%s code: %v", name, err)
		}
		if _, err := f.Account(ctx, addr(t, accountX)); err != nil {
			t.Errorf("%s account: %v", name, err)
		}
	}
}

func TestChainMismatch(t *testing.T) {
	n := newNode(t)
	good := n.rpc
	wrong := func(string, []any) (int, string) { return 200, `{"result":{"hash":"0x` + blockID(0) + `"}}` }
	n.rpc = wrong
	if _, err := New(context.Background(), n.config()); !errors.Is(err, ErrChainMismatch) {
		t.Fatalf("New: %v", err)
	}
	// Unreachable at New: verification happens before the first slot is served.
	n.rpc = func(string, []any) (int, string) { return 503, "" }
	f := newFetcher(t, n.config())
	n.mu.Lock()
	n.rpc = wrong
	n.mu.Unlock()
	if _, err := f.StorageAt(context.Background(), addr(t, contractX), slot(7)); !errors.Is(err, ErrChainMismatch) {
		t.Fatalf("StorageAt: %v", err)
	}
	if n.count("eth_getStorageAt") != 0 {
		t.Fatal("read storage from an unverified upstream")
	}
	n.mu.Lock()
	n.rpc = good
	n.mu.Unlock()
	if _, err := f.StorageAt(context.Background(), addr(t, contractX), slot(7)); err != nil {
		t.Fatal(err)
	}
}

func TestForkBlockPin(t *testing.T) {
	n := newNode(t)
	cfg := n.config()

	f := newFetcher(t, cfg)
	b := f.ForkBlock()
	if b.Number != headNum || f.HistoricalPin() || b.RefBlockBytes() != [2]byte{0, headNum} ||
		b.RefBlockHash() != [8]byte(b.ID[8:16]) || b.WitnessAddress.Hex() != accountX ||
		f.Genesis().WitnessAddress != (Address{}) {
		t.Fatalf("head pin: %+v", b)
	}
	cfg.ForkBlock = 50
	if _, err := New(context.Background(), cfg); !errors.Is(err, ErrHistoricalStateUnavailable) {
		t.Fatalf("historical: %v", err)
	}
	cfg.AllowLatestState = true
	if f := newFetcher(t, cfg); f.ForkBlock().Number != 50 || !f.HistoricalPin() {
		t.Fatalf("opt-in: %+v", f.ForkBlock())
	}
	cfg.ForkBlock = headNum + 1
	if _, err := New(context.Background(), cfg); err == nil {
		t.Fatal("future block accepted")
	}
}

func TestNativeErrors(t *testing.T) {
	n := newNode(t)
	f := newFetcher(t, n.config())
	key := "getaccount|" + accountX
	good := n.wallet[key]
	for name, body := range map[string]string{
		"error member":  `{"Error":"class x : boom"}`,
		"malformed":     `nope`,
		"other address": `{"address":"` + absentX + `"}`,
	} {
		n.mu.Lock()
		n.wallet[key] = body
		n.mu.Unlock()
		var ue *UpstreamError
		if _, err := f.Account(context.Background(), addr(t, accountX)); !errors.As(err, &ue) {
			t.Errorf("%s: %v", name, err)
		}
	}
	n.mu.Lock()
	n.wallet[key] = good
	n.mu.Unlock()
	if _, err := f.Account(context.Background(), addr(t, accountX)); err != nil {
		t.Fatal(err)
	}
}

func TestAPIKeyHeaderAndURLNotLeaked(t *testing.T) {
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("TRON-PRO-API-KEY")
		w.WriteHeader(500)
	}))
	cfg := HTTPConfig{URL: srv.URL + "/secret-path", Header: http.Header{"TRON-PRO-API-KEY": {"k"}}}
	_, err := NewJSONRPC(cfg).BlockNumber(context.Background())
	if got != "k" || err == nil {
		t.Fatalf("header %q err %v", got, err)
	}
	srv.Close()
	_, err = NewJSONRPC(cfg).BlockNumber(context.Background())
	if err == nil || strings.Contains(err.Error(), "secret-path") {
		t.Fatalf("leak: %v", err)
	}
}
