package forkfetch

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os"
	"testing"
	"time"
)

// Opt-in: GOTRON_LIVE_NILE=1 go test -run LiveNile -v ./internal/forkfetch/
func TestLiveNile(t *testing.T) {
	if os.Getenv("GOTRON_LIVE_NILE") != "1" {
		t.Skip("set GOTRON_LIVE_NILE=1")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	rpc := NewJSONRPC(HTTPConfig{URL: "https://nile.trongrid.io/jsonrpc"})
	native := NewHTTPNative(HTTPConfig{URL: "https://nile.trongrid.io"})
	timed := func(name string, start time.Time) {
		t.Logf("%-18s %v", name, time.Since(start).Round(time.Millisecond))
	}

	start := time.Now()
	f, err := New(ctx, Config{Native: native, Storage: rpc})
	if err != nil {
		t.Fatal(err)
	}
	timed("New", start)
	head := f.ForkBlock()
	t.Logf("genesis %s ts=%d", f.Genesis().ID.Hex(), f.Genesis().Timestamp)
	t.Logf("pinned %d %s ts=%d", head.Number, head.ID.Hex(), head.Timestamp)

	// USDT (TXYZopYRdj2D9XRtbG411XZZ3kM5VkAeBf); slot 7 is decimals.
	usdt, err := ParseAddress("41eca9bc828a3005b9a3b909f2cc5c2a54794de05f")
	if err != nil {
		t.Fatal(err)
	}
	var decimals Hash
	decimals[31] = 7
	for _, name := range []string{"StorageAt cold", "StorageAt cached"} {
		start = time.Now()
		word, err := f.StorageAt(ctx, usdt, decimals)
		if err != nil {
			t.Fatal(err)
		}
		timed(name, start)
		if n := binary.BigEndian.Uint64(word[24:]); n != 6 {
			t.Errorf("decimals = %d", n)
		}
	}

	start = time.Now()
	c, err := f.Contract(ctx, usdt)
	if err != nil {
		t.Fatal(err)
	}
	timed("getcontractinfo", start)
	start = time.Now()
	code, err := rpc.Code(ctx, usdt)
	if err != nil {
		t.Fatal(err)
	}
	timed("eth_getCode", start)
	if !bytes.Equal(code, c.RuntimeCode) || bytes.Equal(c.CreationCode, c.RuntimeCode) {
		t.Errorf("code: rpc %d, runtime %d, creation %d bytes", len(code), len(c.RuntimeCode), len(c.CreationCode))
	}
	t.Logf("contract %s origin=%s percent=%d originLimit=%d version=%d state=%+v", c.Name,
		c.OriginAddress.Hex(), c.ConsumeUserResourcePercent, c.OriginEnergyLimit, c.Version, c.State)

	start = time.Now()
	a, err := f.Account(ctx, usdt)
	if err != nil {
		t.Fatal(err)
	}
	timed("getaccount", start)
	t.Logf("account type=%s balance=%d trc10=%d frozenV2=%d", a.Type, a.Balance, len(a.AssetV2), len(a.FrozenV2))

	burn := AddressFromEVM([20]byte{19: 1})
	if b, err := f.Account(ctx, burn); err != nil || b.OwnerPermission == nil {
		t.Errorf("account with permissions: %v", err)
	}
	absent, _ := ParseAddress("41ffffffffffffffffffffffffffffffffffffff12")
	if _, err := f.Account(ctx, absent); !errors.Is(err, ErrNotFound) {
		t.Errorf("absent account: %v", err)
	}
	if _, err := f.Contract(ctx, absent); !errors.Is(err, ErrNotFound) {
		t.Errorf("absent contract: %v", err)
	}
	as, err := f.AssetIssue(ctx, "1004999")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("asset %s %q precision=%d", as.ID, as.Name, as.Precision)
	p, err := f.ChainParameters(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("chain parameters: %d, getEnergyFee=%d", len(p), p["getEnergyFee"])

	n, err := rpc.BlockNumber(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("eth_blockNumber %d", n)

	// A numeric tag is rejected even for a recent block; the client never sends one.
	var out string
	err = rpc.call(ctx, "eth_getStorageAt", &out, evmHex(usdt), "0x7", "0x10")
	var ue *UpstreamError
	if !errors.As(err, &ue) || ue.Code != -32602 {
		t.Errorf("numeric tag: %v", err)
	}
	t.Logf("numeric tag: %v", err)

	if _, err := New(ctx, Config{Native: native, ForkBlock: head.Number - 1000}); !errors.Is(err, ErrHistoricalStateUnavailable) {
		t.Errorf("historical pin: %v", err)
	}
}
