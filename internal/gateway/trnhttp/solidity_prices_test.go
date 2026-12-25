package trnhttp

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/gateway/trngrpc"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// priceConn answers the reads either upstream may get for a price.
type priceConn struct {
	grpc.ClientConnInterface
	mu    sync.Mutex
	calls []string
}

const (
	solidEnergy    = "0:100,1600000000000:140,1700000000000:210"
	solidBandwidth = "0:10,1600000000000:1000"
)

func (c *priceConn) Invoke(_ context.Context, method string, _, reply any, _ ...grpc.CallOption) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, method)
	var m proto.Message
	switch method {
	case "/protocol.Wallet/GetChainParameters":
		m = &core.ChainParameters{ChainParameter: []*core.ChainParameters_ChainParameter{
			{Key: "getEnergyFee", Value: 420}, {Key: "getTransactionFee", Value: 999},
		}}
	case "/protocol.WalletSolidity/GetEnergyPrices":
		m = &api.PricesResponseMessage{Prices: solidEnergy}
	case "/protocol.WalletSolidity/GetBandwidthPrices":
		m = &api.PricesResponseMessage{Prices: solidBandwidth}
	default:
		return fmt.Errorf("unexpected call %s", method)
	}
	proto.Merge(reply.(proto.Message), m)
	return nil
}

// Solidity prices are the solidity upstream's history, never the head's.
func TestSolidityPrices(t *testing.T) {
	ctx := context.Background()
	local := backend.NewFakeBackend(backend.ModeFollower)
	t.Cleanup(local.Events().Close)
	local.Fail["ChainParameters"] = backend.ErrUnsupportedInFollowerMode
	local.Fail["PriceHistory"] = backend.ErrUnsupportedInFollowerMode
	full, solid := &priceConn{}, &priceConn{}
	b := backend.WithUpstreamFallback(local, api.NewWalletClient(full), api.NewWalletSolidityClient(solid))
	h, s, w := NewHandler(b), trngrpc.NewWalletSolidityServer(b), trngrpc.NewWalletServer(b)
	empty := &api.EmptyMessage{}
	type rpc func(context.Context, *api.EmptyMessage) (*api.PricesResponseMessage, error)

	for _, c := range []struct {
		route        string
		solid, head  rpc
		want, onHead string
		onHeadHTTP   string
	}{
		{"getenergyprices", s.GetEnergyPrices, w.GetEnergyPrices, solidEnergy, "1700000000000:420", "0:420"},
		{"getbandwidthprices", s.GetBandwidthPrices, w.GetBandwidthPrices, solidBandwidth, "1700000000000:999", "0:999"},
	} {
		if m, err := c.solid(ctx, empty); err != nil || m.GetPrices() != c.want {
			t.Errorf("solidity gRPC %s: %v %v, want %s", c.route, m, err, c.want)
		}
		if _, body, m := do(t, h, "GET", "/walletsolidity/"+c.route, ""); m["prices"] != c.want {
			t.Errorf("/walletsolidity/%s: %s, want %s", c.route, body, c.want)
		}
		if m, err := c.head(ctx, empty); err != nil || m.GetPrices() != c.onHead {
			t.Errorf("wallet gRPC %s: %v %v, want %s", c.route, m, err, c.onHead)
		}
		if _, body, m := do(t, h, "GET", "/wallet/"+c.route, ""); m["prices"] != c.onHeadHTTP {
			t.Errorf("/wallet/%s: %s, want %s", c.route, body, c.onHeadHTTP)
		}
	}
	if slices.ContainsFunc(solid.calls, func(m string) bool { return !strings.HasPrefix(m, "/protocol.WalletSolidity/") }) {
		t.Errorf("solidity upstream calls: %v", solid.calls)
	}

	full = &priceConn{}
	b = backend.WithUpstreamFallback(local, api.NewWalletClient(full), nil)
	h, s = NewHandler(b), trngrpc.NewWalletSolidityServer(b)
	for route, call := range map[string]rpc{"getenergyprices": s.GetEnergyPrices, "getbandwidthprices": s.GetBandwidthPrices} {
		if m, err := call(ctx, empty); status.Code(err) != codes.Unavailable {
			t.Errorf("without a solidity upstream, gRPC %s: %v %v", route, m, err)
		}
		if _, body, m := do(t, h, "GET", "/walletsolidity/"+route, ""); m["Error"] == nil {
			t.Errorf("without a solidity upstream, /walletsolidity/%s: %s", route, body)
		}
	}
	if len(full.calls) != 0 {
		t.Errorf("solidity prices reached the full node: %v", full.calls)
	}
}
