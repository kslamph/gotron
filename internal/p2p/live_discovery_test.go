package p2p

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestLiveDiscovery(t *testing.T) {
	if os.Getenv("GOTRON_LIVE_P2P") != "1" {
		t.Skip("set GOTRON_LIVE_P2P=1 to query real TRON discovery")
	}
	for _, network := range []Network{Nile(), Mainnet()} {
		t.Run(network.Name, func(t *testing.T) {
			m, err := NewManager(Config{Network: network})
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			nodes, err := m.Discover(ctx, network.Seeds)
			t.Logf("kad: %d nodes err=%v sample=%v", len(nodes), err, nodes[:min(3, len(nodes))])
			if len(nodes) == 0 {
				t.Error("no nodes from UDP discovery")
			}
			for _, url := range network.DNSTrees {
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()
				got, err := ResolveTree(ctx, url, 40, nil)
				t.Logf("dns %s: %d nodes err=%v sample=%v", url, len(got), err, got[:min(3, len(got))])
				if err != nil {
					t.Error(err)
				}
			}
		})
	}
}
