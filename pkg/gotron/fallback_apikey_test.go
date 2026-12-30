package gotron

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/kslamph/gotron/internal/forkfetch"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

const fakeFallbackKey = "fake-fallback-key-for-test"

type logCapture struct {
	mu    sync.Mutex
	lines []string
}

func (l *logCapture) logf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

func (l *logCapture) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.lines...)
}

// captureFull records the TRON-PRO-API-KEY metadata of each call.
type captureFull struct {
	api.UnimplementedWalletServer
	mu   sync.Mutex
	keys []string
}

func (s *captureFull) GetAccount(ctx context.Context, a *core.Account) (*core.Account, error) {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		s.mu.Lock()
		s.keys = append(s.keys, md.Get(apiKeyHeader)...)
		s.mu.Unlock()
	}
	return &core.Account{Address: a.Address, Balance: 77}, nil
}

// captureSolidity records TRON-PRO-API-KEY metadata on the solidity service
// through the same captureFull.
type captureSolidity struct {
	api.UnimplementedWalletSolidityServer
	inner *captureFull
}

func (s captureSolidity) GetAccount(ctx context.Context, a *core.Account) (*core.Account, error) {
	return s.inner.GetAccount(ctx, a)
}

func (s *captureFull) captured() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.keys...)
}

func fallbackNode(t *testing.T, logs *logCapture, mutate func(*Config)) *Node {
	t.Helper()
	cfg := followerConfig()
	cfg.Fallback.APIKeyEnv = "GOTRON_TEST_FALLBACK_API_KEY"
	if mutate != nil {
		mutate(&cfg)
	}
	n, err := New(cfg, WithP2PTransport(&fakeTransport{}), WithLogger(logs.logf))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	return n
}

// A non-TronGrid gRPC upstream (here a local server, standing in for a
// private proxy) must receive no API key, for either gRPC service, and
// startup must log each withheld field without naming the key or address.
func TestFallbackAPIKeyNotSentToNonTronGridGRPC(t *testing.T) {
	t.Setenv("GOTRON_TEST_FALLBACK_API_KEY", fakeFallbackKey)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &captureFull{}
	gs := grpc.NewServer()
	api.RegisterWalletServer(gs, srv)
	api.RegisterWalletSolidityServer(gs, captureSolidity{inner: srv})
	go gs.Serve(lis)
	t.Cleanup(gs.Stop)

	logs := &logCapture{}
	n := fallbackNode(t, logs, func(cfg *Config) {
		cfg.Fallback.GRPC = lis.Addr().String()
		cfg.Fallback.GRPCSolidity = lis.Addr().String()
	})
	u, err := n.upstreams()
	if err != nil {
		t.Fatal(err)
	}
	if u.Full == nil {
		t.Fatal("no full upstream")
	}
	client := api.NewWalletClient(u.Full)
	if _, err := client.GetAccount(testContext(t), &core.Account{Address: bobKey.Address().Bytes()}); err != nil {
		t.Fatal(err)
	}
	if u.Solidity == nil {
		t.Fatal("no solidity upstream")
	}
	solidity := api.NewWalletSolidityClient(u.Solidity)
	if _, err := solidity.GetAccount(testContext(t), &core.Account{Address: bobKey.Address().Bytes()}); err != nil {
		t.Fatal(err)
	}
	if got := srv.captured(); len(got) != 0 {
		t.Fatalf("non-TronGrid upstream received TRON-PRO-API-KEY metadata %q", got)
	}
	assertWithheldLog(t, logs.snapshot(), "fallback.grpc", lis.Addr().String())
	assertWithheldLog(t, logs.snapshot(), "fallback.grpc_solidity", lis.Addr().String())
}

// The same decision applies to the JSON-RPC upstream.
func TestFallbackAPIKeyNotSentToNonTronGridJSONRPC(t *testing.T) {
	t.Setenv("GOTRON_TEST_FALLBACK_API_KEY", fakeFallbackKey)
	var mu sync.Mutex
	var gotKey string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotKey = r.Header.Get(apiKeyHeader)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"jsonrpc":"2.0","id":1,"result":"0x%s"}`, strings.Repeat("00", 32))
	}))
	defer srv.Close()

	logs := &logCapture{}
	n := fallbackNode(t, logs, func(cfg *Config) {
		cfg.Fallback.JSONRPC = srv.URL
	})
	u, err := n.upstreams()
	if err != nil {
		t.Fatal(err)
	}
	if u.Storage == nil {
		t.Fatal("no storage upstream")
	}
	if _, err := u.Storage.StorageAt(testContext(t), forkfetch.Address(bobKey.Address()), forkfetch.Hash{}); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	got := gotKey
	mu.Unlock()
	if got != "" {
		t.Fatalf("non-TronGrid upstream received TRON-PRO-API-KEY %q", got)
	}
	assertWithheldLog(t, logs.snapshot(), "fallback.jsonrpc", srv.URL)
}

func TestIsTronGridUpstream(t *testing.T) {
	tronGrid := []string{
		"trongrid.io",
		"trongrid.io:50051",
		"trongrid.io.",
		"grpc.trongrid.io:50051",
		"grpc.trongrid.io:50052", // plaintext TronGrid gRPC keeps the key
		"api.trongrid.io",
		"nile.trongrid.io:443",
		"a.b.trongrid.io:50051",
		"GRPC.TronGrid.IO:50051",
		"grpc.trongrid.io.:50051",
		"https://api.trongrid.io/jsonrpc",
		"https://nile.trongrid.io:443/jsonrpc?x=1",
		"http://user:pass@grpc.trongrid.io:50051/path",
		"https://GRPC.TronGrid.IO./jsonrpc",
		"dns:///grpc.trongrid.io:50051",
		"dns:///grpc.trongrid.io.:50051",
		"dns:///api.trongrid.io:443",
		"passthrough:///grpc.trongrid.io:50051",
		"dns:grpc.trongrid.io:50051",
		"dns:/grpc.trongrid.io:50051",
		"passthrough:grpc.trongrid.io:50051",
		"/grpc.trongrid.io:50051",
	}
	for _, addr := range tronGrid {
		if !isTronGridUpstream(addr) {
			t.Errorf("isTronGridUpstream(%q) = false, want true", addr)
		}
	}

	other := []string{
		"",
		"   ",
		"10.10.10.14:50051", // private proxy in production
		"127.0.0.1:50051",
		"localhost:50051",
		"[::1]:50051",
		"fullnode.example:50051",
		"evil.com:50051",
		// Lookalikes: the label boundary and the parsed host matter.
		"eviltrongrid.io:50051",
		"nottrongrid.io:50051",
		"trongrid.io.evil.com:50051",
		"api.trongrid.io.evil.com",
		"https://trongrid.io.evil.com/jsonrpc",
		"http://trongrid.io@evil.com",
		"http://trongrid.io@evil.com:443/jsonrpc",
		"http://grpc.trongrid.io@evil.com",
		"https://user:pass@evil.com/jsonrpc",
		"trongrid.io@evil.com:50051",
		"grpc.trongrid.io@evil.com:50051",
		"dns:///evil.com:50051",
		"dns:///trongrid.io.evil.com:50051",
		"dns://grpc.trongrid.io/evil.com:50051",
		"dns:trongrid.io@evil.com:50051",
		// Unparseable addresses fail closed.
		"http://[::1",
		"http://trongrid.io:badport/",
		"grpc.trongrid.io:badport",
		"grpc.trongrid.io:",
		"grpc.trongrid.io:50051:extra",
		"trongrid.io..",
		".trongrid.io:50051",
		"grpc..trongrid.io:50051",
		"unix:///tmp/grpc.trongrid.io.sock",
		"https:///jsonrpc",
	}
	for _, addr := range other {
		if isTronGridUpstream(addr) {
			t.Errorf("isTronGridUpstream(%q) = true, want false", addr)
		}
	}
}

// The decision yields the key for TronGrid upstreams (gRPC and JSON-RPC
// alike, without any network call) and withholds it, with one log line
// naming only the field, for others.
func TestFallbackKeyDecision(t *testing.T) {
	for _, tc := range []struct{ addr, field string }{
		{"grpc.trongrid.io:50051", "fallback.grpc"},
		{"grpc.trongrid.io:50052", "fallback.grpc_solidity"},
		{"dns:///grpc.trongrid.io:50051", "fallback.grpc"},
		{"https://api.trongrid.io/jsonrpc", "fallback.jsonrpc"},
	} {
		logs := &logCapture{}
		n := &Node{o: options{logf: logs.logf}}
		if got := n.fallbackKey(tc.addr, fakeFallbackKey, tc.field); got != fakeFallbackKey {
			t.Errorf("fallbackKey(%q) = %q, want the key", tc.addr, got)
		}
		if lines := logs.snapshot(); len(lines) != 0 {
			t.Errorf("fallbackKey(%q) logged %q, want no log", tc.addr, lines)
		}
	}

	for _, tc := range []struct{ addr, field string }{
		{"10.10.10.14:50051", "fallback.grpc"},
		{"proxy.example:50052", "fallback.grpc_solidity"},
		{"https://user:pass@evil.example/jsonrpc", "fallback.jsonrpc"},
	} {
		logs := &logCapture{}
		n := &Node{o: options{logf: logs.logf}}
		if got := n.fallbackKey(tc.addr, fakeFallbackKey, tc.field); got != "" {
			t.Errorf("fallbackKey(%q) = %q, want withheld", tc.addr, got)
		}
		assertWithheldLog(t, logs.snapshot(), tc.field, tc.addr)
	}

	// No key configured, or no upstream: nothing to withhold, nothing logged.
	logs := &logCapture{}
	n := &Node{o: options{logf: logs.logf}}
	if got := n.fallbackKey("10.10.10.14:50051", "", "fallback.grpc"); got != "" {
		t.Errorf("no key configured: got %q", got)
	}
	if got := n.fallbackKey("", fakeFallbackKey, "fallback.grpc"); got != "" {
		t.Errorf("no upstream: got %q", got)
	}
	if lines := logs.snapshot(); len(lines) != 0 {
		t.Errorf("logged %q, want no log", lines)
	}
}

func assertWithheldLog(t *testing.T, lines []string, field, addr string) {
	t.Helper()
	var matches []string
	for _, line := range lines {
		// The field is followed by ':' in the log line; matching it bare would
		// count fallback.grpc_solidity for fallback.grpc too.
		if strings.Contains(line, field+":") {
			matches = append(matches, line)
		}
		if strings.Contains(line, fakeFallbackKey) {
			t.Fatalf("log line leaks the API key: %q", line)
		}
		if addr != "" && strings.Contains(line, addr) {
			t.Fatalf("log line names the upstream %q: %q", addr, line)
		}
	}
	if len(matches) != 1 {
		t.Fatalf("want exactly one startup line naming %s, got %q in %q", field, matches, lines)
	}
}
