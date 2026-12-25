package gotron

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kslamph/gotron/pb/api"
	v1 "github.com/kslamph/gotron/pb/gotron/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func limitedNode(t *testing.T, l LimitsConfig) *Node {
	t.Helper()
	cfg := devConfig()
	cfg.RPC = RPCConfig{GRPC: "127.0.0.1:0", GRPCSolidity: "127.0.0.1:0", HTTP: "127.0.0.1:0", JSONRPC: "127.0.0.1:0", Limits: l}
	return startNode(t, cfg)
}

func dialNode(t *testing.T, addr string) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// subscribe opens a block subscription and waits until the server accepted
// or refused it.
func subscribe(ctx context.Context, conn *grpc.ClientConn) (grpc.ServerStreamingClient[v1.BlockStreamEvent], error) {
	s, err := v1.NewStreamServiceClient(conn).SubscribeBlocks(ctx, &v1.SubscribeBlocksRequest{})
	if err != nil {
		return nil, err
	}
	md, err := s.Header()
	if err == nil && md == nil { // ended without headers: the status is in Recv
		_, err = s.Recv()
	}
	return s, err
}

// post sends one request from the loopback address from.
func post(t *testing.T, from, url, body string) (*http.Response, string) {
	t.Helper()
	d := &net.Dialer{LocalAddr: &net.TCPAddr{IP: net.ParseIP(from)}}
	c := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{DisableKeepAlives: true, DialContext: d.DialContext}}
	resp, err := c.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp, string(b)
}

const blockNumberCall = `{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber"}`

func TestLimitsConfig(t *testing.T) {
	load := func(yaml string) (Config, error) {
		path := filepath.Join(t.TempDir(), "gotron.yaml")
		if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
			t.Fatal(err)
		}
		return LoadConfigFile(path)
	}
	c, err := load("rpc:\n  limits:\n    max_streams: 7\n    requests_per_second: 9\n")
	if err != nil {
		t.Fatal(err)
	}
	got := c.RPC.Limits.withDefaults()
	want := LimitsConfig{MaxStreams: 7, MaxStreamsPerConn: 128, MaxConnections: 1024, RequestsPerSecond: 9, Burst: 9, MaxConcurrentRequests: 1024}
	if got != want {
		t.Fatalf("limits=%+v, want %+v", got, want)
	}
	if d := (LimitsConfig{}).withDefaults(); d.MaxStreams != 256 || d.RequestsPerSecond != 0 || d.Burst != 0 {
		t.Fatalf("defaults=%+v", d)
	}
	if newLimits(LimitsConfig{}).rate != nil {
		t.Fatal("rate limited by default")
	}
	for _, key := range []string{"max_streams", "max_streams_per_conn", "max_connections", "requests_per_second", "burst", "max_concurrent_requests"} {
		for _, mode := range []string{"devnet", "follower"} {
			if _, err := load(fmt.Sprintf("mode: %s\nrpc:\n  limits:\n    %s: -1\n", mode, key)); err == nil || !strings.Contains(err.Error(), "rpc.limits."+key) {
				t.Fatalf("%s %s=-1: err=%v", mode, key, err)
			}
		}
	}
	if _, err := load("rpc:\n  limits:\n    max_streams_per_conn: 4294967296\n"); err == nil {
		t.Fatal("oversized max_streams_per_conn accepted")
	}
	if _, err := load("rpc:\n  limits:\n    max_stream: 1\n"); err == nil {
		t.Fatal("unknown key accepted")
	}
}

func TestIPRate(t *testing.T) {
	now := time.Unix(0, 0)
	r := newIPRate(2, 4, 3)
	r.now = func() time.Time { return now }
	a, b := netip.MustParseAddr("10.0.0.1"), netip.MustParseAddr("10.0.0.2")
	take := func(addr netip.Addr, paid, cost int, want bool, wantRetry time.Duration) {
		t.Helper()
		if ok, retry := r.take(addr, paid, cost); ok != want || retry != wantRetry {
			t.Fatalf("take(%s,%d,%d)=(%v,%s), want (%v,%s)", addr, paid, cost, ok, retry, want, wantRetry)
		}
	}
	take(a, 0, 4, true, 0)
	take(a, 0, 1, false, 500*time.Millisecond)
	take(b, 0, 1, true, 0) // separate bucket
	now = now.Add(500 * time.Millisecond)
	take(a, 0, 1, true, 0)

	// A batch above the burst needs a full bucket and leaves a debt.
	now = now.Add(time.Hour)
	take(a, 0, 1, true, 0)
	take(a, 1, 9, true, 0) // 10 entries
	take(a, 0, 1, false, 3500*time.Millisecond)
	// Refused after the first token: the wait covers the whole batch.
	now = now.Add(4 * time.Second) // 2 tokens
	take(a, 0, 1, true, 0)
	take(a, 1, 9, false, 1500*time.Millisecond)

	// The table is bounded, and refilled entries are dropped.
	for i := range 100 {
		take(netip.AddrFrom4([4]byte{10, 1, 0, byte(i)}), 0, 4, true, 0)
		if len(r.clients) > 3 || r.order.Len() != len(r.clients) {
			t.Fatalf("table %d/%d entries, cap 3", len(r.clients), r.order.Len())
		}
	}
	now = now.Add(time.Hour)
	take(a, 0, 1, true, 0)
	take(a, 0, 1, true, 0)
	if len(r.clients) != 1 {
		t.Fatalf("idle entries left: %d", len(r.clients))
	}
}

func TestBatchLenKeepsBody(t *testing.T) {
	broken := errors.New("broken")
	for name, tc := range map[string]struct {
		body io.Reader
		n    int
		err  error
	}{
		"batch":      {strings.NewReader(` [1,2,3]`), 3, nil},
		"single":     {strings.NewReader(`{}`), 1, nil},
		"over cap":   {strings.NewReader("[" + strings.Repeat("1,", jsonrpcMaxBatch) + "1]"), 1, nil},
		"over size":  {strings.NewReader("[" + strings.Repeat(" ", jsonrpcMaxBody+10) + "1]"), 1, nil},
		"read error": {io.MultiReader(strings.NewReader("[1,2]"), errReader{broken}), 1, broken},
	} {
		var orig strings.Builder
		r := httptest.NewRequest(http.MethodPost, "/", io.TeeReader(tc.body, &orig))
		if n := batchLen(r); n != tc.n {
			t.Fatalf("%s: n=%d, want %d", name, n, tc.n)
		}
		got, err := io.ReadAll(r.Body)
		if !errors.Is(err, tc.err) || string(got) != orig.String() {
			t.Fatalf("%s: read %d of %d bytes, err=%v", name, len(got), orig.Len(), err)
		}
	}
}

func TestRequestRate(t *testing.T) {
	ctx := testContext(t)
	n := limitedNode(t, LimitsConfig{RequestsPerSecond: 1, Burst: 5})
	// Freeze the clock so that a slow run refills nothing.
	rate, start := n.gw.limits.rate, time.Now()
	rate.mu.Lock()
	rate.now = func() time.Time { return start }
	rate.mu.Unlock()
	rpcURL := "http://" + n.JSONRPCAddr() + "/"
	httpURL := "http://" + n.HTTPAddr() + "/wallet/getnowblock"

	batch := "[" + strings.Repeat(blockNumberCall+",", 4) + blockNumberCall + "]"
	if resp, body := post(t, "127.0.0.1", rpcURL, batch); resp.StatusCode != 200 || strings.Count(body, `"result"`) != 5 {
		t.Fatalf("batch: %d %s", resp.StatusCode, body)
	}
	// The batch used the whole burst, over every protocol.
	for url, want := range map[string]string{
		rpcURL:  `{"error":{"code":-32005,"message":"request rate limit exceeded"},"id":null,"jsonrpc":"2.0"}`,
		httpURL: `{"Error":"request rate limit exceeded"}`,
	} {
		resp, body := post(t, "127.0.0.1", url, blockNumberCall)
		if resp.StatusCode != 429 || resp.Header.Get("Retry-After") != "1" || strings.TrimSpace(body) != want {
			t.Fatalf("%s: %d retry=%q %s", url, resp.StatusCode, resp.Header.Get("Retry-After"), body)
		}
	}
	for _, addr := range []string{n.GRPCAddr(), n.SolidityGRPCAddr()} {
		_, err := api.NewWalletSolidityClient(dialNode(t, addr)).GetNowBlock(ctx, &api.EmptyMessage{})
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("grpc %s: err=%v", addr, err)
		}
	}
	// Another client IP, streams and in-process use are unaffected.
	if resp, body := post(t, "127.0.0.2", httpURL, ""); resp.StatusCode != 200 {
		t.Fatalf("second ip: %d %s", resp.StatusCode, body)
	}
	if _, err := subscribe(ctx, dialNode(t, n.GRPCAddr())); err != nil {
		t.Fatalf("stream: %v", err)
	}
	inProc, err := n.InProcessGRPC()
	if err != nil {
		t.Fatal(err)
	}
	for range 10 {
		if _, err := api.NewWalletClient(inProc).GetNowBlock(ctx, &api.EmptyMessage{}); err != nil {
			t.Fatalf("in-process: %v", err)
		}
	}
}

func TestMaxConcurrentRequests(t *testing.T) {
	ctx := testContext(t)
	n := limitedNode(t, LimitsConfig{MaxConcurrentRequests: 1})
	used := func() int64 { return n.gw.limits.requests.used.Load() }
	wallet := api.NewWalletClient(dialNode(t, n.GRPCAddr()))

	// A request whose body never arrives holds the only slot.
	held, err := net.Dial("tcp", n.JSONRPCAddr())
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	fmt.Fprintf(held, "POST / HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{")
	eventually(t, "the slot to be taken", func() bool { return used() == 1 })

	for _, url := range []string{"http://" + n.JSONRPCAddr() + "/", "http://" + n.HTTPAddr() + "/wallet/getnowblock"} {
		resp, body := post(t, "127.0.0.1", url, blockNumberCall)
		if resp.StatusCode != 429 || resp.Header.Get("Retry-After") != "1" || !strings.Contains(body, msgBusy) {
			t.Fatalf("%s: %d %s", url, resp.StatusCode, body)
		}
	}
	if _, err := wallet.GetNowBlock(ctx, &api.EmptyMessage{}); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("unary: err=%v", err)
	}
	// Streams do not use request slots.
	if _, err := subscribe(ctx, dialNode(t, n.GRPCAddr())); err != nil {
		t.Fatalf("stream: %v", err)
	}

	_ = held.Close()
	eventually(t, "release on disconnect", func() bool { return used() == 0 })
	if _, err := wallet.GetNowBlock(ctx, &api.EmptyMessage{}); err != nil {
		t.Fatalf("after release: %v", err)
	}
}

func TestMaxStreams(t *testing.T) {
	ctx := testContext(t)
	n := limitedNode(t, LimitsConfig{MaxStreams: 2})
	used := func() int64 { return n.gw.limits.streams.used.Load() }
	a, b := dialNode(t, n.GRPCAddr()), dialNode(t, n.GRPCAddr())

	first, cancel := context.WithCancel(ctx)
	defer cancel()
	if _, err := subscribe(first, a); err != nil {
		t.Fatal(err)
	}
	if _, err := subscribe(ctx, b); err != nil {
		t.Fatal(err)
	}
	if _, err := subscribe(ctx, b); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("third stream: err=%v", err)
	}
	if _, err := api.NewWalletClient(a).GetNowBlock(ctx, &api.EmptyMessage{}); err != nil {
		t.Fatalf("unary with streams full: %v", err)
	}
	cancel() // client goes away
	eventually(t, "release on cancel", func() bool { return used() == 1 })
	if _, err := subscribe(ctx, a); err != nil {
		t.Fatalf("after release: %v", err)
	}
	_ = b.Close() // connection drops
	eventually(t, "release on disconnect", func() bool { return used() == 1 })

	// Stop ends the open streams.
	s, err := subscribe(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	lim := n.gw.limits
	stopCtx, stopCancel := context.WithTimeout(ctx, 3*time.Second)
	defer stopCancel()
	if err := n.Stop(stopCtx); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if _, err := s.Recv(); err == nil {
		t.Fatal("stream alive after Stop")
	}
	eventually(t, "release on stop", func() bool { return lim.streams.used.Load() == 0 })
}

func TestMaxStreamsPerConn(t *testing.T) {
	ctx := testContext(t)
	n := limitedNode(t, LimitsConfig{MaxStreamsPerConn: 1})
	conn := dialNode(t, n.GRPCAddr())
	// The unary call makes sure the client has the server's settings.
	if _, err := api.NewWalletClient(conn).GetNowBlock(ctx, &api.EmptyMessage{}); err != nil {
		t.Fatal(err)
	}
	if _, err := subscribe(ctx, conn); err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	if _, err := subscribe(short, conn); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("second stream on the connection: err=%v", err)
	}
	if _, err := subscribe(ctx, dialNode(t, n.GRPCAddr())); err != nil {
		t.Fatalf("other connection: %v", err)
	}
}

func TestMaxConnections(t *testing.T) {
	n := limitedNode(t, LimitsConfig{MaxConnections: 1})
	// get sends a request on c and reports whether it was answered.
	get := func(c net.Conn) bool {
		_ = c.SetDeadline(time.Now().Add(5 * time.Second))
		fmt.Fprintf(c, "GET /wallet/getnowblock HTTP/1.1\r\nHost: x\r\n\r\n")
		resp, err := http.ReadResponse(bufio.NewReader(c), nil)
		if err != nil {
			return false
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.StatusCode == 200
	}
	dial := func(addr string) net.Conn {
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	first := dial(n.HTTPAddr())
	if !get(first) {
		t.Fatal("first connection refused")
	}
	if get(dial(n.HTTPAddr())) {
		t.Fatal("connection over the cap served")
	}
	// The cap is per listener.
	if resp, body := post(t, "127.0.0.1", "http://"+n.JSONRPCAddr()+"/", blockNumberCall); resp.StatusCode != 200 {
		t.Fatalf("other listener: %d %s", resp.StatusCode, body)
	}
	_ = first.Close()
	eventually(t, "a free connection", func() bool { return get(dial(n.HTTPAddr())) })
}

func TestLimitsReleaseOnPanic(t *testing.T) {
	l := newLimits(LimitsConfig{})
	panics := func(f func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Fatal("no panic")
			}
		}()
		f()
	}
	panics(func() {
		_, _ = l.unaryInterceptor(context.Background(), nil, nil, func(context.Context, any) (any, error) { panic("x") })
	})
	panics(func() {
		_ = l.streamInterceptor(nil, nil, nil, func(any, grpc.ServerStream) error { panic("x") })
	})
	boom := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("x") })
	for _, h := range []http.Handler{l.httpHandler(boom), l.jsonrpcHandler(boom)} {
		panics(func() { h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", nil)) })
	}
	if r, s := l.requests.used.Load(), l.streams.used.Load(); r != 0 || s != 0 {
		t.Fatalf("slots held after panic: requests=%d streams=%d", r, s)
	}
}
