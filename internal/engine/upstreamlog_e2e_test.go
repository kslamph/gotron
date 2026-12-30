package engine

import (
	"context"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// hungWalletServer hangs on every call but genesis, as a stuck upstream does.
type hungWalletServer struct {
	api.UnimplementedWalletServer
}

func (hungWalletServer) GetBlockByNum(ctx context.Context, req *api.NumberMessage) (*core.Block, error) {
	if req.GetNum() == 0 {
		return genesisBlock, nil
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func (hungWalletServer) GetAccount(ctx context.Context, _ *core.Account) (*core.Account, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// proxyWalletServer is the front server: it forwards the caller's request,
// with its deadline, to the fallback backend and its hung upstream.
type proxyWalletServer struct {
	api.UnimplementedWalletServer
	node *FallbackBackend
}

func (s proxyWalletServer) GetAccount(ctx context.Context, req *core.Account) (*core.Account, error) {
	var addr tron.Address
	copy(addr[:], req.GetAddress())
	return s.node.GetAccount(ctx, addr, false)
}

func serveWallet(t *testing.T, srv api.WalletServer) *grpc.ClientConn {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	s := grpc.NewServer()
	api.RegisterWalletServer(s, srv)
	go func() { _ = s.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(); s.Stop() })
	return conn
}

func suppressedReported(line string) int {
	const suffix = " since the last report)"
	if !strings.HasSuffix(line, suffix) {
		return 0
	}
	s := strings.TrimSuffix(line, suffix)
	i := strings.LastIndex(s, " (")
	if i < 0 {
		return 0
	}
	n, err := strconv.Atoi(s[i+2:])
	if err != nil {
		return 0
	}
	return n
}

// TestUpstreamLogDeadlineRaceEndToEnd drives real gRPC calls with a short
// deadline through a proxying server into a hung upstream. On a server
// request, the context deadline and the transport's stream-close timer race
// to cancel the handler context, and the client's own timeout reset can
// arrive first; either may look like Canceled rather than DeadlineExceeded.
// Every expiry must still be accounted for exactly once: logged, or counted
// in the throttle's suppressed count (reported by a later line).
func TestUpstreamLogDeadlineRaceEndToEnd(t *testing.T) {
	logs := &logCapture{}
	upstream := serveWallet(t, hungWalletServer{})
	node := WithUpstreams(followed{newLocal(t, errUnrouted), genesisID(t)},
		Upstreams{Full: upstream, Logf: logs.logf})
	t.Cleanup(node.Close)
	front := api.NewWalletClient(serveWallet(t, proxyWalletServer{node: node}))

	const attempts = 20
	const callTimeout = 50 * time.Millisecond
	addr := tron.Address{0: 0x41}
	for i := range attempts {
		ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
		_, err := front.GetAccount(ctx, &core.Account{Address: addr.Bytes()})
		cancel()
		if err == nil {
			t.Fatalf("call %d succeeded against a hung upstream", i)
		}
		if code := status.Code(err); code != codes.DeadlineExceeded && code != codes.Canceled {
			t.Fatalf("call %d: %v (%s)", i, err, code)
		}
	}

	// The client returns at its deadline, but the front handler may not have
	// logged its failure yet, so wait until every expiry is accounted for.
	var lines []string
	logged, flushed := 0, 0
	accounted := 0
	deadline := time.Now().Add(5 * time.Second)
	for {
		for _, line := range logs.take() {
			lines = append(lines, line)
			logged++
			flushed += suppressedReported(line)
			if !strings.Contains(line, "Wallet/GetAccount failed: DeadlineExceeded after ") {
				t.Fatalf("logged %q, want a DeadlineExceeded failure", line)
			}
		}
		node.log.mu.Lock()
		suppressed := 0
		if m := node.log.methods["Wallet/GetAccount"]; m != nil {
			suppressed = m.suppressed
		}
		node.log.mu.Unlock()
		accounted = logged + flushed + suppressed
		if accounted >= attempts {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("accounted %d of %d expiries (logged %d, suppressed %d, flushed %d): %q",
				accounted, attempts, logged, suppressed, flushed, lines)
		}
		time.Sleep(time.Millisecond)
	}
	if accounted != attempts {
		t.Fatalf("accounted %d of %d expiries: %q", accounted, attempts, lines)
	}

	// The logged failure carries the hung call's elapsed time, about the
	// client's deadline.
	i := strings.LastIndex(lines[0], " after ")
	elapsed, err := time.ParseDuration(strings.TrimSpace(lines[0][i+len(" after "):]))
	if err != nil {
		t.Fatalf("parse elapsed from %q: %v", lines[0], err)
	}
	// Deliberately loose (a tenth of the deadline): start is taken after
	// client-to-server transit and handler scheduling, which can only shave
	// the deadline, while a regression measuring from the failure would
	// report about 0s and still fail this.
	if elapsed < callTimeout/10 {
		t.Fatalf("elapsed %s in %q, want at least %s", elapsed, lines[0], callTimeout/10)
	}
}
