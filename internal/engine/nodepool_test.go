package engine

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/follower"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var errThrottled = status.Error(codes.Unavailable,
	"unexpected HTTP status code received from server: 503 (Service Unavailable)")

// poolFake is a node with a latency and, like nginx's limit_req without a
// burst, a minimum gap between the calls it accepts.
type poolFake struct {
	mu        sync.Mutex
	latency   time.Duration
	gap       time.Duration
	lag       int64
	otherNet  bool
	err       error // for every call
	userErr   error // for GetAccount
	hang      bool
	noReceipt bool
	noInfo    bool // refuses GetNodeInfo, like PublicNode

	last      time.Time
	throttled int
	calls     map[string]int
}

func poolGenesis(t testing.TB, otherNet bool) (*core.Block, tron.BlockID) {
	t.Helper()
	b := &core.Block{BlockHeader: &core.BlockHeader{RawData: &core.BlockHeaderRaw{Timestamp: 1}}}
	if otherNet {
		b.BlockHeader.RawData.Timestamp = 2
	}
	id, err := follower.ComputeBlockID(b)
	if err != nil {
		t.Fatal(err)
	}
	return b, id
}

func (f *poolFake) set(change func(*poolFake)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change(f)
}

func (f *poolFake) count(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[method]
}

func (f *poolFake) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, errors.New("unused")
}

func (f *poolFake) Invoke(ctx context.Context, method string, _, reply any, _ ...grpc.CallOption) error {
	f.mu.Lock()
	if f.calls == nil {
		f.calls = map[string]int{}
	}
	f.calls[method]++
	now := time.Now()
	latency, hang, err := f.latency, f.hang, f.err
	if err == nil && now.Sub(f.last) < f.gap {
		f.throttled++
		err = errThrottled
	} else {
		f.last = now
	}
	if err == nil && method == api.Wallet_GetAccount_FullMethodName {
		err = f.userErr
	}
	if err == nil && f.noInfo && method == api.Wallet_GetNodeInfo_FullMethodName {
		err = status.Error(codes.Unknown, "Method "+method+" is not allowed. To remove restrictions, order a node")
	}
	lag, otherNet, noReceipt := f.lag, f.otherNet, f.noReceipt
	f.mu.Unlock()
	if hang {
		<-ctx.Done()
		return status.FromContextError(ctx.Err()).Err()
	}
	select {
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	case <-time.After(latency):
	}
	if err != nil {
		return err
	}
	switch r := reply.(type) {
	case *core.Block:
		b := &core.Block{BlockHeader: &core.BlockHeader{RawData: &core.BlockHeaderRaw{Timestamp: 1}}}
		if otherNet {
			b.BlockHeader.RawData.Timestamp = 2
		}
		proto.Merge(r, b)
	case *api.BlockExtention:
		r.BlockHeader = &core.BlockHeader{RawData: &core.BlockHeaderRaw{Number: time.Now().Unix()/3 - lag}}
	case *core.NodeInfo:
		r.Block = fmt.Sprintf("Num:%d,ID:00", time.Now().Unix()/3-lag)
	case *core.Account:
		r.Balance = 7
	case *core.TransactionInfo:
		if !noReceipt {
			r.Id = []byte{1}
		}
	}
	return nil
}

func startPool(t *testing.T, fakes ...*poolFake) *NodePool {
	t.Helper()
	_, id := poolGenesis(t, false)
	cfg := NodePoolConfig{Genesis: id, Logf: t.Logf}
	for _, f := range fakes {
		cfg.Nodes = append(cfg.Nodes, f)
	}
	p := NewNodePool(cfg)
	t.Cleanup(func() { _ = p.Close() })
	return p
}

func getAccount(ctx context.Context, p *NodePool) error {
	a, err := api.NewWalletClient(p).GetAccount(ctx, &core.Account{})
	if err == nil && a.GetBalance() != 7 {
		return fmt.Errorf("balance %d", a.GetBalance())
	}
	return err
}

const accountMethod = api.Wallet_GetAccount_FullMethodName

func TestNodePoolPrefersNearAndNeverThrottles(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limit := time.Second / 3
		near := &poolFake{latency: 3 * time.Millisecond, gap: limit}
		near2 := &poolFake{latency: 4 * time.Millisecond, gap: limit}
		far := &poolFake{latency: 900 * time.Millisecond, gap: limit}
		p := startPool(t, far, near, near2)
		time.Sleep(5 * time.Second)
		// 4 calls a second: within the near nodes' limit together.
		for range 80 {
			if err := getAccount(t.Context(), p); err != nil {
				t.Fatal(err)
			}
			time.Sleep(250 * time.Millisecond)
		}
		if n := far.count(accountMethod); n != 0 {
			t.Errorf("far node served %d calls", n)
		}
		// A burst overflows to the far node instead of queueing for long.
		var wg sync.WaitGroup
		start := time.Now()
		for range 12 {
			wg.Go(func() {
				if err := getAccount(t.Context(), p); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		if d := time.Since(start); d > 2500*time.Millisecond {
			t.Errorf("burst took %s", d)
		}
		if far.count(accountMethod) == 0 {
			t.Error("far node took no overflow")
		}
		for i, f := range []*poolFake{far, near, near2} {
			if f.throttled != 0 {
				t.Errorf("node %d throttled %d calls", i, f.throttled)
			}
		}
	})
}

func TestNodePoolBacksOffWhenThrottled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Half the assumed rate, as when another client shares the address.
		slow := &poolFake{latency: time.Millisecond, gap: 690 * time.Millisecond}
		p := startPool(t, slow)
		time.Sleep(5 * time.Second)
		for range 60 {
			if err := getAccount(t.Context(), p); err != nil {
				t.Fatal(err)
			}
		}
		if slow.throttled == 0 || slow.throttled > 20 {
			t.Errorf("throttled %d times in 60 calls", slow.throttled)
		}
		if p.nodes[0].paused {
			t.Error("a throttling node was paused")
		}
	})
}

func TestNodePoolFailoverPauseAndRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		near, far := &poolFake{latency: time.Millisecond}, &poolFake{latency: 200 * time.Millisecond}
		p := startPool(t, near, far)
		time.Sleep(5 * time.Second)
		near.set(func(f *poolFake) { f.err = status.Error(codes.Unavailable, "connection refused") })
		for range 10 {
			if err := getAccount(t.Context(), p); err != nil {
				t.Fatal(err)
			}
			time.Sleep(400 * time.Millisecond)
		}
		if n := near.count(accountMethod); n != failuresToPause {
			t.Errorf("failing node got %d calls, want %d", n, failuresToPause)
		}
		near.set(func(f *poolFake) { f.err = nil })
		time.Sleep(15 * time.Second)
		before := near.count(accountMethod)
		if err := getAccount(t.Context(), p); err != nil {
			t.Fatal(err)
		}
		if near.count(accountMethod) != before+1 {
			t.Error("recovered node is not used")
		}
	})
}

func TestNodePoolHedgesHungNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		near, far := &poolFake{latency: time.Millisecond}, &poolFake{latency: 200 * time.Millisecond}
		p := startPool(t, near, far)
		time.Sleep(5 * time.Second)
		near.set(func(f *poolFake) { f.hang = true })
		start := time.Now()
		if err := getAccount(t.Context(), p); err != nil {
			t.Fatal(err)
		}
		if d := time.Since(start); d > 500*time.Millisecond {
			t.Errorf("took %s", d)
		}
	})
}

// A request every node rejects must not take nodes out of use.
func TestNodePoolBadRequestsDoNotPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bad := status.Error(codes.Internal, "bad request")
		a, b := &poolFake{userErr: bad}, &poolFake{userErr: bad}
		p := startPool(t, a, b)
		time.Sleep(5 * time.Second)
		for range 10 {
			if err := getAccount(t.Context(), p); status.Code(err) != codes.Internal {
				t.Fatal(err)
			}
		}
		if p.nodes[0].paused || p.nodes[1].paused {
			t.Error("a node was paused")
		}
	})
}

func TestNodePoolSkipsLaggingAndForeignNodes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lagging := &poolFake{latency: time.Millisecond, lag: 10}
		lagging2 := &poolFake{latency: time.Millisecond, lag: 10, noInfo: true}
		foreign := &poolFake{latency: time.Millisecond, otherNet: true}
		liar := &poolFake{latency: 300 * time.Millisecond, lag: -100000}
		good := &poolFake{latency: 50 * time.Millisecond}
		good2 := &poolFake{latency: 60 * time.Millisecond, lag: 1}
		p := startPool(t, lagging, lagging2, foreign, liar, good, good2)
		time.Sleep(5 * time.Second)
		for range 20 {
			if err := getAccount(t.Context(), p); err != nil {
				t.Fatal(err)
			}
			time.Sleep(200 * time.Millisecond)
		}
		if lagging.count(accountMethod)+lagging2.count(accountMethod)+foreign.count(accountMethod) != 0 {
			t.Error("a lagging or foreign node was used")
		}
		if good.count(accountMethod) == 0 || good2.count(accountMethod) == 0 {
			t.Error("the good nodes were not both used")
		}
	})
}

func TestNodePoolChecksEmptyReplies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		near := &poolFake{latency: time.Millisecond, noReceipt: true}
		far := &poolFake{latency: 100 * time.Millisecond}
		p := startPool(t, near, far)
		time.Sleep(5 * time.Second)
		get := func() *core.TransactionInfo {
			r, err := api.NewWalletClient(p).GetTransactionInfoById(t.Context(), &api.BytesMessage{})
			if err != nil {
				t.Fatal(err)
			}
			return r
		}
		if len(get().GetId()) == 0 {
			t.Error("believed the first empty reply")
		}
		// An empty reply stands if nobody contradicts it.
		far.set(func(f *poolFake) { f.err = status.Error(codes.Unavailable, "down") })
		time.Sleep(time.Second)
		if len(get().GetId()) != 0 {
			t.Error("receipt from nowhere")
		}
	})
}

func TestNodePoolUnavailable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		down := &poolFake{err: status.Error(codes.Unavailable, "down")}
		p := startPool(t, down)
		if err := getAccount(t.Context(), p); status.Code(err) != codes.Unavailable {
			t.Fatalf("all down: %v", err)
		}
		// Even after a long outage, recovery is noticed quickly.
		time.Sleep(20 * time.Minute)
		down.set(func(f *poolFake) { f.err = nil })
		time.Sleep(8 * time.Second)
		if err := getAccount(t.Context(), p); err != nil {
			t.Fatalf("after recovery: %v", err)
		}

		foreign := startPool(t, &poolFake{otherNet: true})
		if err := getAccount(t.Context(), foreign); !errors.Is(err, ErrChainMismatch) || !errors.Is(err, backend.ErrUpstream) {
			t.Fatalf("wrong chain: %v", err)
		}

		// A call that cannot get a slot before its deadline fails at once.
		busy := startPool(t, &poolFake{})
		time.Sleep(5 * time.Second)
		if err := getAccount(t.Context(), busy); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		start := time.Now()
		if err := getAccount(ctx, busy); status.Code(err) != codes.ResourceExhausted || time.Since(start) != 0 {
			t.Fatalf("busy: %v after %s", err, time.Since(start))
		}
	})
}

// classify relies on gRPC's wording for an nginx reply; check the real one.
func TestNodePoolClassifiesNginxReplies(t *testing.T) {
	for code, want := range map[int]callKind{503: callThrottled, 429: callThrottled, 502: callNodeFailed} {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		protocols := new(http.Protocols)
		protocols.SetUnencryptedHTTP2(true)
		srv := &http.Server{Protocols: protocols, Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/html")
			w.WriteHeader(code)
			_, _ = w.Write([]byte("<html>busy</html>"))
		})}
		go func() { _ = srv.Serve(lis) }()
		conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		_, err = api.NewWalletClient(conn).GetAccount(t.Context(), &core.Account{})
		if got := classify(err); got != want {
			t.Errorf("HTTP %d: kind %d, want %d (%v)", code, got, want, err)
		}
		_ = conn.Close()
		_ = srv.Close()
	}
}

// Another client behind the same address can use up every node's limit at
// once. The call must wait for a slot rather than fail on the quick refusals.
func TestNodePoolOutlastsThrottlingByAll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var fakes []*poolFake
		for i := range 4 {
			fakes = append(fakes, &poolFake{latency: time.Duration(i+1) * time.Millisecond})
		}
		// A node that is never usable must not get in the way.
		p := startPool(t, append(fakes, &poolFake{otherNet: true})...)
		time.Sleep(5 * time.Second)
		for _, f := range fakes {
			f.set(func(f *poolFake) { f.err = errThrottled })
		}
		time.AfterFunc(300*time.Millisecond, func() {
			for _, f := range fakes {
				f.set(func(f *poolFake) { f.err = nil })
			}
		})
		start := time.Now()
		if err := getAccount(t.Context(), p); err != nil {
			t.Fatalf("after %s: %v", time.Since(start), err)
		}
		if d := time.Since(start); d > time.Second {
			t.Errorf("took %s", d)
		}

		// Endless throttling still ends the call.
		for _, f := range fakes {
			f.set(func(f *poolFake) { f.err = errThrottled })
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if err := getAccount(ctx, p); err == nil {
			t.Error("success while throttled")
		}
	})
}
