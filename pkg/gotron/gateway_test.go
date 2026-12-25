package gotron

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/kslamph/gotron/internal/follower"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	v1 "github.com/kslamph/gotron/pb/gotron/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func dialGRPC(t *testing.T, addr string) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxUpstreamMessage)),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestGatewayListenersAndInProcess(t *testing.T) {
	ctx := testContext(t)
	cfg := devConfig()
	cfg.RPC = RPCConfig{
		GRPC: "127.0.0.1:0", GRPCSolidity: "127.0.0.1:0",
		HTTP: "127.0.0.1:0", JSONRPC: "127.0.0.1:0",
	}

	// InProcessGRPC before Start is an error, not a panic.
	pre, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pre.InProcessGRPC(); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("in-process before start: %v", err)
	}

	n, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if n.GRPCAddr() != "" || n.HTTPAddr() != "" {
		t.Fatal("bind addresses visible before Start")
	}
	if err := n.Start(ctx); err != nil {
		t.Fatal(err)
	}
	grpcAddr, solidityAddr := n.GRPCAddr(), n.SolidityGRPCAddr()
	httpAddr, jsonrpcAddr := n.HTTPAddr(), n.JSONRPCAddr()
	for name, addr := range map[string]string{
		"grpc": grpcAddr, "solidity": solidityAddr, "http": httpAddr, "jsonrpc": jsonrpcAddr,
	} {
		if addr == "" || strings.HasSuffix(addr, ":0") {
			t.Fatalf("%s addr = %q, want a resolved ephemeral port", name, addr)
		}
	}

	// Block 0: java-tron zero txTrieRoot validates.
	genesis := must(n.NowBlock(ctx))
	if genesis.GetBlockHeader().GetRawData().GetNumber() != 0 {
		t.Fatalf("head = %d, want genesis", genesis.GetBlockHeader().GetRawData().GetNumber())
	}
	if err := follower.ValidateTxTrieRoot(genesis); err != nil {
		t.Fatalf("block 0: %v", err)
	}

	// Main gRPC port: Wallet + WalletSolidity on one connection.
	main := dialGRPC(t, "passthrough:///"+grpcAddr)
	// passthrough keeps the literal host:port; fall back handling is in grpc.
	wallet := api.NewWalletClient(main)
	blk, err := wallet.GetNowBlock(ctx, &api.EmptyMessage{})
	if err != nil {
		t.Fatalf("wallet getnowblock: %v", err)
	}
	if blk.GetBlockHeader().GetRawData().GetNumber() != 0 {
		t.Fatalf("wallet block0 number=%d", blk.GetBlockHeader().GetRawData().GetNumber())
	}
	acct, err := wallet.GetAccount(ctx, &core.Account{Address: aliceKey.Address().Bytes()})
	if err != nil || acct.GetBalance() != 100_000_000_000 {
		t.Fatalf("wallet getaccount balance=%d err=%v", acct.GetBalance(), err)
	}
	solMain := api.NewWalletSolidityClient(main)
	if _, err := solMain.GetNowBlock(ctx, &api.EmptyMessage{}); err != nil {
		t.Fatalf("solidity on main port: %v", err)
	}

	// Dedicated solidity port.
	solConn := dialGRPC(t, "passthrough:///"+solidityAddr)
	solBlk, err := api.NewWalletSolidityClient(solConn).GetNowBlock(ctx, &api.EmptyMessage{})
	if err != nil || solBlk.GetBlockHeader().GetRawData().GetNumber() != 0 {
		t.Fatalf("dedicated solidity: %v, blk=%v", err, solBlk)
	}

	// Streaming + Admin over the main port: mine one block, see it stream.
	streamCtx, cancelStream := context.WithTimeout(context.Background(), 15*time.Second)
	stream := v1.NewStreamServiceClient(main)
	sub, err := stream.SubscribeBlocks(streamCtx, &v1.SubscribeBlocksRequest{StartBlock: 0, IncludeTransactions: true})
	if err != nil {
		t.Fatal(err)
	}
	// StartBlock 0 is live-only: wait until the server has subscribed.
	if _, err := sub.Header(); err != nil {
		t.Fatal(err)
	}
	admin := v1.NewAdminServiceClient(main)
	mineResp, err := admin.Mine(ctx, &v1.MineRequest{Blocks: 1})
	if err != nil || mineResp.GetHeight() != 1 {
		t.Fatalf("admin mine: resp=%v err=%v", mineResp, err)
	}
	sawHeight1 := false
	for !sawHeight1 {
		ev, err := sub.Recv()
		if err != nil {
			t.Fatalf("stream recv: %v (saw block 1: %v)", err, sawHeight1)
		}
		if ev.GetHeight() == 1 {
			sawHeight1 = true
		}
	}
	cancelStream()

	// HTTP REST gateway.
	hc := &http.Client{Timeout: 5 * time.Second}
	resp, err := hc.Get("http://" + httpAddr + "/wallet/getnowblock?visible=true")
	if err != nil {
		t.Fatalf("http getnowblock: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("http status=%d body=%s", resp.StatusCode, body)
	}
	var httpBlk struct {
		BlockHeader struct {
			RawData struct {
				Number int64 `json:"number"`
			} `json:"raw_data"`
		} `json:"block_header"`
	}
	if err := json.Unmarshal(body, &httpBlk); err != nil || httpBlk.BlockHeader.RawData.Number != 1 {
		t.Fatalf("http block number=%d err=%v body=%s", httpBlk.BlockHeader.RawData.Number, err, body)
	}

	// Ethereum JSON-RPC gateway.
	callRPC := func(method string) (string, error) {
		reqBody := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":%q}`, method)
		r, err := hc.Post("http://"+jsonrpcAddr+"/", "application/json", strings.NewReader(reqBody))
		if err != nil {
			return "", err
		}
		defer r.Body.Close()
		b, _ := io.ReadAll(r.Body)
		var out struct {
			Result string `json:"result"`
			Error  *struct {
				Code    int    `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if err := json.Unmarshal(b, &out); err != nil {
			return "", fmt.Errorf("decode %s: %w (%s)", method, err, b)
		}
		if out.Error != nil {
			return "", fmt.Errorf("%s: rpc error %d %s", method, out.Error.Code, out.Error.Message)
		}
		return out.Result, nil
	}
	chainIDHex, err := callRPC("eth_chainId")
	if err != nil {
		t.Fatal(err)
	}
	if want := fmt.Sprintf("0x%x", n.ChainID()); chainIDHex != want {
		t.Fatalf("eth_chainId=%s want %s", chainIDHex, want)
	}
	blockNumHex, err := callRPC("eth_blockNumber")
	if err != nil {
		t.Fatal(err)
	}
	if blockNumHex != "0x1" {
		t.Fatalf("eth_blockNumber=%s want 0x1", blockNumHex)
	}

	// In-process bufconn: same services, no TCP listener involved.
	bufConn, err := n.InProcessGRPC()
	if err != nil {
		t.Fatal(err)
	}
	bufWallet := api.NewWalletClient(bufConn)
	bBlk, err := bufWallet.GetNowBlock(ctx, &api.EmptyMessage{})
	if err != nil || bBlk.GetBlockHeader().GetRawData().GetNumber() != 1 {
		t.Fatalf("bufconn wallet: err=%v blk=%v", err, bBlk)
	}
	if _, err := api.NewWalletSolidityClient(bufConn).GetNowBlock(ctx, &api.EmptyMessage{}); err != nil {
		t.Fatalf("bufconn solidity: %v", err)
	}
	snap, err := v1.NewAdminServiceClient(bufConn).Snapshot(ctx, &v1.SnapshotRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := v1.NewAdminServiceClient(bufConn).Revert(ctx, &v1.RevertRequest{SnapshotId: snap.GetSnapshotId()}); err != nil {
		t.Fatalf("bufconn admin revert: %v", err)
	}
	// A second InProcessGRPC call returns a distinct, working connection.
	bufConn2, err := n.InProcessGRPC()
	if err != nil || bufConn2 == bufConn {
		t.Fatalf("second in-process conn: err=%v same=%v", err, bufConn2 == bufConn)
	}
	if _, err := api.NewWalletClient(bufConn2).GetNowBlock(ctx, &api.EmptyMessage{}); err != nil {
		t.Fatalf("second bufconn: %v", err)
	}

	// Stop releases every port.
	if err := n.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if n.GRPCAddr() != "" || n.SolidityGRPCAddr() != "" || n.HTTPAddr() != "" || n.JSONRPCAddr() != "" {
		t.Fatalf("addrs after stop: %q %q %q %q", n.GRPCAddr(), n.SolidityGRPCAddr(), n.HTTPAddr(), n.JSONRPCAddr())
	}
	for name, addr := range map[string]string{
		"grpc": grpcAddr, "solidity": solidityAddr, "http": httpAddr, "jsonrpc": jsonrpcAddr,
	} {
		c, err := net.DialTimeout("tcp", addr, 2*time.Second)
		if err == nil {
			_ = c.Close()
			t.Fatalf("%s port %s still open after Stop", name, addr)
		}
	}
	if _, err := n.InProcessGRPC(); !errors.Is(err, ErrStopped) {
		t.Fatalf("in-process after stop: %v", err)
	}
}

// P1-1 regression: a TCP client holding an idle SubscribePendingTransactions
// stream (zero traffic) must not stall Node.Stop: the bus closes first, the
// stream ends cleanly, and Stop completes well under its 2s timeout.
func TestStopWithIdleStreamCompletesFast(t *testing.T) {
	cfg := devConfig()
	cfg.RPC = RPCConfig{GRPC: "127.0.0.1:0"}
	n, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Start(testContext(t)); err != nil {
		t.Fatal(err)
	}
	conn := dialGRPC(t, "passthrough:///"+n.GRPCAddr())
	stream := v1.NewStreamServiceClient(conn)
	sub, err := stream.SubscribePendingTransactions(context.Background(), &v1.SubscribePendingTxsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	// Header arrival proves the subscription is registered server-side.
	if _, err := sub.Header(); err != nil {
		t.Fatalf("stream header: %v", err)
	}
	recvErr := make(chan error, 1)
	go func() {
		_, err := sub.Recv()
		recvErr <- err
	}()

	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start := time.Now()
	if err := n.Stop(stopCtx); err != nil {
		t.Fatalf("Stop with idle stream: %v after %s", err, time.Since(start))
	}
	if elapsed := time.Since(start); elapsed >= 500*time.Millisecond {
		t.Fatalf("Stop took %s, want < 500ms", elapsed)
	}
	select {
	case err := <-recvErr:
		if !errors.Is(err, io.EOF) {
			t.Fatalf("stream Recv after Stop = %v, want EOF", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("idle stream did not end after Stop")
	}
}

// P2-13: RPC.DisableAdmin turns off Node.Admin, the gRPC AdminService and
// the evm_*/anvil_* JSON-RPC dev methods.
func TestDisableAdmin(t *testing.T) {
	ctx := testContext(t)
	cfg := devConfig()
	cfg.RPC = RPCConfig{GRPC: "127.0.0.1:0", HTTP: "127.0.0.1:0", JSONRPC: "127.0.0.1:0", DisableAdmin: true}
	n := startNode(t, cfg)
	if adm, ok := n.Admin(); ok || adm != nil {
		t.Fatalf("Admin() = (%v, %v), want (nil, false) when disabled", adm, ok)
	}
	conn, err := n.InProcessGRPC()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := v1.NewAdminServiceClient(conn).Snapshot(ctx, &v1.SnapshotRequest{}); err == nil {
		t.Fatal("AdminService Snapshot accepted while disabled")
	} else if st, _ := status.FromError(err); st.Code() != codes.PermissionDenied {
		t.Fatalf("AdminService Snapshot code=%s err=%v, want PermissionDenied", st.Code(), err)
	}
	// JSON-RPC dev method answers -32601 (ErrAdminDisabled mapping).
	reqBody := `{"jsonrpc":"2.0","id":1,"method":"evm_snapshot"}`
	resp, err := http.Post("http://"+n.JSONRPCAddr()+"/", "application/json", strings.NewReader(reqBody))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var rpcResp struct {
		Error *struct {
			Code int `json:"code"`
		} `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&rpcResp); err != nil {
		t.Fatal(err)
	}
	if rpcResp.Error == nil || rpcResp.Error.Code != -32601 {
		t.Fatalf("evm_snapshot while disabled: %+v, want -32601", rpcResp.Error)
	}
}

// P2-15: HTTP and JSON-RPC servers carry bounded read/write/idle timeouts.
func TestHTTPServerTimeoutsConfigured(t *testing.T) {
	cfg := devConfig()
	cfg.RPC = RPCConfig{HTTP: "127.0.0.1:0", JSONRPC: "127.0.0.1:0"}
	n := startNode(t, cfg)
	for name, srv := range map[string]*http.Server{"http": n.gw.httpServer, "jsonrpc": n.gw.jsonrpcServer} {
		if srv == nil {
			t.Fatalf("%s server nil", name)
		}
		if srv.ReadHeaderTimeout != 15*time.Second || srv.ReadTimeout != 30*time.Second || srv.WriteTimeout != 60*time.Second || srv.IdleTimeout != 120*time.Second {
			t.Fatalf("%s timeouts header=%s read=%s write=%s idle=%s", name, srv.ReadHeaderTimeout, srv.ReadTimeout, srv.WriteTimeout, srv.IdleTimeout)
		}
	}
}

// Embedded defaults open no sockets; server defaults fill the standard
// loopback ports.
func TestDefaultConfigRPCPorts(t *testing.T) {
	for _, mode := range []Mode{ModeDevNet, ModeFork, ModeFollower} {
		if c := DefaultConfig(mode); c.RPC != (RPCConfig{}) {
			t.Fatalf("%s DefaultConfig RPC=%+v, want empty", mode, c.RPC)
		}
		s := DefaultServerConfig(mode)
		if s.RPC.GRPC != "127.0.0.1:50051" || s.RPC.GRPCSolidity != "127.0.0.1:50052" ||
			s.RPC.HTTP != "127.0.0.1:8090" || s.RPC.JSONRPC != "127.0.0.1:8545" {
			t.Fatalf("%s DefaultServerConfig RPC=%+v", mode, s.RPC)
		}
	}
}

// A node with no RPC addresses serves only in-process.
func TestInProcessOnlyNode(t *testing.T) {
	ctx := testContext(t)
	cfg := devConfig() // RPC empty by DefaultConfig construction
	n := startNode(t, cfg)
	if n.GRPCAddr() != "" || n.SolidityGRPCAddr() != "" || n.HTTPAddr() != "" || n.JSONRPCAddr() != "" {
		t.Fatal("disabled gateways report addresses")
	}
	conn, err := n.InProcessGRPC()
	if err != nil {
		t.Fatal(err)
	}
	blk, err := api.NewWalletClient(conn).GetNowBlock(ctx, &api.EmptyMessage{})
	if err != nil || blk.GetBlockHeader().GetRawData().GetNumber() != 0 {
		t.Fatalf("in-process only: err=%v blk=%v", err, blk)
	}
}

// If a later listener fails to bind, Start fails and the already-bound
// listeners are released.
func TestGatewayBindFailureCleansUp(t *testing.T) {
	dummy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer dummy.Close()
	cfg := devConfig()
	cfg.RPC = RPCConfig{GRPC: "127.0.0.1:0", HTTP: dummy.Addr().String()}
	n, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Start(testContext(t)); err == nil || !strings.Contains(err.Error(), "listen http") {
		t.Fatalf("start err=%v, want http bind failure", err)
	}
	if n.GRPCAddr() != "" {
		t.Fatalf("grpc addr %q after failed start", n.GRPCAddr())
	}
}
