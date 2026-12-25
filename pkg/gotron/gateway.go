package gotron

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/kslamph/gotron/internal/gateway/ethjsonrpc"
	"github.com/kslamph/gotron/internal/gateway/streamgrpc"
	"github.com/kslamph/gotron/internal/gateway/trngrpc"
	"github.com/kslamph/gotron/internal/gateway/trnhttp"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/test/bufconn"
)

// gateways holds the protocol listeners a Node opens for Config.RPC plus
// the lazily created in-process (bufconn) gRPC server. All fields are
// guarded by mu; stop runs exactly once.
type gateways struct {
	mu     sync.Mutex
	closed bool

	grpcServer     *grpc.Server
	grpcAddr       string
	solidityServer *grpc.Server
	solidityAddr   string
	httpServer     *http.Server
	httpAddr       string
	jsonrpcServer  *http.Server
	jsonrpcAddr    string

	inProcServer *grpc.Server
	inProcLis    *bufconn.Listener
	inProcConns  map[*grpc.ClientConn]struct{}

	// limits is shared by the network listeners; set once by startGateways.
	limits *limits

	stopOnce sync.Once
	stopErr  error
}

func newGateways() *gateways { return &gateways{} }

// startGateways binds the Config.RPC listeners that are set, serving the
// node's Backend over TRON gRPC, Solidity gRPC, HTTP REST and Ethereum
// JSON-RPC. It registers the shutdown hook first, so a bind failure midway
// tears down whatever was already bound (Start's error path runs it). The
// caller holds the lifecycle lock.
func (n *Node) startGateways(be Backend) error {
	gw := n.gw
	n.serviceStops = append(n.serviceStops, gw.stop)

	rpc := n.cfg.RPC
	lim := newLimits(rpc.Limits)
	gw.limits = lim
	opts := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(maxUpstreamMessage),
		grpc.MaxSendMsgSize(maxUpstreamMessage),
		grpc.MaxConcurrentStreams(lim.streamsPerConn),
		grpc.ChainUnaryInterceptor(lim.unaryInterceptor),
		grpc.ChainStreamInterceptor(lim.streamInterceptor),
		// Frees the slots of a client that vanished. gRPC cannot set
		// TCP_USER_TIMEOUT through the connection limit's wrapper.
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: time.Minute, Timeout: 20 * time.Second}),
	}
	if rpc.GRPC != "" {
		ln, err := lim.listen(rpc.GRPC)
		if err != nil {
			return fmt.Errorf("gotron: listen grpc %q: %w", rpc.GRPC, err)
		}
		srv := grpc.NewServer(opts...)
		// WalletSolidity and the streaming/admin services share the main
		// port, so single-port TRON clients (tronlib, TronGrid style)
		// reach every service on one connection.
		trngrpc.RegisterWalletServers(srv, be)
		trngrpc.RegisterSolidityServer(srv, be)
		streamgrpc.Register(srv, be)
		gw.mu.Lock()
		gw.grpcServer, gw.grpcAddr = srv, ln.Addr().String()
		gw.mu.Unlock()
		go func() { _ = srv.Serve(ln) }()
	}
	if rpc.GRPCSolidity != "" {
		ln, err := lim.listen(rpc.GRPCSolidity)
		if err != nil {
			return fmt.Errorf("gotron: listen grpc_solidity %q: %w", rpc.GRPCSolidity, err)
		}
		srv := grpc.NewServer(opts...)
		trngrpc.RegisterSolidityServer(srv, be)
		gw.mu.Lock()
		gw.solidityServer, gw.solidityAddr = srv, ln.Addr().String()
		gw.mu.Unlock()
		go func() { _ = srv.Serve(ln) }()
	}
	if rpc.HTTP != "" {
		ln, err := lim.listen(rpc.HTTP)
		if err != nil {
			return fmt.Errorf("gotron: listen http %q: %w", rpc.HTTP, err)
		}
		srv := &http.Server{Handler: lim.httpHandler(trnhttp.NewHandler(be)), ReadHeaderTimeout: 15 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 60 * time.Second, IdleTimeout: 120 * time.Second}
		gw.mu.Lock()
		gw.httpServer, gw.httpAddr = srv, ln.Addr().String()
		gw.mu.Unlock()
		go func() { _ = srv.Serve(ln) }()
	}
	if rpc.JSONRPC != "" {
		ln, err := lim.listen(rpc.JSONRPC)
		if err != nil {
			return fmt.Errorf("gotron: listen jsonrpc %q: %w", rpc.JSONRPC, err)
		}
		h := ethjsonrpc.NewHandler(be, ethjsonrpc.WithMaxBodyBytes(jsonrpcMaxBody), ethjsonrpc.WithMaxBatch(jsonrpcMaxBatch))
		srv := &http.Server{Handler: lim.jsonrpcHandler(h), ReadHeaderTimeout: 15 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 60 * time.Second, IdleTimeout: 120 * time.Second}
		srv.RegisterOnShutdown(h.Close)
		gw.mu.Lock()
		gw.jsonrpcServer, gw.jsonrpcAddr = srv, ln.Addr().String()
		gw.mu.Unlock()
		go func() { _ = srv.Serve(ln) }()
	}
	return nil
}

// stop shuts every gateway down exactly once. It is registered by
// startGateways (which Start always calls), so the bufconn server created
// later by InProcessGRPC is torn down here too.
func (g *gateways) stop(ctx context.Context) error {
	g.stopOnce.Do(func() {
		g.mu.Lock()
		g.closed = true
		grpcServers := []*grpc.Server{g.grpcServer, g.solidityServer, g.inProcServer}
		httpServers := []*http.Server{g.httpServer, g.jsonrpcServer}
		conns := make([]*grpc.ClientConn, 0, len(g.inProcConns))
		for c := range g.inProcConns {
			conns = append(conns, c)
		}
		lis := g.inProcLis
		g.grpcServer, g.solidityServer, g.inProcServer = nil, nil, nil
		g.httpServer, g.jsonrpcServer = nil, nil
		g.inProcLis, g.inProcConns = nil, nil
		g.grpcAddr, g.solidityAddr, g.httpAddr, g.jsonrpcAddr = "", "", "", ""
		g.mu.Unlock()

		// Shutdown continues past ctx (Node.Stop semantics) but is
		// bounded so an idle stream cannot wedge teardown forever.
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		var errs []error
		for _, srv := range httpServers {
			if srv != nil {
				errs = append(errs, srv.Shutdown(shutdownCtx))
			}
		}
		for _, c := range conns {
			_ = c.Close() // caller-owned; closing twice is harmless at teardown
		}
		for _, srv := range grpcServers {
			if srv != nil {
				errs = append(errs, stopGRPCServer(shutdownCtx, srv))
			}
		}
		if lis != nil {
			errs = append(errs, lis.Close())
		}
		g.stopErr = errors.Join(errs...)
	})
	return g.stopErr
}

func stopGRPCServer(ctx context.Context, srv *grpc.Server) error {
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.GracefulStop()
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		srv.Stop()
		<-done
		return ctx.Err()
	}
}

// GRPCAddr returns the bound main gRPC address (Wallet, WalletSolidity,
// StreamService, AdminService), or "" when that listener is disabled or
// the node is not running.
func (n *Node) GRPCAddr() string {
	n.gw.mu.Lock()
	defer n.gw.mu.Unlock()
	return n.gw.grpcAddr
}

// SolidityGRPCAddr returns the bound dedicated WalletSolidity gRPC
// address, or "" when disabled or not started.
func (n *Node) SolidityGRPCAddr() string {
	n.gw.mu.Lock()
	defer n.gw.mu.Unlock()
	return n.gw.solidityAddr
}

// HTTPAddr returns the bound TRON HTTP REST address, or "" when disabled
// or not started.
func (n *Node) HTTPAddr() string {
	n.gw.mu.Lock()
	defer n.gw.mu.Unlock()
	return n.gw.httpAddr
}

// JSONRPCAddr returns the bound Ethereum JSON-RPC address, or "" when
// disabled or not started.
func (n *Node) JSONRPCAddr() string {
	n.gw.mu.Lock()
	defer n.gw.mu.Unlock()
	return n.gw.jsonrpcAddr
}

// InProcessGRPC returns a client connection to the node's gRPC services
// (Wallet, WalletSolidity, StreamService, AdminService) over an in-memory
// bufconn pipe: no TCP socket is opened. The server is created on first
// use and torn down by Stop; connections returned here are closed by Stop,
// so callers must not rely on them afterwards. Each call returns a fresh
// connection sharing the same server.
func (n *Node) InProcessGRPC() (*grpc.ClientConn, error) {
	be, err := n.Backend()
	if err != nil {
		return nil, err
	}
	gw := n.gw
	gw.mu.Lock()
	defer gw.mu.Unlock()
	if gw.closed {
		return nil, ErrStopped
	}
	if gw.inProcServer == nil {
		lis := bufconn.Listen(1024 << 20)
		srv := grpc.NewServer(
			grpc.MaxRecvMsgSize(maxUpstreamMessage),
			grpc.MaxSendMsgSize(maxUpstreamMessage),
		)
		trngrpc.RegisterWalletServers(srv, be)
		trngrpc.RegisterSolidityServer(srv, be)
		streamgrpc.Register(srv, be)
		gw.inProcServer, gw.inProcLis = srv, lis
		gw.inProcConns = map[*grpc.ClientConn]struct{}{}
		go func() { _ = srv.Serve(lis) }()
	}
	lis := gw.inProcLis
	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(maxUpstreamMessage),
			grpc.MaxCallSendMsgSize(maxUpstreamMessage),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("gotron: in-process grpc: %w", err)
	}
	gw.inProcConns[conn] = struct{}{}
	return conn, nil
}
