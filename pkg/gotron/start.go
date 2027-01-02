package gotron

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/kslamph/gotron/internal/devchain"
	"github.com/kslamph/gotron/internal/engine"
	"github.com/kslamph/gotron/internal/follower"
	"github.com/kslamph/gotron/internal/forkfetch"
	"github.com/kslamph/gotron/internal/p2p"
	"github.com/kslamph/gotron/internal/zksnark"
	"github.com/kslamph/gotron/pb/api"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
)

const (
	apiKeyHeader = "TRON-PRO-API-KEY"
	// Full blocks and receipt lists exceed gRPC's 4 MB default.
	maxUpstreamMessage = 64 << 20
	verifyTimeout      = 10 * time.Second
)

func apiKey(env string) (string, error) {
	if env == "" {
		return "", nil
	}
	v := os.Getenv(env)
	if v == "" {
		return "", fmt.Errorf("gotron: environment variable %s is empty", env)
	}
	return v, nil
}

// isTronGridUpstream reports whether addr's host is trongrid.io or a
// subdomain of it. addr may be a plain host[:port], an HTTP(S) URL, or a
// gRPC target such as dns:///grpc.trongrid.io:50051. Matching is on the
// parsed host, case-insensitive, with a label boundary, so lookalikes such
// as eviltrongrid.io, trongrid.io.evil.com and the userinfo trick in
// http://trongrid.io@evil.com do not match. An address that cannot be
// parsed does not match.
func isTronGridUpstream(addr string) bool {
	host, ok := upstreamHost(addr)
	if !ok {
		return false
	}
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	for _, label := range strings.Split(host, ".") {
		if label == "" || strings.HasPrefix(label, "-") || strings.HasSuffix(label, "-") {
			return false
		}
		for _, r := range label {
			if (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '-' {
				return false
			}
		}
	}
	return host == "trongrid.io" || strings.HasSuffix(host, ".trongrid.io")
}

// upstreamHost extracts the host from a plain host[:port], an HTTP(S) URL,
// or a gRPC dns/passthrough target. For gRPC targets the endpoint is in
// the path (dns:///host:port) and any authority is a DNS server, not the
// endpoint.
func upstreamHost(addr string) (string, bool) {
	s := strings.TrimSpace(addr)
	if s == "" {
		return "", false
	}
	if strings.Contains(s, "://") {
		u, err := url.Parse(s)
		if err != nil {
			return "", false
		}
		switch strings.ToLower(u.Scheme) {
		case "http", "https":
			if h := u.Hostname(); h != "" {
				return h, true
			}
			return "", false
		case "dns", "passthrough":
			if ep := strings.TrimLeft(u.Path, "/"); ep != "" {
				if i := strings.Index(ep, "/"); i >= 0 {
					ep = ep[:i]
				}
				return hostPortHost(ep)
			}
			if h := u.Hostname(); h != "" {
				return h, true
			}
			return "", false
		default:
			return "", false
		}
	}
	// A gRPC target without slashes, dns:host:port or dns:/host:port: the
	// endpoint is the opaque part or the path.
	if i := strings.Index(s, ":"); i > 0 {
		switch strings.ToLower(s[:i]) {
		case "dns", "passthrough":
			u, err := url.Parse(s)
			if err != nil {
				return "", false
			}
			ep := u.Path
			if ep == "" {
				ep = u.Opaque
			}
			ep = strings.TrimLeft(ep, "/")
			if j := strings.Index(ep, "/"); j >= 0 {
				ep = ep[:j]
			}
			return hostPortHost(ep)
		}
	}
	// Plain host[:port][/path], tolerating leading slashes as in //host:port
	// and gRPC targets such as /host:port.
	s = strings.TrimLeft(s, "/")
	if i := strings.Index(s, "/"); i >= 0 {
		s = s[:i]
	}
	return hostPortHost(s)
}

// hostPortHost extracts the host from a host, host:port or [host][:port].
// A present port must be numeric; userinfo is rejected rather than guessed.
func hostPortHost(s string) (string, bool) {
	if s == "" || strings.ContainsAny(s, "@ \t\r\n") {
		return "", false
	}
	if strings.HasPrefix(s, "[") {
		if host, port, err := net.SplitHostPort(s); err == nil {
			if host == "" || (port != "" && !isNumericPort(port)) {
				return "", false
			}
			return host, true
		}
		if strings.HasSuffix(s, "]") && len(s) > 2 {
			return s[1 : len(s)-1], true
		}
		return "", false
	}
	switch strings.Count(s, ":") {
	case 0:
		return s, true
	case 1:
		host, port, err := net.SplitHostPort(s)
		if err != nil || host == "" || !isNumericPort(port) {
			return "", false
		}
		return host, true
	default:
		return "", false
	}
}

func isNumericPort(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// fallbackKey returns key for the fallback upstream at addr named by the
// config field field, but only when that upstream is a TronGrid host: the
// key belongs to TronGrid and must not leak to other upstreams (for example
// a private proxy forwarding to third-party nodes). A withheld key is
// logged once, naming only the field, never the key or the address, which
// may embed credentials.
func (n *Node) fallbackKey(addr, key, field string) string {
	if key == "" || addr == "" {
		return ""
	}
	if isTronGridUpstream(addr) {
		return key
	}
	n.logf("fallback: withholding TRON-PRO-API-KEY from %s: upstream host is not trongrid.io", field)
	return ""
}

func httpConfig(url, key string) forkfetch.HTTPConfig {
	c := forkfetch.HTTPConfig{URL: url}
	if key != "" {
		c.Header = http.Header{}
		c.Header.Set(apiKeyHeader, key)
	}
	return c
}

func (n *Node) verifier() ZkSnarkVerifier {
	if n.o.zk != nil {
		return n.o.zk
	}
	return zksnark.DefaultVerifier()
}

func (n *Node) forkFetcher(ctx context.Context) (*forkfetch.Fetcher, error) {
	if n.o.fetcher != nil {
		return n.o.fetcher, nil
	}
	f := n.cfg.Fork
	cfg := forkfetch.Config{
		Native: n.o.native, Storage: n.o.storage, ForkBlock: f.BlockNumber,
		AllowLatestState: f.AllowLatestState, Timeout: f.Timeout,
	}
	if cfg.Native == nil {
		key, err := apiKey(f.APIKeyEnv)
		if err != nil {
			return nil, err
		}
		cfg.Native = forkfetch.NewHTTPNative(httpConfig(f.HTTPURL, key))
		if f.JSONRPCURL != "" {
			cfg.Storage = forkfetch.NewJSONRPC(httpConfig(f.JSONRPCURL, key))
		}
	}
	return forkfetch.New(ctx, cfg)
}

// startDev builds the devnet or fork engine; run starts its miner.
func (n *Node) startDev(ctx context.Context) (Backend, func(), error) {
	m := n.cfg.Miner
	premine, err := n.cfg.premine()
	if err != nil {
		return nil, nil, err
	}
	unlocked, err := n.cfg.unlockedAccounts()
	if err != nil {
		return nil, nil, err
	}
	key, err := n.cfg.witnessKey()
	if err != nil {
		return nil, nil, err
	}
	zk := n.verifier()
	cfg := engine.DevConfig{
		DisableAdmin: n.cfg.RPC.DisableAdmin,
		Strategy:     devchain.MiningStrategy(m.Strategy), BlockInterval: m.BlockInterval,
		SolidLag: m.SolidLag, Premine: premine, UnlockedAccounts: unlocked, WitnessKey: key,
		SkipRefBlockCheck: m.SkipRefBlockCheck, GenesisTimestamp: m.GenesisTimestampMs,
		EnergyFee: m.EnergyFee, ChainParameters: m.ChainParameters,
		DataDir: n.cfg.DataDir, ZkSnark: zk, Bus: n.bus,
	}
	if n.cfg.Mode == ModeFork {
		if cfg.Fetcher, err = n.forkFetcher(ctx); err != nil {
			return nil, nil, fmt.Errorf("gotron: fork: %w", err)
		}
	}
	d, err := engine.NewDev(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("gotron: %w", err)
	}
	n.closers = append(n.closers, d.Close)
	return d, d.Start, nil
}

func (n *Node) dial(addr, key string, useTLS bool, extra ...grpc.DialOption) (grpc.ClientConnInterface, error) {
	if addr == "" {
		return nil, nil
	}
	creds := insecure.NewCredentials()
	if useTLS {
		creds = credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
	}
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxUpstreamMessage)),
	}
	opts = append(opts, extra...)
	if key != "" {
		opts = append(opts, grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any,
			cc *grpc.ClientConn, invoker grpc.UnaryInvoker, o ...grpc.CallOption) error {
			return invoker(metadata.AppendToOutgoingContext(ctx, apiKeyHeader, key), method, req, reply, cc, o...)
		}))
	}
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return nil, fmt.Errorf("gotron: fallback upstream: %w", err)
	}
	n.closers = append(n.closers, conn.Close)
	return conn, nil
}

// dialNodes connects the pool of fallback.grpc_nodes.
func (n *Node) dialNodes(key string) (grpc.ClientConnInterface, error) {
	network, err := n.cfg.network()
	if err != nil {
		return nil, fmt.Errorf("gotron: %w", err)
	}
	f := n.cfg.Fallback
	opts := []grpc.DialOption{
		// The pool decides when to try a node again, so gRPC must be ready to
		// reconnect by then.
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: time.Second, Multiplier: 1.6, Jitter: 0.2, MaxDelay: 5 * time.Second},
			MinConnectTimeout: 3 * time.Second,
		}),
		// On Linux, Timeout also bounds unacknowledged writes, so a silently
		// dropped connection is replaced. java-tron refuses pings sent more
		// often than every 5 minutes.
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 6 * time.Minute, Timeout: 10 * time.Second}),
	}
	conns := make([]grpc.ClientConnInterface, len(f.GRPCNodes))
	for i, entry := range f.GRPCNodes {
		field := fmt.Sprintf("fallback.grpc_nodes[%d]", i)
		addr, useTLS, err := f.node(entry)
		if err != nil {
			return nil, fmt.Errorf("gotron: config: %s: %w", field, err)
		}
		if conns[i], err = n.dial(addr, n.fallbackKey(addr, key, field), useTLS, opts...); err != nil {
			return nil, err
		}
	}
	pool := engine.NewNodePool(engine.NodePoolConfig{
		Nodes: conns, Genesis: network.Genesis, Interval: f.GRPCNodeInterval, Logf: n.o.logf,
	})
	n.closers = append(n.closers, pool.Close)
	return pool, nil
}

func (n *Node) upstreams() (engine.Upstreams, error) {
	f := n.cfg.Fallback
	u := engine.Upstreams{Full: n.o.full, Solidity: n.o.solidity, Storage: n.o.followerStorage, Logf: n.o.logf}
	key, err := apiKey(f.APIKeyEnv)
	if err != nil {
		return u, err
	}
	if u.Full == nil && len(f.GRPCNodes) > 0 {
		if u.Full, err = n.dialNodes(key); err != nil {
			return u, err
		}
	}
	if u.Full == nil {
		if u.Full, err = n.dial(f.GRPC, n.fallbackKey(f.GRPC, key, "fallback.grpc"), f.TLS); err != nil {
			return u, err
		}
	}
	if u.Solidity == nil {
		if u.Solidity, err = n.dial(f.GRPCSolidity, n.fallbackKey(f.GRPCSolidity, key, "fallback.grpc_solidity"), f.TLS); err != nil {
			return u, err
		}
	}
	if u.Storage == nil && f.JSONRPC != "" {
		u.Storage = forkfetch.NewJSONRPC(httpConfig(f.JSONRPC, n.fallbackKey(f.JSONRPC, key, "fallback.jsonrpc")))
	}
	return u, nil
}

// witnessPolicy sets fcfg's signer check, returning the set to load and
// refresh in signer_policy mode.
func (n *Node) witnessPolicy(fcfg *follower.Config, full api.WalletClient) (*follower.SignerSet, error) {
	mode := n.cfg.P2P.WitnessMode
	if mode == WitnessAuto {
		mode = WitnessSignerPolicy
		if full == nil {
			mode = WitnessRecoveredOnly
			n.logf("follower: WARNING: block signers are not authenticated; set fallback.grpc, fallback.grpc_nodes or p2p.witness_mode")
		}
	}
	switch mode {
	case WitnessSignerPolicy:
		if full == nil {
			return nil, errors.New("gotron: follower: witness_mode signer_policy needs a fallback full node upstream")
		}
		t := n.o.timing
		signers := follower.NewSignerSet(follower.SignerSetConfig{
			Client: full, RefreshInterval: t.signerRefresh, MinRefreshGap: t.signerGap,
			Overlap: t.signerOverlap, Logf: n.o.logf,
		})
		fcfg.WitnessMode, fcfg.SignerPolicy = follower.WitnessSignerPolicy, signers
		return signers, nil
	case WitnessAllowlist:
		allow, err := n.cfg.witnessAllowlist()
		if err != nil {
			return nil, fmt.Errorf("gotron: config: %w", err)
		}
		fcfg.WitnessMode, fcfg.WitnessAllowlist = follower.WitnessSignerAllowlist, allow
	case WitnessStrict:
		fcfg.WitnessMode = follower.WitnessStrict
	default:
		fcfg.WitnessMode = follower.WitnessRecoveredOnly
	}
	return nil, nil
}

// startFollower builds the follower; run connects it to the network.
func (n *Node) startFollower(ctx context.Context) (Backend, func(), error) {
	network, err := n.cfg.network()
	if err != nil {
		return nil, nil, fmt.Errorf("gotron: %w", err)
	}
	up, err := n.upstreams()
	if err != nil {
		return nil, nil, err
	}

	p := n.cfg.P2P
	fcfg := follower.Config{
		SolidWitnessThreshold: p.SolidThreshold,
		P2PMaxPeers:           p.MaxPeers,
		RecentBlocks:          p.RecentBlocks,
		MaxBufferedBlocks:     p.MaxBufferedBlocks,
		Workers:               p.TxWorkers,
		TxQueueCapacity:       p.TxQueue,
		RepairGrace:           n.o.timing.repairGrace,
		RepairBackoffMin:      n.o.timing.repairBackoff,
		Logf:                  n.o.logf,
	}
	var full api.WalletClient // the chain-checked upstream, if any
	if up.Full != nil {
		full = api.NewWalletClient(&genesisConn{ClientConnInterface: up.Full, genesis: network.Genesis})
		fcfg.BlockSource = upstreamBlocks{full}
	}
	signers, err := n.witnessPolicy(&fcfg, full)
	if err != nil {
		return nil, nil, err
	}
	var eng *follower.Engine
	var manager *p2p.Manager
	transport := n.o.transport
	if transport == nil {
		// The callbacks fire only once run connects peers, after eng is set.
		manager, err = p2p.NewManager(p2p.Config{
			Network: network, MaxPeers: n.cfg.P2P.MaxPeers,
			AllowPrivateDiscovered: n.cfg.P2P.AllowPrivateDiscovered,
			OnBlock:                func(e p2p.BlockEvent) { eng.OnBlock(e) },
			OnTransactions:         func(e p2p.TxEvent) { eng.OnTransactions(e) },
			CheckBlock:             func(b *Block, id BlockID) error { return eng.CheckBlock(b, id) },
			CheckTransaction:       func(tx *Transaction) error { return eng.CheckTransaction(tx) },
			Logf:                   n.o.logf,
		})
		if err != nil {
			return nil, nil, fmt.Errorf("gotron: p2p: %w", err)
		}
		transport = manager
	}
	eng = follower.NewEngine(fcfg, n.bus, transport)
	runCtx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	n.closers = append(n.closers, func() error {
		cancel()
		wg.Wait()
		if manager != nil {
			manager.Close()
		}
		eng.Stop()
		return nil
	})
	if err := eng.Start(runCtx); err != nil {
		return nil, nil, fmt.Errorf("gotron: follower: %w", err)
	}

	backend := engine.WithUpstreams(engine.NewFollower(eng, network.Genesis), up)
	n.closers = append(n.closers, func() error { backend.Close(); return nil })
	vctx, vcancel := context.WithTimeout(ctx, verifyTimeout)
	defer vcancel()
	if err := backend.Verify(vctx); err != nil {
		return nil, nil, fmt.Errorf("gotron: %w", err)
	}
	if signers != nil {
		lctx, lcancel := context.WithTimeout(ctx, signerLoadTimeout)
		defer lcancel()
		if err := signers.Load(lctx); err != nil {
			return nil, nil, fmt.Errorf("gotron: follower: load witness signers from the fallback upstream: %w", err)
		}
	}
	var check *crossChecker
	if full != nil {
		check = &crossChecker{source: fcfg.BlockSource, eng: eng, logf: n.logf}
	}
	stats := func() FollowerStats {
		s := FollowerStats{FollowerEngineStats: eng.Stats()}
		if check != nil {
			s.UpstreamMismatches = check.mismatches.Load()
		}
		if signers != nil {
			s.SignerRefreshFailures, s.SignerCount = signers.Failures(), signers.Count()
		}
		return s
	}
	n.mu.Lock()
	n.followerStats = stats
	n.mu.Unlock()

	run := func() {
		background := func(f func()) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				f()
			}()
		}
		if signers != nil {
			background(func() { signers.Run(runCtx) })
		}
		if check != nil {
			background(func() { check.run(runCtx, n.o.timing.crossCheck) })
		}
		if manager == nil {
			if b, ok := transport.(P2PBinder); ok {
				b.Bind(eng)
			}
			return
		}
		background(func() {
			if n.cfg.P2P.DisableDiscovery {
				manager.AddCandidates(network.Seeds...)
			} else {
				manager.Bootstrap(runCtx)
			}
			if runCtx.Err() == nil {
				if !n.cfg.P2P.DisableDiscovery {
					background(func() { manager.Rediscover(runCtx, p2p.DiscoveryInterval) })
				}
				_ = manager.Run(runCtx) // returns when runCtx ends
			}
		})
	}
	return backend, run, nil
}
