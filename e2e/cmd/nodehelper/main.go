// Command nodehelper runs a real gotron.Node in its own process and
// drives it over a JSON-lines control protocol on stdin/stdout.
//
// Why a separate process: gotron's generated protobufs and tronlib's
// generated protobufs both register the java-tron "protocol" messages
// (core/*.proto, package protocol) under different Go packages.
// google.golang.org/protobuf refuses to register the same file/message
// twice with different descriptors, so a single binary cannot import
// both gotron (node) and tronlib (client). The e2e suite therefore runs
// the node here (gotron-side imports only) and talks to it from the
// tronlib test binary over the real gRPC/HTTP/JSON-RPC gateways, exactly
// like a production deployment. This helper additionally forwards the
// gotron.v1 StreamService/AdminService wire services (via a real
// in-process gRPC client) and, for follower mode, injects blocks and
// transactions through a fake P2P transport.
package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"

	"github.com/kslamph/gotron/pb/core"
	v1 "github.com/kslamph/gotron/pb/gotron/v1"
	"github.com/kslamph/gotron/pkg/gotron"
	gtron "github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
)

type premineList []string

func (p *premineList) String() string { return strings.Join(*p, ",") }
func (p *premineList) Set(v string) error {
	*p = append(*p, v)
	return nil
}

// fakeTransport records locally broadcast transactions and captures the
// follower engine's inbound handler so the control protocol can feed
// blocks and pending transactions in.
type fakeTransport struct {
	mu      sync.Mutex
	sent    []*core.Transaction
	inbound gotron.InboundHandler
}

func (f *fakeTransport) Bind(h gotron.InboundHandler) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.inbound = h
}

func (f *fakeTransport) BroadcastTransaction(tx *core.Transaction) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := proto.Clone(tx).(*core.Transaction)
	f.sent = append(f.sent, cp)
	return 3, nil
}

func (f *fakeTransport) Peers() []*gotron.Peer { return nil }

func (f *fakeTransport) handler() gotron.InboundHandler {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.inbound
}

func txIDHex(tx *core.Transaction) string {
	raw, err := proto.Marshal(tx.GetRawData())
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

type helper struct {
	node      *gotron.Node
	enc       *json.Encoder
	encMu     sync.Mutex
	transport *fakeTransport
	admin     v1.AdminServiceClient
	stream    v1.StreamServiceClient
	subCtx    context.Context
	subCancel context.CancelFunc

	subMu       sync.Mutex
	subsStarted map[string]bool
}

func (h *helper) emit(v any) {
	h.encMu.Lock()
	defer h.encMu.Unlock()
	_ = h.enc.Encode(v)
}

func (h *helper) respond(id int64, fields map[string]any) {
	out := map[string]any{"id": id, "ok": true}
	for k, v := range fields {
		out[k] = v
	}
	h.emit(out)
}

func (h *helper) fail(id int64, err error) {
	h.emit(map[string]any{"id": id, "ok": false, "error": err.Error()})
	log.Printf("command error: %v", err)
}

type command struct {
	ID         int64          `json:"id"`
	Cmd        string         `json:"cmd"`
	Fields     map[string]any `json:"fields"`
	DeltaMs    int64          `json:"delta_ms"`
	Blocks     uint64         `json:"blocks"`
	StartBlock int64          `json:"start_block"`
	SnapshotID uint64         `json:"snapshot_id"`
	Addresses  []string       `json:"addresses"`
	BlockHex   string         `json:"block_hex"`
	TxHex      string         `json:"tx_hex"`
}

func (h *helper) handle(c command) {
	ctx := context.Background()
	switch c.Cmd {
	case "ping":
		h.respond(c.ID, nil)
	case "admin_increase_time":
		resp, err := h.admin.IncreaseTime(ctx, &v1.IncreaseTimeRequest{TimestampDeltaMs: c.DeltaMs})
		if err != nil {
			h.fail(c.ID, err)
			return
		}
		h.respond(c.ID, map[string]any{"timestamp_ms": resp.GetTimestampMs()})
	case "admin_mine":
		blocks := c.Blocks
		if blocks == 0 {
			blocks = 1
		}
		resp, err := h.admin.Mine(ctx, &v1.MineRequest{Blocks: blocks})
		if err != nil {
			h.fail(c.ID, err)
			return
		}
		h.respond(c.ID, map[string]any{"height": resp.GetHeight()})
	case "admin_snapshot":
		resp, err := h.admin.Snapshot(ctx, &v1.SnapshotRequest{})
		if err != nil {
			h.fail(c.ID, err)
			return
		}
		h.respond(c.ID, map[string]any{"snapshot_id": resp.GetSnapshotId()})
	case "admin_revert":
		if _, err := h.admin.Revert(ctx, &v1.RevertRequest{SnapshotId: c.SnapshotID}); err != nil {
			h.fail(c.ID, err)
			return
		}
		h.respond(c.ID, nil)
	case "subscribe_blocks":
		if err := h.startSubscribeBlocks(c.StartBlock); err != nil {
			h.fail(c.ID, err)
			return
		}
		h.respond(c.ID, nil)
	case "subscribe_logs":
		if err := h.startSubscribeLogs(c.Addresses, c.StartBlock); err != nil {
			h.fail(c.ID, err)
			return
		}
		h.respond(c.ID, nil)
	case "subscribe_pending":
		if err := h.startSubscribePending(); err != nil {
			h.fail(c.ID, err)
			return
		}
		h.respond(c.ID, nil)
	case "feed_block":
		hb := h.transport.handler()
		if hb == nil {
			h.fail(c.ID, fmt.Errorf("no inbound handler bound"))
			return
		}
		raw, err := hex.DecodeString(c.BlockHex)
		if err != nil {
			h.fail(c.ID, err)
			return
		}
		blk := &core.Block{}
		if err := proto.Unmarshal(raw, blk); err != nil {
			h.fail(c.ID, err)
			return
		}
		if err := hb.HandleBlock(blk); err != nil {
			h.fail(c.ID, err)
			return
		}
		h.respond(c.ID, nil)
	case "feed_tx":
		hb := h.transport.handler()
		if hb == nil {
			h.fail(c.ID, fmt.Errorf("no inbound handler bound"))
			return
		}
		raw, err := hex.DecodeString(c.TxHex)
		if err != nil {
			h.fail(c.ID, err)
			return
		}
		tx := &core.Transaction{}
		if err := proto.Unmarshal(raw, tx); err != nil {
			h.fail(c.ID, err)
			return
		}
		id, accepted := hb.SubmitTransaction(tx)
		h.respond(c.ID, map[string]any{"tx_id": hex.EncodeToString(id[:]), "accepted": accepted})
	case "sent_txs":
		h.transport.mu.Lock()
		ids := make([]string, 0, len(h.transport.sent))
		for _, tx := range h.transport.sent {
			ids = append(ids, txIDHex(tx))
		}
		h.transport.mu.Unlock()
		h.respond(c.ID, map[string]any{"txids": ids})
	case "stop":
		h.respond(c.ID, nil)
		go func() { _ = h.node.Stop(context.Background()) }()
	default:
		h.fail(c.ID, fmt.Errorf("unknown command %q", c.Cmd))
	}
}

func (h *helper) once(name string) bool {
	h.subMu.Lock()
	defer h.subMu.Unlock()
	if h.subsStarted[name] {
		return false
	}
	h.subsStarted[name] = true
	return true
}

// startSubscribeBlocks subscribes synchronously and awaits the stream
// headers: the server sends them only after the subscription is
// registered on the EventBus, so once this returns no live event can be
// missed. Responding earlier raced block production (a block mined
// between goroutine spawn and registration was lost to live-only
// subscriptions).
func (h *helper) startSubscribeBlocks(start int64) error {
	if !h.once("blocks") {
		return nil
	}
	sub, err := h.stream.SubscribeBlocks(h.subCtx, &v1.SubscribeBlocksRequest{
		StartBlock: start, IncludeTransactions: true,
	})
	if err != nil {
		return err
	}
	if _, err := sub.Header(); err != nil {
		return err
	}
	go func() {
		for {
			ev, err := sub.Recv()
			if err != nil {
				return
			}
			txids := []string{}
			for _, tx := range ev.GetBlock().GetTransactions() {
				txids = append(txids, txIDHex(tx))
			}
			h.emit(map[string]any{
				"event": "block", "event_type": int(ev.GetEventType()),
				"height": ev.GetHeight(), "block_id": hex.EncodeToString(ev.GetBlockId()),
				"txids": txids,
			})
		}
	}()
	return nil
}

func (h *helper) startSubscribePending() error {
	if !h.once("pending") {
		return nil
	}
	sub, err := h.stream.SubscribePendingTransactions(h.subCtx, &v1.SubscribePendingTxsRequest{})
	if err != nil {
		return err
	}
	if _, err := sub.Header(); err != nil {
		return err
	}
	go func() {
		for {
			ev, err := sub.Recv()
			if err != nil {
				return
			}
			h.emit(map[string]any{"event": "pending", "tx_id": hex.EncodeToString(ev.GetTxId())})
		}
	}()
	return nil
}

func (h *helper) startSubscribeLogs(addresses []string, start int64) error {
	if !h.once("logs") {
		return nil
	}
	var addrBytes [][]byte
	for _, a := range addresses {
		b, err := hex.DecodeString(strings.TrimPrefix(a, "0x"))
		if err != nil {
			return err
		}
		addrBytes = append(addrBytes, b)
	}
	sub, err := h.stream.SubscribeContractLogs(h.subCtx, &v1.SubscribeLogsRequest{
		ContractAddresses: addrBytes, StartBlock: start,
	})
	if err != nil {
		return err
	}
	if _, err := sub.Header(); err != nil {
		return err
	}
	go func() {
		for {
			ev, err := sub.Recv()
			if err != nil {
				return
			}
			lg := ev.GetLog()
			topics := make([]string, 0, len(lg.GetTopics()))
			for _, t := range lg.GetTopics() {
				topics = append(topics, hex.EncodeToString(t))
			}
			h.emit(map[string]any{
				"event": "log", "height": ev.GetHeight(),
				"block_id":  hex.EncodeToString(ev.GetBlockId()),
				"tx_id":     hex.EncodeToString(ev.GetTxId()),
				"log_index": ev.GetLogIndex(),
				"address":   hex.EncodeToString(lg.GetAddress()),
				"topics":    topics, "data": hex.EncodeToString(lg.GetData()),
			})
		}
	}()
	return nil
}

func main() {
	log.SetOutput(os.Stderr)
	log.SetFlags(log.LstdFlags)
	var (
		mode         = flag.String("mode", "devnet", "devnet|fork|follower")
		grpcAddr     = flag.String("grpc", "127.0.0.1:0", "main gRPC listen")
		solAddr      = flag.String("grpc-solidity", "127.0.0.1:0", "solidity gRPC listen")
		httpAddr     = flag.String("http", "127.0.0.1:0", "HTTP REST listen (empty disables)")
		jsonrpcAddr  = flag.String("jsonrpc", "127.0.0.1:0", "JSON-RPC listen (empty disables)")
		forkHTTP     = flag.String("fork-http", "", "fork upstream HTTP URL")
		forkJSONRPC  = flag.String("fork-jsonrpc", "", "fork upstream JSON-RPC URL")
		forkBlock    = flag.Uint64("fork-block", 0, "fork pinned block (0=head)")
		fallbackGRPC = flag.String("fallback-grpc", "", "follower fallback gRPC host:port")
		genesisID    = flag.String("genesis-id", "", "follower genesis block id hex")
		premine      premineList
	)
	flag.Var(&premine, "premine", "addressHex=SUN, repeatable")
	flag.Parse()

	var cfg gotron.Config
	var opts []gotron.Option
	transport := &fakeTransport{}
	switch *mode {
	case "devnet":
		cfg = gotron.DefaultConfig(gotron.ModeDevNet)
	case "fork":
		cfg = gotron.DefaultConfig(gotron.ModeFork)
		cfg.Fork.HTTPURL = *forkHTTP
		cfg.Fork.JSONRPCURL = *forkJSONRPC
		cfg.Fork.BlockNumber = *forkBlock
	case "follower":
		cfg = gotron.DefaultConfig(gotron.ModeFollower)
		cfg.Network = gotron.NetworkCustom
		cfg.P2P.GenesisID = *genesisID
		cfg.Fallback.GRPC = *fallbackGRPC
		opts = append(opts, gotron.WithP2PTransport(transport))
	default:
		log.Fatalf("unknown mode %q", *mode)
	}
	cfg.RPC = gotron.RPCConfig{
		GRPC: *grpcAddr, GRPCSolidity: *solAddr, HTTP: *httpAddr, JSONRPC: *jsonrpcAddr,
	}
	if len(premine) > 0 {
		cfg.Miner.Premine = map[string]gtron.SUN{}
		for _, p := range premine {
			k, v, ok := strings.Cut(p, "=")
			if !ok {
				log.Fatalf("premine %q: want addrSUN format addr=sun", p)
			}
			var sun int64
			if _, err := fmt.Sscan(v, &sun); err != nil {
				log.Fatalf("premine %q: %v", p, err)
			}
			cfg.Miner.Premine[k] = gtron.SUN(sun)
		}
	}

	node, err := gotron.New(cfg, opts...)
	if err != nil {
		log.Fatalf("new node: %v", err)
	}
	ctx := context.Background()
	if err := node.Start(ctx); err != nil {
		log.Fatalf("start node: %v", err)
	}
	conn, err := node.InProcessGRPC()
	if err != nil {
		log.Fatalf("in-process grpc: %v", err)
	}
	subCtx, subCancel := context.WithCancel(ctx)
	h := &helper{
		node: node, transport: transport,
		admin: v1.NewAdminServiceClient(conn), stream: v1.NewStreamServiceClient(conn),
		subCtx: subCtx, subCancel: subCancel, subsStarted: map[string]bool{},
		enc: json.NewEncoder(os.Stdout),
	}
	h.emit(map[string]any{
		"type": "ready", "mode": *mode,
		"grpc": node.GRPCAddr(), "grpc_solidity": node.SolidityGRPCAddr(),
		"http": node.HTTPAddr(), "jsonrpc": node.JSONRPCAddr(),
		"genesis_id": node.GenesisBlockID().Hex(), "chain_id": node.ChainID(),
	})
	log.Printf("ready mode=%s grpc=%s http=%s jsonrpc=%s genesis=%s", *mode, node.GRPCAddr(), node.HTTPAddr(), node.JSONRPCAddr(), node.GenesisBlockID().Hex())

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-sigCh
		_ = node.Stop(context.Background())
		os.Exit(0)
	}()

	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 0, 1<<20), 64<<20)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var c command
		if err := json.Unmarshal([]byte(line), &c); err != nil {
			h.emit(map[string]any{"id": 0, "ok": false, "error": "bad command json: " + err.Error()})
			continue
		}
		h.handle(c)
	}
	subCancel()
	_ = node.Stop(ctx)
}
