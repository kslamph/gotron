package p2p

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/kslamph/gotron/pb/core"
	pbp2p "github.com/kslamph/gotron/pb/p2p"
	"github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"
)

func testNetwork() Network {
	return Network{Name: "test", ID: 7, Genesis: tron.NewBlockID(0, sha256Of([]byte("genesis")))}
}

func newTestManager(t *testing.T, cfg Config) *Manager {
	t.Helper()
	cfg.Network = testNetwork()
	m, err := NewManager(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	return m
}

func testBlock(num int64) (*core.Block, tron.BlockID) {
	b := &core.Block{BlockHeader: &core.BlockHeader{RawData: &core.BlockHeaderRaw{Number: num, Timestamp: 1}}}
	raw, _ := proto.Marshal(b.BlockHeader.RawData)
	return b, tron.NewBlockID(uint64(num), sha256Of(raw))
}

func testTx(n int64) (*core.Transaction, [32]byte) {
	tx := &core.Transaction{
		RawData: &core.TransactionRaw{
			Expiration: n,
			Contract:   []*core.Transaction_Contract{{Type: core.Transaction_Contract_TransferContract}},
		},
		Signature: [][]byte{make([]byte, 65)},
	}
	raw, _ := proto.Marshal(tx.RawData)
	return tx, sha256Of(raw)
}

func recv[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("timeout waiting for %s", what)
		panic("unreachable")
	}
}

// fakeNode plays java-tron's side of one accepted connection.
type fakeNode struct {
	t     *transport
	hello *core.HelloMessage // ours, as received
	in    chan []byte
}

type fakeServer struct {
	addr  string
	nodes chan *fakeNode
}

func newFakeServer(t *testing.T, state ChainState) *fakeServer {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	s := &fakeServer{addr: l.Addr().String(), nodes: make(chan *fakeNode, 16)}
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { conn.Close() })
			go func() {
				tr := &transport{conn: conn, br: bufio.NewReader(conn)}
				res, err := acceptHandshake(tr, handshakeParams{
					self:    identity{bytes.Repeat([]byte{9}, 64), "127.0.0.1", 18888},
					network: testNetwork(), local: state,
				})
				if err != nil {
					conn.Close()
					return
				}
				n := &fakeNode{t: tr, hello: res.chain, in: make(chan []byte, 64)}
				s.nodes <- n
				for {
					msg, err := tr.read()
					if err != nil {
						close(n.in)
						return
					}
					n.in <- msg
				}
			}()
		}
	}()
	return s
}

func (n *fakeNode) send(t *testing.T, typ byte, body proto.Message) {
	t.Helper()
	if err := n.t.writeMsg(typ, body); err != nil {
		t.Fatal(err)
	}
}

func (n *fakeNode) expect(t *testing.T, typ byte, body proto.Message) {
	t.Helper()
	msg := recv(t, n.in, "message")
	if len(msg) == 0 || msg[0] != typ {
		t.Fatalf("got message %x, want type %#02x", msg, typ)
	}
	if err := proto.Unmarshal(msg[1:], body); err != nil {
		t.Fatal(err)
	}
}

// quiet fails if the node receives anything within d.
func (n *fakeNode) quiet(t *testing.T, d time.Duration) {
	t.Helper()
	select {
	case msg := <-n.in:
		t.Fatalf("unexpected message %x", msg)
	case <-time.After(d):
	}
}

func dialFake(t *testing.T, m *Manager, s *fakeServer) (*Peer, *fakeNode) {
	t.Helper()
	p, err := m.Dial(context.Background(), s.addr)
	if err != nil {
		t.Fatal(err)
	}
	return p, recv(t, s.nodes, "inbound peer")
}

func peerState() ChainState {
	_, head := testBlock(100)
	_, solid := testBlock(81)
	return ChainState{Head: head, Solid: solid}
}

func TestFrameEncodingAndLimits(t *testing.T) {
	out, err := appendFrame(nil, make([]byte, 300), MaxPreHandshakeLen)
	if err != nil || !bytes.Equal(out[:2], []byte{0xac, 0x02}) || len(out) != 302 {
		t.Fatalf("frame = %x.. len %d err %v", out[:2], len(out), err)
	}
	for _, limit := range []int{MaxPreHandshakeLen, MaxMessageLen} {
		ok, err := appendFrame(nil, make([]byte, limit-1), limit)
		if err != nil {
			t.Fatal(err)
		}
		got, err := readFrame(bufio.NewReader(bytes.NewReader(ok)), limit)
		if err != nil || len(got) != limit-1 {
			t.Fatalf("limit %d: len %d err %v", limit, len(got), err)
		}
		if _, err := appendFrame(nil, make([]byte, limit), limit); !errors.Is(err, ErrFrameTooLarge) {
			t.Fatalf("write at limit %d: %v", limit, err)
		}
		big, _ := appendFrame(nil, make([]byte, limit), limit+1)
		if _, err := readFrame(bufio.NewReader(bytes.NewReader(big)), limit); !errors.Is(err, ErrFrameTooLarge) {
			t.Fatalf("read at limit %d: %v", limit, err)
		}
	}
	bad := []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0x01}
	if _, err := readFrame(bufio.NewReader(bytes.NewReader(bad)), MaxMessageLen); !errors.Is(err, ErrBadFrame) {
		t.Fatalf("overlong varint: %v", err)
	}
}

func TestCompressWireBytes(t *testing.T) {
	// Incompressible: CompressMessage{type: uncompress (omitted), data}.
	short := []byte{MsgPing, 0x08, 0x01}
	got, err := compress(short)
	if err != nil || !bytes.Equal(got, []byte{0x12, 0x03, 0xff, 0x08, 0x01}) {
		t.Fatalf("got %x err %v", got, err)
	}
	// Compressible: type=1, then a Snappy *block* starting with the decoded
	// length (the stream format would start with ff 06 00 00 "sNaPpY").
	long := append([]byte{MsgInventory}, make([]byte, 999)...)
	got, err = compress(long)
	if err != nil || !bytes.Equal(got[:3], []byte{0x08, 0x01, 0x12}) {
		t.Fatalf("got %x err %v", got[:3], err)
	}
	if block := got[4:]; int(got[3]) != len(block) || !bytes.Equal(block[:2], []byte{0xe8, 0x07}) {
		t.Fatalf("snappy block %x", got[3:8])
	}
	back, err := decompress(got)
	if err != nil || !bytes.Equal(back, long) {
		t.Fatalf("round trip: %v", err)
	}
	// Declared decoded size at the limit is refused before allocating.
	bomb, _ := proto.Marshal(&pbp2p.CompressMessage{Type: pbp2p.CompressMessage_snappy, Data: []byte{0x80, 0x80, 0xc0, 0x02}})
	if _, err := decompress(bomb); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("bomb: %v", err)
	}
}

func TestStatelessHelloStrategies(t *testing.T) {
	state := peerState()
	genesis := testNetwork().Genesis
	for _, tc := range []struct {
		name     string
		strategy HeadStrategy
		head     tron.BlockID
		solid    tron.BlockID
		lowest   int64
		nodeType int32
	}{
		{"mirror", HeadMirror, state.Head, state.Solid, 100, 1},
		{"genesis", HeadGenesis, genesis, genesis, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newFakeServer(t, state)
			m := newTestManager(t, Config{Strategy: tc.strategy})
			p, n := dialFake(t, m, s)
			h := n.hello
			head, _ := parseBlockID(h.HeadBlockId)
			solid, _ := parseBlockID(h.SolidBlockId)
			if head != tc.head || solid != tc.solid || h.LowestBlockNum != tc.lowest || h.NodeType != tc.nodeType {
				t.Fatalf("hello head=%d solid=%d lowest=%d type=%d", head.Height(), solid.Height(), h.LowestBlockNum, h.NodeType)
			}
			if h.Version != 7 || !bytes.Equal(h.From.NodeId, m.cfg.NodeID) || len(h.From.Address) == 0 {
				t.Fatalf("hello version/from: %v", h)
			}
			if p.State() != state || m.Head() != genesis { // claimed heights are not adopted
				t.Fatalf("state = %v", p.State())
			}
		})
	}
}

func TestHandshakeRejections(t *testing.T) {
	m := newTestManager(t, Config{})
	other := testNetwork()
	other.Genesis = tron.NewBlockID(0, sha256Of([]byte("other")))
	l := newTestManager(t, Config{})
	l.cfg.Network = other
	addr, err := l.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Dial(context.Background(), addr.String()); !errors.Is(err, ErrGenesisMismatch) {
		t.Fatalf("genesis: %v", err)
	}

	// java-tron rejects with a HELLO carrying a non-zero code.
	reject, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer reject.Close()
	go func() {
		c, err := reject.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		tr := &transport{conn: c, br: bufio.NewReader(c)}
		tr.read()
		tr.writeMsg(MsgHello, &pbp2p.HelloMessage{NetworkId: 7, Code: 1})
	}()
	_, err = m.Dial(context.Background(), reject.Addr().String())
	var d *DisconnectError
	if !errors.As(err, &d) || d.Reason != "TOO_MANY_PEERS" || redialDelay(new(candidate), err, false) != redialFull {
		t.Fatalf("reject: %v", err)
	}
}

// Two managers: both handshake layers, keepalive, and a broadcast pulled by
// the other side and served from the cache.
func TestManagersBroadcastPull(t *testing.T) {
	a := newTestManager(t, Config{})
	got := make(chan TxEvent, 4)
	b := newTestManager(t, Config{
		PingInterval:   20 * time.Millisecond,
		OnTransactions: func(e TxEvent) { got <- e },
	})
	addr, err := a.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p, err := b.Dial(context.Background(), addr.String())
	if err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); len(a.Peers()) != 1 || p.Stats().PongsReceived == 0; {
		if time.Now().After(deadline) {
			t.Fatalf("peers=%d stats=%+v err=%v", len(a.Peers()), p.Stats(), p.Err())
		}
		time.Sleep(time.Millisecond)
	}
	tx, id := testTx(1)
	tx.Ret = []*core.Transaction_Result{{}}
	if n, err := a.BroadcastTransaction(tx); err != nil || n != 1 {
		t.Fatalf("broadcast: %d %v", n, err)
	}
	e := recv(t, got, "transaction")
	if len(e.Txs) != 1 || e.IDs[0] != tron.TxID(id) || len(e.Txs[0].Ret) != 0 {
		t.Fatalf("event %+v", e)
	}
	if s := a.Peers()[0].Stats(); s.ServedTx != 1 {
		t.Fatalf("served %+v", s)
	}
	if len(tx.Ret) != 1 {
		t.Fatal("broadcast mutated the caller's transaction")
	}
}

func TestInventoryDedupAndDelivery(t *testing.T) {
	s := newFakeServer(t, peerState())
	txs := make(chan TxEvent, 4)
	blocks := make(chan BlockEvent, 4)
	m := newTestManager(t, Config{
		OnTransactions: func(e TxEvent) { txs <- e },
		OnBlock:        func(e BlockEvent) { blocks <- e },
	})
	nodes := make([]*fakeNode, 8)
	peers := make([]*Peer, 8)
	for i := range nodes {
		peers[i], nodes[i] = dialFake(t, m, s)
	}
	tx, id := testTx(1)
	inv := &core.Inventory{Type: core.Inventory_TRX, Ids: [][]byte{id[:]}}
	nodes[0].send(t, MsgInventory, inv)
	var fetch core.Inventory
	nodes[0].expect(t, MsgFetchInvData, &fetch)
	if len(fetch.Ids) != 1 || !bytes.Equal(fetch.Ids[0], id[:]) {
		t.Fatalf("fetch %v", &fetch)
	}
	for _, n := range nodes[1:] {
		n.send(t, MsgInventory, inv)
	}
	for _, n := range nodes[1:] {
		n.quiet(t, 20*time.Millisecond)
	}
	// An unrequested copy is ignored; the requested one is delivered.
	nodes[1].send(t, MsgTransactions, &core.Transactions{Transactions: []*core.Transaction{tx}})
	nodes[0].send(t, MsgTransactions, &core.Transactions{Transactions: []*core.Transaction{tx}})
	if e := recv(t, txs, "tx"); e.IDs[0] != tron.TxID(id) || e.Peer != peers[0].Addr() {
		t.Fatalf("tx event %+v", e)
	}
	// The two copies arrive on different connections, in either order.
	for deadline := time.Now().Add(5 * time.Second); peers[1].Stats().Unsolicited != 1; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("unsolicited %+v", peers[1].Stats())
		}
	}

	block, bid := testBlock(101)
	binv := &core.Inventory{Type: core.Inventory_BLOCK, Ids: [][]byte{bid.Bytes()}}
	nodes[2].send(t, MsgInventory, binv)
	nodes[2].expect(t, MsgFetchInvData, &fetch)
	if fetch.Type != core.Inventory_BLOCK {
		t.Fatalf("fetch %v", &fetch)
	}
	nodes[2].send(t, MsgBlock, block)
	if e := recv(t, blocks, "block"); e.ID != bid || e.Block.BlockHeader.RawData.Number != 101 {
		t.Fatalf("block event %+v", e)
	}
	if m.Head() != bid {
		t.Fatalf("head %v", m.Head())
	}
}

func TestFetchFailover(t *testing.T) {
	for _, tc := range []struct {
		name    string
		timeout time.Duration
		fail    func(*fakeNode)
	}{
		{"timeout", 50 * time.Millisecond, func(*fakeNode) {}},
		{"disconnect", time.Hour, func(n *fakeNode) { n.t.conn.Close() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newFakeServer(t, peerState())
			m := newTestManager(t, Config{FetchTimeout: tc.timeout})
			_, a := dialFake(t, m, s)
			_, b := dialFake(t, m, s)
			_, id := testTx(1)
			inv := &core.Inventory{Type: core.Inventory_TRX, Ids: [][]byte{id[:]}}
			a.send(t, MsgInventory, inv)
			var fetch core.Inventory
			a.expect(t, MsgFetchInvData, &fetch)
			b.send(t, MsgInventory, inv)
			for deadline := time.Now().Add(time.Second); ; {
				m.inv.mu.Lock()
				n := len(m.inv.items[invKey{core.Inventory_TRX, id}].announcers)
				m.inv.mu.Unlock()
				if n == 2 || time.Now().After(deadline) {
					break
				}
				time.Sleep(time.Millisecond)
			}
			tc.fail(a)
			b.expect(t, MsgFetchInvData, &fetch)
			b.quiet(t, 120*time.Millisecond) // never twice from the same peer
		})
	}
}

func TestSyncMessages(t *testing.T) {
	state := peerState()
	s := newFakeServer(t, state)
	m := newTestManager(t, Config{Strategy: HeadGenesisSync})
	p, n := dialFake(t, m, s)
	var req core.BlockInventory
	n.expect(t, MsgSyncBlockChain, &req)
	if len(req.Ids) != 1 || req.Ids[0].Number != 100 || req.Type != core.BlockInventory_SYNC {
		t.Fatalf("request %v", &req)
	}
	_, next := testBlock(101)
	n.send(t, MsgChainInventory, &core.ChainInventory{Ids: []*core.ChainInventory_BlockId{
		{Hash: state.Head.Bytes(), Number: 100}, {Hash: next.Bytes(), Number: 101},
	}})
	n.expect(t, MsgSyncBlockChain, &req)
	if req.Ids[0].Number != 101 || p.Stats().ChainSyncRounds != 2 {
		t.Fatalf("second request %v", &req)
	}
	// Their sync request is answered with their own last id only.
	n.send(t, MsgSyncBlockChain, &core.BlockInventory{Ids: []*core.BlockInventory_BlockId{
		{Hash: state.Solid.Bytes(), Number: 81}, {Hash: state.Head.Bytes(), Number: 100},
	}})
	var reply core.ChainInventory
	n.expect(t, MsgChainInventory, &reply)
	if len(reply.Ids) != 1 || reply.Ids[0].Number != 100 || reply.RemainNum != 0 {
		t.Fatalf("reply %v", &reply)
	}
	n.send(t, MsgChainDisconnect, &core.DisconnectMessage{Reason: core.ReasonCode_TIME_OUT})
	recv(t, p.Done(), "disconnect")
	var d *DisconnectError
	if !errors.As(p.Err(), &d) || d.Layer != "chain" || d.Reason != "TIME_OUT" {
		t.Fatalf("err %v", p.Err())
	}
}

// Real transactions and blocks are hashed over the bytes received, including
// fields this build does not know.
func TestHashesUseWireBytes(t *testing.T) {
	raw := []byte{0x0a, 0x02, 0xaa, 0xbb, 0xf8, 0x3f, 0x01} // ref_block_bytes + unknown field 1023
	tx := append([]byte{0x0a, byte(len(raw))}, raw...)
	id, err := txID(tx)
	if err != nil || id != crypto.SHA256(raw) {
		t.Fatalf("id %x err %v", id, err)
	}
	if _, err := txID([]byte{0x0a, 0x05, 0x00}); err == nil {
		t.Fatal("truncated raw_data accepted")
	}
}

func TestTrackerAndCacheAreBounded(t *testing.T) {
	tr := newTracker(4, time.Second)
	c := newTxCache(4, time.Hour)
	p := &Peer{}
	for i := 0; i < 20; i++ {
		id := sha256Of([]byte{byte(i)})
		tr.announce(p, core.Inventory_TRX, [][32]byte{id})
		c.put(id, &core.Transaction{})
	}
	if len(tr.items) != 4 || len(tr.pending) != 4 || len(c.m) != 4 {
		t.Fatalf("items=%d pending=%d cache=%d", len(tr.items), len(tr.pending), len(c.m))
	}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); tr.sweep(time.Now()); tr.drop(p) }()
	}
	wg.Wait()
}

func TestSilentPeerIsDropped(t *testing.T) {
	s := newFakeServer(t, peerState())
	m := newTestManager(t, Config{SilenceTimeout: 100 * time.Millisecond})
	p, n := dialFake(t, m, s)
	_, id := testTx(1)
	time.Sleep(60 * time.Millisecond)
	n.send(t, MsgInventory, &core.Inventory{Type: core.Inventory_TRX, Ids: [][]byte{id[:]}})
	time.Sleep(60 * time.Millisecond)
	if p.Err() != nil {
		t.Fatalf("announcing peer dropped: %v", p.Err())
	}
	recv(t, p.Done(), "silence timeout")
	if !errors.Is(p.Err(), errSilent) || redialDelay(new(candidate), p.Err(), false) != redialSilent {
		t.Fatalf("err %v", p.Err())
	}
}

func TestBroadcastRejectsBadSignatureAndConfig(t *testing.T) {
	m := newTestManager(t, Config{})
	tx, _ := testTx(1)
	for _, sigs := range [][][]byte{nil, {{1}}, {make([]byte, 65), make([]byte, 69)}} {
		tx.Signature = sigs
		if _, err := m.BroadcastTransaction(tx); err == nil {
			t.Fatalf("accepted %d signatures", len(sigs))
		}
	}
	if _, err := NewManager(Config{Network: testNetwork(), AdvertiseIP: "::1"}); err == nil {
		t.Fatal("accepted IPv6 AdvertiseIP")
	}
}

func TestInboundPerIPCap(t *testing.T) {
	a := newTestManager(t, Config{})
	addr, err := a.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b := newTestManager(t, Config{})
	for i := 0; i < maxInboundPerIP+2; i++ {
		b.Dial(context.Background(), addr.String())
	}
	time.Sleep(200 * time.Millisecond)
	if n := len(a.Peers()); n != maxInboundPerIP {
		t.Fatalf("inbound peers = %d", n)
	}
}

func TestSlowTxCallbackDoesNotDelayBlocks(t *testing.T) {
	s := newFakeServer(t, peerState())
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	blocks := make(chan BlockEvent, 1)
	m := newTestManager(t, Config{
		OnTransactions: func(TxEvent) { entered <- struct{}{}; <-release },
		OnBlock:        func(e BlockEvent) { blocks <- e },
	})
	t.Cleanup(func() { close(release) }) // runs before m.Close
	_, n := dialFake(t, m, s)
	var fetch core.Inventory
	tx, id := testTx(1)
	n.send(t, MsgInventory, &core.Inventory{Type: core.Inventory_TRX, Ids: [][]byte{id[:]}})
	n.expect(t, MsgFetchInvData, &fetch)
	n.send(t, MsgTransactions, &core.Transactions{Transactions: []*core.Transaction{tx}})
	recv(t, entered, "tx callback")
	block, bid := testBlock(101)
	n.send(t, MsgInventory, &core.Inventory{Type: core.Inventory_BLOCK, Ids: [][]byte{bid.Bytes()}})
	n.expect(t, MsgFetchInvData, &fetch)
	n.send(t, MsgBlock, block)
	recv(t, blocks, "block while the tx callback is stuck")
}
