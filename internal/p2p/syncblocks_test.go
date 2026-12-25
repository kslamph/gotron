package p2p

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

// The fake allows testRate requests/s of each limited kind, as java-tron allows
// 3/s, and the manager under test is paced below it in the same proportion.
const (
	testGap  = 20 * time.Millisecond
	testRate = 75
)

type chainBlock struct {
	block *core.Block
	id    tron.BlockID
}

// testChain holds blocks 0..head, indexed by height.
type testChain []chainBlock

// grow returns a copy of c[:from] extended to head; salt tells forks apart.
func (c testChain) grow(from, head int, salt int64) testChain {
	out := slices.Clone(c[:min(from, len(c))])
	for h := len(out); h <= head; h++ {
		b := &core.Block{BlockHeader: &core.BlockHeader{RawData: &core.BlockHeaderRaw{Number: int64(h), Timestamp: salt}}}
		raw, _ := proto.Marshal(b.BlockHeader.RawData)
		out = append(out, chainBlock{b, tron.NewBlockID(uint64(h), sha256Of(raw))})
	}
	return out
}

func (c testChain) ids(from, to int) []tron.BlockID {
	var out []tron.BlockID
	for h := from; h <= to; h++ {
		out = append(out, c[h].id)
	}
	return out
}

// javaNode follows java-tron's SyncBlockChainMsgHandler, FetchInvDataMsgHandler
// and AdvService for one connection, disconnecting on anything they would.
type javaNode struct {
	addr string

	mu         sync.Mutex
	chain      testChain
	helloHead  int
	tr         *transport
	needSync   bool
	lastSync   int // last id of our latest chain reply; -1 before the first
	syncCache  map[tron.BlockID]bool
	spread     map[tron.BlockID]bool
	syncRate   bucket
	fetchRate  bucket
	violations []string
	syncs      int
	fetched    []tron.BlockID

	// misbehaviour
	reply      func(ids []tron.BlockID) []*core.ChainInventory_BlockId
	mute       bool // never answer SYNC_BLOCK_CHAIN
	serveLimit int  // if > 0, stop serving blocks after this many
}

func newJavaNode(t *testing.T, chain testChain, helloHead int) *javaNode {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	n := &javaNode{addr: l.Addr().String(), chain: chain, helloHead: helloHead, lastSync: -1,
		syncCache: map[tron.BlockID]bool{}, spread: map[tron.BlockID]bool{}}
	go func() {
		conn, err := l.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		n.serve(&transport{conn: conn, br: bufio.NewReader(conn)})
	}()
	return n
}

func (n *javaNode) serve(tr *transport) {
	p := handshakeParams{self: identity{make([]byte, nodeIDLen), "127.0.0.1", 1}, network: testNetwork()}
	hello, err := readTransportHello(tr, p.network.ID)
	if err != nil || tr.writeMsg(MsgHello, p.transportHello()) != nil {
		return
	}
	tr.compressed = hello.Version >= 1
	n.mu.Lock()
	state := ChainState{Head: n.chain[n.helloHead].id, Solid: n.chain[0].id}
	n.mu.Unlock()
	if tr.writeMsg(MsgChainHello, p.chainHello(state, 0)) != nil || readChainHello(tr, p, &handshakeResult{}) != nil {
		return
	}
	n.mu.Lock()
	n.tr = tr
	n.mu.Unlock()
	for {
		msg, err := tr.read()
		if err != nil {
			return
		}
		n.mu.Lock()
		switch msg[0] {
		case MsgPing:
			tr.writeMsg(MsgPong, &core.BlockInventory{})
		case MsgSyncBlockChain:
			n.onSync(msg)
		case MsgFetchInvData:
			n.onFetch(msg)
		}
		n.mu.Unlock()
	}
}

func (n *javaNode) kick(format string, args ...any) {
	n.violations = append(n.violations, fmt.Sprintf(format, args...))
	n.tr.writeMsg(MsgChainDisconnect, &core.DisconnectMessage{Reason: core.ReasonCode_BAD_PROTOCOL})
	n.tr.conn.Close()
}

func (n *javaNode) has(id tron.BlockID) bool {
	h := id.Height()
	return h < uint64(len(n.chain)) && n.chain[h].id == id
}

func (n *javaNode) onSync(msg []byte) {
	var req core.BlockInventory
	if unmarshal(msg, &req) != nil || len(req.Ids) == 0 || len(req.Ids) > maxSummaryIDs {
		n.kick("bad SYNC_BLOCK_CHAIN of %d ids", len(req.Ids))
		return
	}
	n.syncs++
	ids := make([]tron.BlockID, len(req.Ids))
	for i, e := range req.Ids {
		copy(ids[i][:], e.Hash)
	}
	head := len(n.chain) - 1
	switch {
	case !n.syncRate.take(time.Now(), 1, testRate, 3):
		n.kick("SYNC_BLOCK_CHAIN over the rate limit")
	case !n.has(ids[0]):
		n.kick("first id %d is not on the main chain", ids[0].Height())
	case n.lastSync > int(req.Ids[len(req.Ids)-1].Number):
		n.kick("lastSyncNum %d gt lastNum %d", n.lastSync, req.Ids[len(req.Ids)-1].Number)
	case n.mute:
		n.needSync = true
	default:
		unfork := 0
		for i := len(ids) - 1; i >= 0; i-- {
			if n.has(ids[i]) {
				unfork = int(ids[i].Height())
				break
			}
		}
		end := min(head, unfork+maxChainIDs-1)
		reply := n.chain.ids(unfork, end)
		n.needSync, n.lastSync = len(reply) > 1, end
		var out []*core.ChainInventory_BlockId
		for _, id := range reply {
			out = append(out, &core.ChainInventory_BlockId{Hash: id.Bytes(), Number: int64(id.Height())})
		}
		if n.reply != nil {
			out = n.reply(reply)
		}
		n.tr.writeMsg(MsgChainInventory, &core.ChainInventory{Ids: out, RemainNum: int64(head - end)})
	}
}

func (n *javaNode) onFetch(msg []byte) {
	typ, raw, err := parseInventory(msg)
	if err != nil || typ != core.Inventory_BLOCK || len(raw) == 0 {
		n.kick("bad FETCH_INV_DATA")
		return
	}
	adv, seen := true, map[tron.BlockID]bool{}
	for _, h := range raw {
		id := tron.BlockID(h)
		if seen[id] {
			n.kick("duplicate hashes")
			return
		}
		seen[id] = true
		adv = adv && n.spread[id]
	}
	if !adv {
		switch {
		case !n.needSync:
			n.kick("no need sync")
			return
		case !n.fetchRate.take(time.Now(), 1, testRate, 3):
			n.kick("FETCH_INV_DATA over the rate limit")
			return
		case len(raw) > maxBlockFetch:
			n.kick("fetch of %d blocks", len(raw))
			return
		}
	}
	for _, h := range raw {
		id := tron.BlockID(h)
		if adv {
			delete(n.spread, id)
		} else {
			num := int(id.Height())
			if num < n.lastSync-4000 || num > n.lastSync || n.syncCache[id] {
				n.kick("block %d outside the window or fetched before", num)
				return
			}
			n.syncCache[id] = true
		}
		if !n.has(id) {
			n.kick("unknown block %d", id.Height())
			return
		}
		if n.serveLimit > 0 && len(n.fetched) >= n.serveLimit {
			return
		}
		n.fetched = append(n.fetched, id)
		n.tr.writeMsg(MsgBlock, n.chain[id.Height()].block)
	}
}

// announce sends inventory for the block at height, unless we need sync.
func (n *javaNode) announce(height int) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.needSync {
		return false
	}
	id := n.chain[height].id
	n.spread[id] = true
	n.tr.writeMsg(MsgInventory, &core.Inventory{Type: core.Inventory_BLOCK, Ids: [][]byte{id.Bytes()}})
	return true
}

func (n *javaNode) setChain(c testChain) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.chain = c
}

func (n *javaNode) check(t *testing.T) {
	t.Helper()
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(n.violations) > 0 {
		t.Errorf("java-tron would disconnect us: %v", n.violations)
	}
}

const base = 1000 // the follower's head in these tests

var mainChain = testChain(nil).grow(0, base+2300, 1)

func syncManager(t *testing.T, cfg Config) *Manager {
	t.Helper()
	cfg.syncGap = testGap
	if cfg.syncBlockTimeout == 0 {
		cfg.syncReplyTimeout, cfg.syncBlockTimeout = 2*time.Second, 2*time.Second
	}
	return newTestManager(t, cfg)
}

func dialJava(t *testing.T, m *Manager, n *javaNode) *Peer {
	t.Helper()
	p, err := m.Dial(context.Background(), n.addr)
	if err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		n.mu.Lock()
		ready := n.tr != nil
		n.mu.Unlock()
		if ready {
			return p
		}
		if time.Now().After(deadline) {
			t.Fatal("handshake did not finish")
		}
	}
}

// collector is a follower: it appends what it is given to the chain it has.
type collector struct {
	t     *testing.T
	ids   []tron.BlockID
	then  func(tip int)
	batch int
}

func (c *collector) deliver(blocks []*core.Block) error {
	c.batch++
	if len(blocks) == 0 || len(blocks) > maxBlockFetch {
		c.t.Errorf("batch of %d", len(blocks))
	}
	for _, b := range blocks {
		raw, _ := proto.Marshal(b.BlockHeader.RawData)
		c.ids = append(c.ids, tron.NewBlockID(uint64(b.BlockHeader.RawData.Number), sha256Of(raw)))
	}
	if c.then != nil {
		c.then(int(blocks[len(blocks)-1].BlockHeader.RawData.Number))
	}
	return nil
}

func (c *collector) want(chain testChain, from, to int) {
	c.t.Helper()
	if want := chain.ids(from, to); !slices.Equal(c.ids, want) {
		c.t.Fatalf("delivered %d blocks, want %d..%d", len(c.ids), from, to)
	}
}

func summary() []tron.BlockID { return mainChain.ids(base-9, base) }

func TestSyncBlocksGaps(t *testing.T) {
	for _, gap := range []int{40, 250, 2200} {
		t.Run(fmt.Sprint(gap), func(t *testing.T) {
			head := base + gap
			n := newJavaNode(t, mainChain[:head+1], head)
			blocks := make(chan BlockEvent, 4)
			m := syncManager(t, Config{OnBlock: func(e BlockEvent) { blocks <- e }})
			p := dialJava(t, m, n)
			c := &collector{t: t}
			if err := m.SyncBlocks(context.Background(), summary(), c.deliver); err != nil {
				t.Fatal(err)
			}
			c.want(mainChain, base+1, head)
			if m.Head() != mainChain[head].id || p.Err() != nil {
				t.Fatalf("head %d err %v", m.Head().Height(), p.Err())
			}
			if len(blocks) != 0 {
				t.Fatal("synced blocks also went to OnBlock")
			}

			// The peer gossips to us again.
			n.setChain(mainChain[:head+2])
			if !n.announce(head + 1) {
				t.Fatal("peer still thinks we need sync")
			}
			if e := recv(t, blocks, "gossiped block"); e.ID != mainChain[head+1].id {
				t.Fatalf("gossip %d", e.ID.Height())
			}

			// A second sync on the same connection.
			n.setChain(mainChain[:head+31])
			c.ids = nil
			if err := m.SyncBlocks(context.Background(), mainChain.ids(head-8, head+1), c.deliver); err != nil {
				t.Fatal(err)
			}
			c.want(mainChain, head+2, head+30)

			// A summary ending below the peer's last reply must not be sent.
			err := m.SyncBlocks(context.Background(), summary(), c.deliver)
			if !errors.Is(err, ErrNoSyncPeer) || p.Err() != nil {
				t.Fatalf("stale summary: %v, peer %v", err, p.Err())
			}
			n.check(t)
		})
	}
}

func TestSyncBlocksFailover(t *testing.T) {
	const head = base + 250
	for _, tc := range []struct {
		name  string
		serve int
		mute  bool
	}{{"no reply", 0, true}, {"stall after one batch", 150, false}} {
		t.Run(tc.name, func(t *testing.T) {
			bad := newJavaNode(t, mainChain[:head+2], head+1) // highest head: tried first
			bad.serveLimit, bad.mute = tc.serve, tc.mute
			good := newJavaNode(t, mainChain[:head+1], head)
			m := syncManager(t, Config{syncReplyTimeout: 100 * time.Millisecond, syncBlockTimeout: 100 * time.Millisecond})
			pb, pg := dialJava(t, m, bad), dialJava(t, m, good)
			c := &collector{t: t}
			if err := m.SyncBlocks(context.Background(), summary(), c.deliver); err != nil {
				t.Fatal(err)
			}
			c.want(mainChain, base+1, head) // nothing twice
			recv(t, pb.Done(), "failed peer to be dropped")
			if !errors.Is(pb.Err(), errSyncDropped) || pg.Err() != nil || good.syncs == 0 {
				t.Fatalf("bad %v good %v", pb.Err(), pg.Err())
			}
			bad.check(t)
			good.check(t)
		})
	}
}

func TestSyncBlocksForks(t *testing.T) {
	t.Run("summary tip unknown to the peer", func(t *testing.T) {
		n := newJavaNode(t, mainChain[:base+51], base+50)
		m := syncManager(t, Config{})
		dialJava(t, m, n)
		fork := mainChain.grow(base+1, base+3, 2)
		c := &collector{t: t}
		if err := m.SyncBlocks(context.Background(), fork.ids(base-5, base+3), c.deliver); err != nil {
			t.Fatal(err)
		}
		c.want(mainChain, base+1, base+50)
		n.check(t)
	})
	t.Run("peer reorgs between rounds", func(t *testing.T) {
		n := newJavaNode(t, mainChain[:base+151], base+150)
		m := syncManager(t, Config{})
		dialJava(t, m, n)
		fork := mainChain.grow(base+140, base+180, 2)
		c := &collector{t: t}
		c.then = func(tip int) {
			if tip == base+150 {
				n.setChain(fork)
			}
		}
		if err := m.SyncBlocks(context.Background(), summary(), c.deliver); err != nil {
			t.Fatal(err)
		}
		want := append(mainChain.ids(base+1, base+150), fork.ids(base+140, base+180)...)
		if !slices.Equal(c.ids, want) {
			t.Fatalf("delivered %d, want %d", len(c.ids), len(want))
		}
		n.check(t)
	})
}

// A block gossip delivered, and the follower dropped, is fetched again; a
// synced block is not fetched by gossip afterwards.
func TestSyncBlocksAndGossipDedup(t *testing.T) {
	n := newJavaNode(t, mainChain[:base+1], base)
	other := newJavaNode(t, mainChain[:base+4], base)
	blocks := make(chan BlockEvent, 4)
	m := syncManager(t, Config{OnBlock: func(e BlockEvent) { blocks <- e }})
	p := dialJava(t, m, n)
	n.setChain(mainChain[:base+4])
	n.announce(base + 2)
	recv(t, blocks, "gossiped block") // and lost by the follower
	c := &collector{t: t}
	if err := m.SyncBlocks(context.Background(), summary(), c.deliver); err != nil {
		t.Fatal(err)
	}
	c.want(mainChain, base+1, base+3)
	q := dialJava(t, m, other)
	other.announce(base + 3)
	for deadline := time.Now().Add(5 * time.Second); q.Stats().BlockInvReceived == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("no inventory")
		}
	}
	if q.Stats().BlocksFetched != 0 || p.Err() != nil {
		t.Fatalf("refetched: %+v", q.Stats())
	}
	n.check(t)
}

func TestSyncBlocksIsNotSilence(t *testing.T) {
	n := newJavaNode(t, mainChain[:base+251], base+250)
	m := syncManager(t, Config{SilenceTimeout: 150 * time.Millisecond})
	p := dialJava(t, m, n)
	c := &collector{t: t, then: func(int) { time.Sleep(200 * time.Millisecond) }}
	if err := m.SyncBlocks(context.Background(), summary(), c.deliver); err != nil {
		t.Fatal(err)
	}
	c.want(mainChain, base+1, base+250)
	if p.Err() != nil {
		t.Fatalf("peer dropped: %v", p.Err())
	}
}

func TestSyncBlocksStops(t *testing.T) {
	stalled := func(t *testing.T) (*Manager, *Peer, *javaNode) {
		n := newJavaNode(t, mainChain[:base+11], base+10)
		n.mute = true
		m := syncManager(t, Config{})
		return m, dialJava(t, m, n), n
	}
	run := func(m *Manager, ctx context.Context, deliver func([]*core.Block) error) <-chan error {
		done := make(chan error, 1)
		go func() { done <- m.SyncBlocks(ctx, summary(), deliver) }()
		return done
	}
	waitSync := func(p *Peer) {
		for p.Stats().ChainSyncRounds == 0 {
			time.Sleep(time.Millisecond)
		}
	}
	t.Run("cancel", func(t *testing.T) {
		m, p, _ := stalled(t)
		ctx, cancel := context.WithCancel(context.Background())
		done := run(m, ctx, nil)
		waitSync(p)
		start := time.Now()
		cancel()
		if err := recv(t, done, "return"); !errors.Is(err, context.Canceled) || time.Since(start) > time.Second {
			t.Fatalf("%v", err)
		}
		recv(t, p.Done(), "muted peer to be dropped")
	})
	t.Run("close", func(t *testing.T) {
		m, p, _ := stalled(t)
		done := run(m, context.Background(), nil)
		waitSync(p)
		m.Close()
		if err := recv(t, done, "return"); !errors.Is(err, errClosed) {
			t.Fatalf("%v", err)
		}
	})
	t.Run("deliver error", func(t *testing.T) {
		n := newJavaNode(t, mainChain[:base+251], base+250)
		m := syncManager(t, Config{})
		p := dialJava(t, m, n)
		boom := errors.New("boom")
		calls := 0
		err := recv(t, run(m, context.Background(), func([]*core.Block) error { calls++; return boom }), "return")
		if err != boom || calls != 1 {
			t.Fatalf("%v after %d calls", err, calls)
		}
		recv(t, p.Done(), "muted peer to be dropped")
		n.check(t)
	})
	t.Run("arguments and peers", func(t *testing.T) {
		m := syncManager(t, Config{})
		for _, s := range [][]tron.BlockID{nil, mainChain.ids(0, 30), {mainChain[2].id, mainChain[1].id}} {
			if err := m.SyncBlocks(context.Background(), s, nil); !errors.Is(err, errSyncSummary) {
				t.Fatalf("%d ids: %v", len(s), err)
			}
		}
		if err := m.SyncBlocks(context.Background(), summary(), nil); !errors.Is(err, ErrNoSyncPeer) {
			t.Fatal(err)
		}
	})
}

// Lies end the session with the peer, and only a few peers are tried.
func TestSyncBlocksForgedReplies(t *testing.T) {
	msg := func(ids ...tron.BlockID) (out []*core.ChainInventory_BlockId) {
		for _, id := range ids {
			out = append(out, &core.ChainInventory_BlockId{Hash: id.Bytes(), Number: int64(id.Height())})
		}
		return out
	}
	forged := mainChain.grow(base+1, base+5, 2)
	for name, reply := range map[string]func([]tron.BlockID) []*core.ChainInventory_BlockId{
		"empty":            func([]tron.BlockID) []*core.ChainInventory_BlockId { return nil },
		"skips a height":   func(ids []tron.BlockID) []*core.ChainInventory_BlockId { return msg(ids[0], ids[2]) },
		"unknown start":    func(ids []tron.BlockID) []*core.ChainInventory_BlockId { return msg(ids[1:]...) },
		"too many":         func([]tron.BlockID) []*core.ChainInventory_BlockId { return msg(mainChain.ids(base, base+2001)...) },
		"nothing, falsely": func(ids []tron.BlockID) []*core.ChainInventory_BlockId { return msg(ids[0]) },
		"wrong number": func(ids []tron.BlockID) []*core.ChainInventory_BlockId {
			out := msg(ids...)
			out[1].Number++
			return out
		},
		"blocks not as listed": func(ids []tron.BlockID) []*core.ChainInventory_BlockId {
			return msg(ids[0], forged[base+1].id)
		},
	} {
		t.Run(name, func(t *testing.T) {
			m := syncManager(t, Config{syncReplyTimeout: time.Second, syncBlockTimeout: 100 * time.Millisecond})
			var peers []*Peer
			for range maxSyncPeers + 1 {
				n := newJavaNode(t, mainChain[:base+11], base+10)
				n.reply = reply
				if name == "blocks not as listed" {
					// The fake serves its own block for the forged id.
					c := slices.Clone(n.chain)
					n.reply = func(ids []tron.BlockID) []*core.ChainInventory_BlockId {
						c[base+1].id = forged[base+1].id
						n.chain = c
						return reply(ids)
					}
				}
				peers = append(peers, dialJava(t, m, n))
			}
			err := m.SyncBlocks(context.Background(), summary(), func([]*core.Block) error {
				t.Error("delivered")
				return nil
			})
			if !errors.Is(err, ErrSyncFailed) {
				t.Fatal(err)
			}
			time.Sleep(20 * time.Millisecond)
			if left := len(m.Peers()); left != 1 {
				t.Fatalf("%d of %d peers left", left, len(peers))
			}
		})
	}
}
