package p2p

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/kslamph/gotron/pb/core"
	pbp2p "github.com/kslamph/gotron/pb/p2p"
	"github.com/kslamph/gotron/pkg/tron"
)

const (
	sendQueueLen = 256
	writeTimeout = 10 * time.Second
	// TransactionsMessage batches are split above this size, as java-tron does.
	trxBatchBytes = 1_000_000
	// SYNC_BLOCK_CHAIN and block fetches are each limited to 3/s.
	syncRetryGap = 500 * time.Millisecond
)

var (
	errPongTimeout = errors.New("p2p: ping timeout")
	errSilent      = errors.New("p2p: peer announces nothing")
	errSendQueue   = errors.New("p2p: send queue full")
	errClosed      = errors.New("p2p: closed")
)

// Owners of a peer's single outstanding SYNC_BLOCK_CHAIN slot (Peer.chain).
const (
	chainIdle    int32 = iota
	chainGenesis       // a HeadGenesisSync request awaits its reply
	chainSession       // a SyncBlocks session owns the slot
)

// PeerStats counts traffic on one connection.
type PeerStats struct {
	PingsSent, PongsReceived, PingsReceived uint64
	TxInvReceived, BlockInvReceived         uint64 // hashes announced
	TxFetched, BlocksFetched                uint64 // hashes requested
	TxReceived, BlocksReceived              uint64 // accepted deliveries
	Unsolicited                             uint64
	Rejected                                uint64 // deliveries that failed a Config check
	ServedTx                                uint64
	ThrottledFetches                        uint64 // FETCH_INV_DATA requests dropped over budget
	ChainSyncRounds                         uint64
	SyncRequestsReceived                    uint64 // SYNC_BLOCK_CHAIN from the peer
}

type peerCounters struct {
	pingsSent, pongsRecv, pingsRecv, txInv, blockInv atomic.Uint64
	txFetch, blockFetch, txRecv, blockRecv           atomic.Uint64
	unsolicited, servedTx, syncRounds, throttled     atomic.Uint64
	syncReqs, rejected                               atomic.Uint64
}

// Peer is an established connection.
type Peer struct {
	m       *Manager
	t       *transport
	addr    string
	inbound bool
	hello   *core.HelloMessage
	state   ChainState // the peer's head and solid at handshake
	since   time.Time

	send      chan []byte
	done      chan struct{}
	closeOnce sync.Once
	err       error // set before done is closed

	awaitingPong atomic.Int64 // unix nanos of the unanswered ping, or 0
	lastInv      atomic.Int64 // unix nanos of the last INVENTORY
	chain        atomic.Int32 // who may have a SYNC_BLOCK_CHAIN outstanding
	session      atomic.Pointer[syncSession]
	sync         peerSync
	knownHead    atomic.Uint64 // highest block height the peer has claimed
	stats        peerCounters

	serveIDs, serveBytes bucket // used by the read loop only
}

// Addr returns the remote address.
func (p *Peer) Addr() string { return p.addr }

// State returns the head and solid block the peer reported at handshake.
func (p *Peer) State() ChainState { return p.state }

// Hello returns the peer's chain HELLO.
func (p *Peer) Hello() *core.HelloMessage { return p.hello }

// Done is closed when the connection ends.
func (p *Peer) Done() <-chan struct{} { return p.done }

// Err returns why the connection ended; valid after Done is closed.
func (p *Peer) Err() error {
	select {
	case <-p.done:
		return p.err
	default:
		return nil
	}
}

// Stats returns a snapshot of the counters.
func (p *Peer) Stats() PeerStats {
	c := &p.stats
	return PeerStats{
		PingsSent: c.pingsSent.Load(), PongsReceived: c.pongsRecv.Load(), PingsReceived: c.pingsRecv.Load(),
		TxInvReceived: c.txInv.Load(), BlockInvReceived: c.blockInv.Load(),
		TxFetched: c.txFetch.Load(), BlocksFetched: c.blockFetch.Load(),
		TxReceived: c.txRecv.Load(), BlocksReceived: c.blockRecv.Load(),
		Unsolicited: c.unsolicited.Load(), ServedTx: c.servedTx.Load(), ChainSyncRounds: c.syncRounds.Load(),
		ThrottledFetches:     c.throttled.Load(),
		SyncRequestsReceived: c.syncReqs.Load(),
		Rejected:             c.rejected.Load(),
	}
}

// codeVersion is the version string of the peer's HELLO, cut short because the
// peer chooses it. Log it with %q.
func (p *Peer) codeVersion() string {
	v := p.hello.GetCodeVersion()
	return string(v[:min(len(v), 64)])
}

// summary describes the connection for the log line written when it ends.
func (p *Peer) summary() string {
	s := p.Stats()
	return fmt.Sprintf("age=%s code=%q head=%d txinv=%d blockinv=%d pongs=%d syncreq=%d rejected=%d",
		time.Since(p.since).Round(100*time.Millisecond), p.codeVersion(), p.state.Head.Height(),
		s.TxInvReceived, s.BlockInvReceived, s.PongsReceived, s.SyncRequestsReceived, s.Rejected)
}

// Close tells the peer we are quitting and closes the connection.
func (p *Peer) Close() {
	p.enqueue(MsgDisconnect, &pbp2p.P2PDisconnectMessage{Reason: pbp2p.DisconnectReason_PEER_QUITING})
	p.enqueueRaw(nil) // flush marker: the writer closes after the disconnect
	select {
	case <-p.done:
	case <-time.After(time.Second):
		p.fail(errClosed)
	}
}

func (p *Peer) fail(err error) {
	p.closeOnce.Do(func() {
		p.err = err
		close(p.done)
		p.t.conn.Close()
	})
}

func (p *Peer) enqueueRaw(msg []byte) {
	select {
	case <-p.done:
	case p.send <- msg:
	default:
		p.fail(errSendQueue)
	}
}

func (p *Peer) enqueue(typ byte, body proto.Message) {
	b, err := encodeMsg(typ, body)
	if err != nil {
		p.fail(err)
		return
	}
	p.enqueueRaw(b)
}

func (p *Peer) writeLoop() {
	for {
		select {
		case <-p.done:
			return
		case msg := <-p.send:
			if msg == nil {
				p.fail(errClosed)
				return
			}
			p.t.conn.SetWriteDeadline(time.Now().Add(writeTimeout))
			if err := p.t.write(msg); err != nil {
				p.fail(err)
				return
			}
		}
	}
}

// keepAlive pings on a fixed cadence: java-tron only pings after 20s without
// sending, and drops a connection it has not read from for 60s.
func (p *Peer) keepAlive(interval, timeout, silence time.Duration) {
	ping := time.NewTicker(interval)
	defer ping.Stop()
	every := min(timeout/4, time.Second)
	if silence > 0 {
		every = min(every, silence/4)
	}
	check := time.NewTicker(every)
	defer check.Stop()
	for {
		select {
		case <-p.done:
			return
		case now := <-ping.C:
			if p.awaitingPong.CompareAndSwap(0, now.UnixNano()) {
				p.stats.pingsSent.Add(1)
				p.enqueue(MsgPing, &pbp2p.KeepAliveMessage{Timestamp: now.UnixMilli()})
			}
		case now := <-check.C:
			if at := p.awaitingPong.Load(); at != 0 && now.UnixNano()-at > int64(timeout) {
				p.fail(errPongTimeout)
				return
			}
			// A syncing peer announces nothing; the session has its own timeouts.
			if silence > 0 && p.chain.Load() != chainSession && now.UnixNano()-p.lastInv.Load() > int64(silence) {
				p.fail(errSilent)
				return
			}
		}
	}
}

func (p *Peer) readLoop(idle time.Duration) {
	for {
		p.t.conn.SetReadDeadline(time.Now().Add(idle))
		msg, err := p.t.read()
		if err == nil {
			err = p.handle(msg)
		}
		if err != nil {
			p.fail(err)
			return
		}
	}
}

func unmarshal(msg []byte, m proto.Message) error {
	if err := proto.Unmarshal(msg[1:], m); err != nil {
		return fmt.Errorf("%w: type %#02x: %v", ErrBadFrame, msg[0], err)
	}
	return nil
}

func (p *Peer) handle(msg []byte) error {
	switch msg[0] {
	case MsgPing:
		p.stats.pingsRecv.Add(1)
		p.enqueue(MsgPong, &pbp2p.KeepAliveMessage{Timestamp: time.Now().UnixMilli()})
	case MsgPong:
		p.stats.pongsRecv.Add(1)
		p.awaitingPong.Store(0)
	case MsgDisconnect, MsgChainDisconnect:
		return parseDisconnect(msg)
	case MsgInventory:
		return p.onInventory(msg)
	case MsgBlock:
		return p.onBlock(msg[1:])
	case MsgTransactions:
		return p.onTransactions(msg[1:])
	case MsgFetchInvData:
		return p.onFetch(msg)
	case MsgSyncBlockChain:
		return p.onSyncRequest(msg)
	case MsgChainInventory:
		return p.onChainInventory(msg)
	default:
		// PBFT and unknown types are ignored without logging: peers control the rate.
	}
	return nil
}

func parseInventory(msg []byte) (core.Inventory_InventoryType, [][32]byte, error) {
	var inv core.Inventory
	if err := unmarshal(msg, &inv); err != nil {
		return 0, nil, err
	}
	if inv.Type != core.Inventory_TRX && inv.Type != core.Inventory_BLOCK {
		return 0, nil, fmt.Errorf("%w: inventory type %d", ErrBadFrame, inv.Type)
	}
	ids := make([][32]byte, len(inv.Ids))
	for i, id := range inv.Ids {
		if len(id) != 32 {
			return 0, nil, fmt.Errorf("%w: inventory hash length %d", ErrBadFrame, len(id))
		}
		copy(ids[i][:], id)
	}
	return inv.Type, ids, nil
}

func (p *Peer) onInventory(msg []byte) error {
	typ, ids, err := parseInventory(msg)
	if err != nil {
		return err
	}
	p.lastInv.Store(time.Now().UnixNano())
	if typ == core.Inventory_TRX {
		p.stats.txInv.Add(uint64(len(ids)))
	} else {
		p.stats.blockInv.Add(uint64(len(ids)))
		for _, id := range ids {
			p.noteKnownHead(tron.BlockID(id).Height())
		}
	}
	p.fetch(typ, p.m.inv.announce(p, typ, ids))
	return nil
}

func (p *Peer) fetch(typ core.Inventory_InventoryType, ids [][]byte) {
	limit, counter := maxTrxFetch, &p.stats.txFetch
	if typ == core.Inventory_BLOCK {
		limit, counter = maxBlockFetch, &p.stats.blockFetch
	}
	for len(ids) > 0 {
		n := min(len(ids), limit)
		counter.Add(uint64(n))
		p.enqueue(MsgFetchInvData, &core.Inventory{Type: typ, Ids: ids[:n]})
		ids = ids[n:]
	}
}

func (p *Peer) onBlock(body []byte) error {
	raw, err := blockRawData(body)
	if err != nil {
		return err
	}
	block := new(core.Block)
	if err := proto.Unmarshal(body, block); err != nil {
		return fmt.Errorf("%w: block: %v", ErrBadFrame, err)
	}
	num := block.GetBlockHeader().GetRawData().GetNumber()
	if num < 0 {
		return fmt.Errorf("%w: block number %d", ErrBadFrame, num)
	}
	id := tron.NewBlockID(uint64(num), sha256Of(raw))
	if s := p.session.Load(); s != nil && s.takeBlock(id, block) {
		p.stats.blockRecv.Add(1)
		return nil
	}
	if check := p.m.cfg.CheckBlock; check != nil && p.m.inv.wanted(p, core.Inventory_BLOCK, id) {
		if check(block, id) != nil {
			p.stats.rejected.Add(1)
			p.m.refetch(p.m.inv.reject(p, core.Inventory_BLOCK, id))
			return nil
		}
	}
	if !p.m.inv.deliver(p, core.Inventory_BLOCK, id) {
		p.stats.unsolicited.Add(1)
		return nil
	}
	p.stats.blockRecv.Add(1)
	p.m.noteHead(id)
	emit(p.m, p.m.blocks, BlockEvent{Peer: p.addr, ID: id, Block: block})
	return nil
}

func (p *Peer) onTransactions(body []byte) error {
	raws, err := bytesFields(body, 1)
	if err != nil {
		return err
	}
	ev := &TxEvent{Peer: p.addr}
	var rejected [][32]byte // asked for again together: one request per peer
	for _, raw := range raws {
		id, err := txID(raw)
		if err != nil {
			return err
		}
		if !p.m.inv.wanted(p, core.Inventory_TRX, id) {
			p.stats.unsolicited.Add(1)
			continue
		}
		tx := new(core.Transaction)
		if err := proto.Unmarshal(raw, tx); err != nil {
			return fmt.Errorf("%w: transaction: %v", ErrBadFrame, err)
		}
		if check := p.m.cfg.CheckTransaction; check != nil && check(tx) != nil {
			p.stats.rejected.Add(1)
			rejected = append(rejected, id)
			continue
		}
		if !p.m.inv.deliver(p, core.Inventory_TRX, id) {
			p.stats.unsolicited.Add(1)
			continue
		}
		p.stats.txRecv.Add(1)
		ev.IDs = append(ev.IDs, id.TxID())
		ev.Txs = append(ev.Txs, tx)
	}
	if len(rejected) > 0 {
		p.m.refetch(p.m.inv.reject(p, core.Inventory_TRX, rejected...))
	}
	if len(ev.Txs) > 0 {
		emit(p.m, p.m.txs, *ev)
	}
	return nil
}

// onFetch serves our own broadcasts. Blocks are never announced, so never served.
func (p *Peer) onFetch(msg []byte) error {
	typ, ids, err := parseInventory(msg)
	if err != nil {
		return err
	}
	if typ != core.Inventory_TRX {
		p.m.logf("%s: ignoring block fetch of %d ids", p.addr, len(ids))
		return nil
	}
	now := time.Now()
	// Charged before any lookup, so unknown and repeated ids cost the same.
	if len(ids) > maxTrxFetch || !p.serveIDs.take(now, len(ids), serveIDRate, serveIDBurst) {
		p.stats.throttled.Add(1)
		return nil
	}
	var found []*core.Transaction
	var sizes []int
	total, unknown := 0, 0
	seen := make(map[[32]byte]bool, len(ids))
	for _, id := range ids {
		if seen[id] {
			continue
		}
		seen[id] = true
		tx := p.m.outbound.get(id)
		if tx == nil {
			unknown++
			continue
		}
		n := proto.Size(tx)
		found, sizes, total = append(found, tx), append(sizes, n), total+n
	}
	if unknown > 0 {
		p.m.logf("%s: fetch of %d unknown txs", p.addr, unknown)
	}
	if !p.serveBytes.take(now, total, serveByteRate, serveByteBurst) {
		p.stats.throttled.Add(1)
		return nil
	}
	start, size := 0, 0
	for i := range found {
		if size += sizes[i]; size > trxBatchBytes || i == len(found)-1 {
			p.stats.servedTx.Add(uint64(i + 1 - start))
			p.enqueue(MsgTransactions, &core.Transactions{Transactions: found[start : i+1]})
			start, size = i+1, 0
		}
	}
	return nil
}

// onSyncRequest answers with the peer's own last summary block and nothing
// after it, which tells it there is nothing to sync from us.
func (p *Peer) onSyncRequest(msg []byte) error {
	var req core.BlockInventory
	if err := unmarshal(msg, &req); err != nil {
		return err
	}
	if len(req.Ids) == 0 {
		return fmt.Errorf("%w: empty SYNC_BLOCK_CHAIN", ErrBadFrame)
	}
	p.stats.syncReqs.Add(1)
	last := req.Ids[len(req.Ids)-1]
	p.enqueue(MsgChainInventory, &core.ChainInventory{
		Ids: []*core.ChainInventory_BlockId{{Hash: last.Hash, Number: last.Number}},
	})
	return nil
}

// requestChain keeps at most one request outstanding.
func (p *Peer) requestChain(from tron.BlockID) {
	if !p.chain.CompareAndSwap(chainIdle, chainGenesis) {
		return
	}
	if from.Height() < p.sync.lastHeight.Load() { // a session has moved on
		p.chain.Store(chainIdle)
		return
	}
	p.sync.lastSync.Store(uint64(time.Now().UnixNano()))
	p.stats.syncRounds.Add(1)
	p.enqueue(MsgSyncBlockChain, &core.BlockInventory{
		Ids:  []*core.BlockInventory_BlockId{{Hash: from.Bytes(), Number: int64(from.Height())}},
		Type: core.BlockInventory_SYNC,
	})
}
