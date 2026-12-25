package p2p

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

// java-tron limits (NetConstants).
const (
	maxSummaryIDs = 30    // MAX_SYNC_CHAIN_IDS
	maxChainIDs   = 2001  // SYNC_FETCH_BATCH_NUM + 1
	syncedCache   = 10000 // SYNC_BLOCK_ID_CACHE_SIZE
)

const (
	maxSyncPeers = 3 // peers tried per SyncBlocks call
	// maxIdleReplies bounds consecutive replies that hold nothing new.
	maxIdleReplies = 3
)

var (
	// ErrNoSyncPeer means no connected peer could be asked.
	ErrNoSyncPeer = errors.New("p2p: no peer to sync from")
	// ErrSyncFailed means every peer tried failed.
	ErrSyncFailed  = errors.New("p2p: block sync failed")
	errSyncSummary = errors.New("p2p: sync summary needs 1..30 ids, oldest first")
	errSyncDropped = errors.New("p2p: peer dropped in block sync")
)

// deliverError carries an error from the caller's deliver func, which ends the
// sync without trying another peer.
type deliverError struct{ err error }

func (e deliverError) Error() string { return e.err.Error() }

// peerSync is what the remote remembers about our syncing, so it lasts as long
// as the connection. All but the atomics belong to the holder of Peer.chain.
type peerSync struct {
	// lastHeight is the last id of the peer's latest chain reply. java-tron
	// drops us if a later request ends below it.
	lastHeight atomic.Uint64
	lastSync   atomic.Uint64 // unix nanos of the last SYNC_BLOCK_CHAIN
	lastFetch  atomic.Uint64 // unix nanos of the last block FETCH_INV_DATA
	// fetched holds the hashes sync-fetched from this peer: java-tron drops a
	// peer that asks for one twice.
	fetched map[tron.BlockID]bool
	ring    []tron.BlockID
	pos     int
}

func (s *peerSync) addFetched(id tron.BlockID) {
	if s.fetched == nil {
		s.fetched = make(map[tron.BlockID]bool)
	}
	if len(s.ring) < syncedCache {
		s.ring = append(s.ring, id)
	} else {
		delete(s.fetched, s.ring[s.pos])
		s.ring[s.pos] = id
		s.pos = (s.pos + 1) % syncedCache
	}
	s.fetched[id] = true
}

type syncedBlock struct {
	id    tron.BlockID
	block *core.Block
}

// syncSession is what the read loop may hand to a running sync. Each expected
// message is accepted once, so the channel sends never block.
type syncSession struct {
	mu      sync.Mutex
	wantInv bool
	want    map[tron.BlockID]bool
	inv     chan *core.ChainInventory
	blocks  chan syncedBlock
}

func newSyncSession() *syncSession {
	return &syncSession{
		inv:    make(chan *core.ChainInventory, 1),
		blocks: make(chan syncedBlock, maxBlockFetch),
	}
}

func (s *syncSession) expectInventory() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.wantInv = true
}

func (s *syncSession) takeInventory(inv *core.ChainInventory) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.wantInv {
		return false
	}
	s.wantInv = false
	s.inv <- inv
	return true
}

func (s *syncSession) expectBlocks(ids []tron.BlockID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.want = make(map[tron.BlockID]bool, len(ids))
	for _, id := range ids {
		s.want[id] = true
	}
}

func (s *syncSession) takeBlock(id tron.BlockID, b *core.Block) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.want[id] {
		return false
	}
	delete(s.want, id)
	s.blocks <- syncedBlock{id, b}
	return true
}

// syncCall is the state of one SyncBlocks call, carried across peers.
type syncCall struct {
	summary   []tron.BlockID // ours, extended with what was delivered
	delivered map[tron.BlockID]bool
	deliver   func([]*core.Block) error
}

// extend records ids, consecutive blocks of the peer's chain that we now have.
func (c *syncCall) extend(ids []tron.BlockID) {
	from := ids[0].Height()
	s := slices.DeleteFunc(c.summary, func(id tron.BlockID) bool { return id.Height() >= from })
	s = append(s, ids...)
	// Keep the oldest id: it is the one least likely to leave a peer's main
	// chain, and java-tron drops us if our first id is not on it.
	if len(s) > maxSummaryIDs {
		s = append(s[:1], s[len(s)-maxSummaryIDs+1:]...)
	}
	c.summary = s
}

// SyncBlocks implements follower.BlockSyncer: it pulls the blocks that follow
// the newest summary block a peer knows with SYNC_BLOCK_CHAIN and
// FETCH_INV_DATA, using one outbound peer at a time, and returns nil once that
// peer has nothing newer, which also makes it resume gossip to us. A peer that
// fails while it may have stopped gossiping is disconnected. Blocks are checked
// against their ids only, like gossiped ones.
func (m *Manager) SyncBlocks(ctx context.Context, summary []tron.BlockID, deliver func([]*core.Block) error) error {
	if len(summary) == 0 || len(summary) > maxSummaryIDs {
		return errSyncSummary
	}
	for i := 1; i < len(summary); i++ {
		if summary[i].Height() <= summary[i-1].Height() {
			return errSyncSummary
		}
	}
	c := &syncCall{summary: slices.Clone(summary), delivered: make(map[tron.BlockID]bool), deliver: deliver}
	tried := make(map[*Peer]bool)
	var last error
	for range maxSyncPeers {
		if err := m.syncAborted(ctx); err != nil {
			return err
		}
		p := m.claimSyncPeer(c.summary, tried)
		if p == nil {
			break
		}
		tried[p] = true
		err := m.syncFrom(ctx, p, c)
		if err == nil {
			return nil
		}
		var de deliverError
		if errors.As(err, &de) {
			return de.err
		}
		m.logf("%s: block sync: %v", p.addr, err)
		last = err
	}
	if err := m.syncAborted(ctx); err != nil {
		return err
	}
	if last == nil {
		return ErrNoSyncPeer
	}
	return fmt.Errorf("%w: %w", ErrSyncFailed, last)
}

// syncAborted reports whether the call must end whatever the peer does.
func (m *Manager) syncAborted(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return errClosed
	}
	return nil
}

// claimSyncPeer takes the chain request slot of the untried outbound peer with
// the highest known head that can be asked about summary.
func (m *Manager) claimSyncPeer(summary []tron.BlockID, tried map[*Peer]bool) *Peer {
	first, tip := summary[0].Height(), summary[len(summary)-1].Height()
	peers := m.Peers()
	slices.SortFunc(peers, func(a, b *Peer) int { return cmp.Compare(b.knownHead.Load(), a.knownHead.Load()) })
	for _, p := range peers {
		if p.inbound || tried[p] || p.Err() != nil || p.knownHead.Load() < first ||
			uint64(max(p.hello.GetLowestBlockNum(), 0)) > first {
			continue
		}
		if !p.chain.CompareAndSwap(chainIdle, chainSession) {
			continue
		}
		if tip < p.sync.lastHeight.Load() { // asking would get us disconnected
			p.chain.Store(chainIdle)
			continue
		}
		return p
	}
	return nil
}

// syncFrom runs one session with p, whose chain slot the caller claimed.
func (m *Manager) syncFrom(ctx context.Context, p *Peer, c *syncCall) (err error) {
	s := newSyncSession()
	p.session.Store(s)
	// dirty: the peer may have needSyncFromUs set, so it sends us no inventory.
	dirty := false
	had := len(c.delivered)
	defer func() {
		if err != nil && dirty {
			p.fail(fmt.Errorf("%w: %v", errSyncDropped, err))
		}
		p.session.Store(nil)
		// Only after real progress, or a peer that never gossips would
		// survive for as long as it is synced from.
		if len(c.delivered) > had {
			p.lastInv.Store(time.Now().UnixNano())
		}
		p.chain.Store(chainIdle)
	}()
	idle := 0
	for {
		req := &core.BlockInventory{Type: core.BlockInventory_SYNC}
		for _, id := range c.summary {
			req.Ids = append(req.Ids, &core.BlockInventory_BlockId{Hash: id.Bytes(), Number: int64(id.Height())})
		}
		if err := m.pace(ctx, p, &p.sync.lastSync); err != nil {
			return err
		}
		s.expectInventory()
		dirty = true
		p.stats.syncRounds.Add(1)
		p.enqueue(MsgSyncBlockChain, req)

		ids, err := m.awaitChain(ctx, p, s, c.summary)
		if err != nil {
			return err
		}
		if len(ids) == 1 {
			// gotron, and a confused node, echo our tip back. java-tron itself
			// rejects a final reply below the peer's HELLO head.
			if ids[0].Height() < p.state.Head.Height() {
				return fmt.Errorf("nothing after %d, below its head %d", ids[0].Height(), p.state.Head.Height())
			}
			dirty = false
			return nil
		}
		fresh := false
		for chunk := range slices.Chunk(ids[1:], maxBlockFetch) {
			want := make([]tron.BlockID, 0, len(chunk))
			for _, id := range chunk {
				if !c.delivered[id] {
					want = append(want, id)
				}
			}
			if len(want) > 0 {
				fresh = true
				if err := m.syncBatch(ctx, p, s, c, want); err != nil {
					return err
				}
			}
			c.extend(chunk)
		}
		if fresh {
			idle = 0
		} else if idle++; idle >= maxIdleReplies {
			return errors.New("replies hold nothing new")
		}
	}
}

// awaitChain waits for and validates the reply to a request for summary.
func (m *Manager) awaitChain(ctx context.Context, p *Peer, s *syncSession, summary []tron.BlockID) ([]tron.BlockID, error) {
	t := time.NewTimer(m.cfg.syncReplyTimeout)
	defer t.Stop()
	var inv *core.ChainInventory
	select {
	case inv = <-s.inv:
	case <-t.C:
		return nil, errors.New("chain inventory timeout")
	case <-p.done:
		return nil, m.peerGone(p)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if n := len(inv.Ids); n == 0 || n > maxChainIDs || inv.RemainNum < 0 {
		return nil, fmt.Errorf("chain inventory with %d ids, remain %d", n, inv.RemainNum)
	}
	ids := make([]tron.BlockID, len(inv.Ids))
	for i, e := range inv.Ids {
		id, err := chainID(e)
		if err != nil {
			return nil, err
		}
		if i > 0 && id.Height() != ids[i-1].Height()+1 {
			return nil, fmt.Errorf("chain inventory jumps from %d to %d", ids[i-1].Height(), id.Height())
		}
		ids[i] = id
	}
	if !slices.Contains(summary, ids[0]) {
		return nil, fmt.Errorf("chain inventory starts at %d, not an id we sent", ids[0].Height())
	}
	p.noteChainReply(ids[len(ids)-1])
	return ids, nil
}

// syncBatch fetches at most maxBlockFetch blocks from p and delivers them.
func (m *Manager) syncBatch(ctx context.Context, p *Peer, s *syncSession, c *syncCall, want []tron.BlockID) error {
	for _, id := range want {
		if p.sync.fetched[id] {
			return fmt.Errorf("block %d was already fetched from this peer", id.Height())
		}
	}
	if err := m.pace(ctx, p, &p.sync.lastFetch); err != nil {
		return err
	}
	s.expectBlocks(want)
	m.inv.claim(p, core.Inventory_BLOCK, want)
	raw := make([][]byte, len(want))
	for i, id := range want {
		p.sync.addFetched(id)
		raw[i] = id.Bytes()
	}
	p.stats.blockFetch.Add(uint64(len(want)))
	p.enqueue(MsgFetchInvData, &core.Inventory{Type: core.Inventory_BLOCK, Ids: raw})

	got := make(map[tron.BlockID]*core.Block, len(want))
	total := time.NewTimer(m.cfg.syncBatchTimeout)
	defer total.Stop()
	next := time.NewTimer(m.cfg.syncBlockTimeout)
	defer next.Stop()
	for len(got) < len(want) {
		select {
		case b := <-s.blocks:
			got[b.id] = b.block
			p.lastInv.Store(time.Now().UnixNano()) // progress is activity
			next.Reset(m.cfg.syncBlockTimeout)
		case <-next.C:
			return fmt.Errorf("block timeout after %d of %d", len(got), len(want))
		case <-total.C:
			return fmt.Errorf("batch timeout after %d of %d", len(got), len(want))
		case <-p.done:
			return m.peerGone(p)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := m.syncAborted(ctx); err != nil {
		return err
	}
	blocks := make([]*core.Block, len(want))
	for i, id := range want {
		blocks[i] = got[id]
	}
	err := c.deliver(blocks)
	p.lastInv.Store(time.Now().UnixNano())
	if err != nil {
		return deliverError{err}
	}
	// Only now: a block marked seen is never fetched by gossip.
	for _, id := range want {
		c.delivered[id] = true
		m.inv.markSeen(core.Inventory_BLOCK, id)
		m.noteHead(id)
	}
	return nil
}

func (m *Manager) peerGone(p *Peer) error {
	m.mu.Lock()
	closed := m.closed
	m.mu.Unlock()
	if closed {
		return errClosed
	}
	return fmt.Errorf("connection ended: %w", p.Err())
}

// pace holds requests of one kind to p at least syncGap apart.
func (m *Manager) pace(ctx context.Context, p *Peer, last *atomic.Uint64) error {
	if d := time.Until(time.Unix(0, int64(last.Load())).Add(m.cfg.syncGap)); d > 0 {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-t.C:
		case <-p.done:
			return m.peerGone(p)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	last.Store(uint64(time.Now().UnixNano()))
	return m.syncAborted(ctx)
}

func chainID(e *core.ChainInventory_BlockId) (tron.BlockID, error) {
	var id tron.BlockID
	if len(e.GetHash()) != len(id) {
		return id, fmt.Errorf("%w: chain inventory hash length %d", ErrBadFrame, len(e.GetHash()))
	}
	copy(id[:], e.Hash)
	if e.Number < 0 || id.Height() != uint64(e.Number) {
		return id, fmt.Errorf("%w: chain inventory id height %d != number %d", ErrBadFrame, id.Height(), e.Number)
	}
	return id, nil
}

func (p *Peer) noteChainReply(last tron.BlockID) {
	p.sync.lastHeight.Store(last.Height())
	p.noteKnownHead(last.Height())
}

func (p *Peer) noteKnownHead(h uint64) {
	for old := p.knownHead.Load(); h > old; old = p.knownHead.Load() {
		if p.knownHead.CompareAndSwap(old, h) {
			return
		}
	}
}

// onChainInventory hands the reply to a running sync. Otherwise it drives
// HeadGenesisSync: a single-id reply means the peer has cleared
// needSyncFromUs; otherwise ask again from the last id. Only the reply to an
// outstanding request counts, so a peer cannot multiply requests.
func (p *Peer) onChainInventory(msg []byte) error {
	inv := new(core.ChainInventory)
	if err := unmarshal(msg, inv); err != nil {
		return err
	}
	if s := p.session.Load(); s != nil && s.takeInventory(inv) {
		return nil
	}
	if !p.chain.CompareAndSwap(chainGenesis, chainIdle) || len(inv.Ids) == 0 {
		p.m.logf("%s: ignoring chain inventory of %d ids", p.addr, len(inv.Ids))
		return nil
	}
	id, err := chainID(inv.Ids[len(inv.Ids)-1])
	if err != nil {
		return err
	}
	p.noteChainReply(id)
	if len(inv.Ids) > 1 {
		time.AfterFunc(p.m.cfg.syncGap, func() { p.requestChain(id) })
	}
	return nil
}
