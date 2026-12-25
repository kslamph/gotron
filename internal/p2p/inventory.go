package p2p

import (
	"sync"
	"time"

	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

const (
	maxAnnouncers = 8
	// Request batch caps (java-tron MAX_TRX_FETCH_PER_PEER / MAX_BLOCK_FETCH_PER_PEER).
	maxTrxFetch   = 1000
	maxBlockFetch = 100
)

type invKey struct {
	typ  core.Inventory_InventoryType
	hash [32]byte
}

type invItem struct {
	done       bool
	owner      *Peer // outstanding request, if any
	deadline   time.Time
	announcers []*Peer
	asked      []*Peer // java-tron rejects a second fetch of a hash from one peer
}

type fetchBatch struct {
	peer *Peer
	typ  core.Inventory_InventoryType
	ids  [][]byte
}

// tracker deduplicates inventory across peers: one outstanding fetch per hash,
// falling back to another announcer on timeout or disconnect. The seen set is
// a bounded FIFO.
type tracker struct {
	mu      sync.Mutex
	items   map[invKey]*invItem
	pending map[invKey]*invItem // not yet delivered
	ring    []invKey
	pos     int
	timeout time.Duration
}

func newTracker(capacity int, timeout time.Duration) *tracker {
	return &tracker{
		items:   make(map[invKey]*invItem),
		pending: make(map[invKey]*invItem),
		ring:    make([]invKey, 0, capacity),
		timeout: timeout,
	}
}

func (t *tracker) insertLocked(k invKey) *invItem {
	if len(t.ring) < cap(t.ring) {
		t.ring = append(t.ring, k)
	} else {
		old := t.ring[t.pos]
		delete(t.items, old)
		delete(t.pending, old)
		t.ring[t.pos] = k
		t.pos = (t.pos + 1) % cap(t.ring)
	}
	it := new(invItem)
	t.items[k] = it
	return it
}

func (t *tracker) assignLocked(it *invItem, p *Peer, now time.Time) {
	it.owner, it.deadline = p, now.Add(t.timeout)
	it.asked = append(it.asked, p)
}

// announce records that p has the hashes and returns those p should be asked for.
func (t *tracker) announce(p *Peer, typ core.Inventory_InventoryType, ids [][32]byte) (fetch [][]byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	for _, id := range ids {
		k := invKey{typ, id}
		it := t.items[k]
		if it == nil {
			it = t.insertLocked(k)
			t.pending[k] = it
		}
		if it.done {
			continue
		}
		if len(it.announcers) < maxAnnouncers && !contains(it.announcers, p) {
			it.announcers = append(it.announcers, p)
		}
		if it.owner == nil && !contains(it.asked, p) {
			t.assignLocked(it, p, now)
			fetch = append(fetch, append([]byte(nil), id[:]...))
		}
	}
	return fetch
}

func (t *tracker) wantedLocked(p *Peer, k invKey) *invItem {
	it := t.items[k]
	if it == nil || it.done || !contains(it.asked, p) {
		return nil
	}
	return it
}

// wanted reports whether deliver would accept the hash, without recording it.
func (t *tracker) wanted(p *Peer, typ core.Inventory_InventoryType, id [32]byte) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.wantedLocked(p, invKey{typ, id}) != nil
}

// reject releases the requests p answered with bad data and returns where to ask
// next. The hashes stay undelivered and p is not asked again. Only these hashes
// are looked at, so a peer sending bad data cannot make every call scan pending.
func (t *tracker) reject(p *Peer, typ core.Inventory_InventoryType, ids ...[32]byte) []fetchBatch {
	t.mu.Lock()
	defer t.mu.Unlock()
	items := make(map[invKey]*invItem, len(ids))
	for _, id := range ids {
		k := invKey{typ, id}
		if it := t.wantedLocked(p, k); it != nil {
			it.announcers = remove(it.announcers, p)
			if it.owner == p {
				it.owner = nil
			}
			items[k] = it
		}
	}
	return t.reassignLocked(items, time.Now())
}

// deliver reports whether data for hash was requested from p and is new.
func (t *tracker) deliver(p *Peer, typ core.Inventory_InventoryType, id [32]byte) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	k := invKey{typ, id}
	it := t.wantedLocked(p, k)
	if it == nil {
		return false
	}
	it.done, it.owner, it.announcers, it.asked = true, nil, nil, nil
	delete(t.pending, k)
	return true
}

// claim records that p is being asked for the hashes outside gossip, so that
// gossip does not ask it for them again.
func (t *tracker) claim(p *Peer, typ core.Inventory_InventoryType, ids []tron.BlockID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, id := range ids {
		if it := t.items[invKey{typ, id}]; it != nil && !it.done && !contains(it.asked, p) {
			it.asked = append(it.asked, p)
		}
	}
}

// markSeen stops a locally originated hash from being fetched back.
func (t *tracker) markSeen(typ core.Inventory_InventoryType, id [32]byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	k := invKey{typ, id}
	it := t.items[k]
	if it == nil {
		it = t.insertLocked(k)
	}
	it.done, it.owner = true, nil
	delete(t.pending, k)
}

// drop forgets a disconnected peer and reassigns its outstanding requests.
func (t *tracker) drop(p *Peer) []fetchBatch {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, it := range t.pending {
		it.announcers = remove(it.announcers, p)
		if it.owner == p {
			it.owner = nil
		}
	}
	return t.reassignLocked(t.pending, time.Now())
}

// sweep moves timed-out requests to another announcer.
func (t *tracker) sweep(now time.Time) []fetchBatch {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, it := range t.pending {
		if it.owner != nil && now.After(it.deadline) {
			it.owner = nil
		}
	}
	return t.reassignLocked(t.pending, now)
}

func (t *tracker) reassignLocked(items map[invKey]*invItem, now time.Time) []fetchBatch {
	type dest struct {
		p   *Peer
		typ core.Inventory_InventoryType
	}
	byDest := map[dest][][]byte{}
	for k, it := range items {
		if it.owner != nil {
			continue
		}
		for _, p := range it.announcers {
			d := dest{p, k.typ}
			limit := maxTrxFetch
			if k.typ == core.Inventory_BLOCK {
				limit = maxBlockFetch
			}
			if contains(it.asked, p) || len(byDest[d]) >= limit {
				continue
			}
			t.assignLocked(it, p, now)
			byDest[d] = append(byDest[d], append([]byte(nil), k.hash[:]...))
			break
		}
	}
	out := make([]fetchBatch, 0, len(byDest))
	for d, ids := range byDest {
		out = append(out, fetchBatch{d.p, d.typ, ids})
	}
	return out
}

func contains(s []*Peer, p *Peer) bool {
	for _, q := range s {
		if q == p {
			return true
		}
	}
	return false
}

func remove(s []*Peer, p *Peer) []*Peer {
	for i, q := range s {
		if q == p {
			return append(s[:i:i], s[i+1:]...)
		}
	}
	return s
}
