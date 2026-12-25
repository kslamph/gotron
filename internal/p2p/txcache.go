package p2p

import (
	"sync"
	"time"

	"github.com/kslamph/gotron/pb/core"
)

// txCache holds recently broadcast transactions for FETCH_INV_DATA, bounded by
// count (FIFO) and age.
type txCache struct {
	mu   sync.Mutex
	m    map[[32]byte]cachedTx
	ring [][32]byte
	pos  int
	ttl  time.Duration
}

type cachedTx struct {
	tx *core.Transaction
	at time.Time
}

func newTxCache(capacity int, ttl time.Duration) *txCache {
	return &txCache{m: make(map[[32]byte]cachedTx), ring: make([][32]byte, 0, capacity), ttl: ttl}
}

func (c *txCache) put(id [32]byte, tx *core.Transaction) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.m[id]; !ok {
		if len(c.ring) < cap(c.ring) {
			c.ring = append(c.ring, id)
		} else {
			delete(c.m, c.ring[c.pos])
			c.ring[c.pos] = id
			c.pos = (c.pos + 1) % cap(c.ring)
		}
	}
	c.m[id] = cachedTx{tx, time.Now()}
}

func (c *txCache) get(id [32]byte) *core.Transaction {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.m[id]
	if !ok || time.Since(e.at) > c.ttl {
		return nil
	}
	return e.tx
}
