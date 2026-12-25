package p2p

import "time"

// Per-peer limits on serving transactions from FETCH_INV_DATA (P2-16). A peer
// fetches each of our broadcasts once, so these sit far above normal use: a
// peer we fail to serve times us out. Requests over budget are dropped.
const (
	serveIDRate    = 500     // requested ids per second
	serveIDBurst   = 4000    // ids
	serveByteRate  = 256_000 // transaction bytes per second
	serveByteBurst = 8_000_000
)

// bucket is a token bucket, full on first use. It is not safe for concurrent
// use.
type bucket struct {
	tokens float64
	last   time.Time
}

func (b *bucket) take(now time.Time, n int, rate, burst float64) bool {
	if b.last.IsZero() {
		b.tokens = burst
	} else {
		b.tokens = min(burst, b.tokens+now.Sub(b.last).Seconds()*rate)
	}
	b.last = now
	if float64(n) > b.tokens {
		return false
	}
	b.tokens -= float64(n)
	return true
}
