package p2p

import (
	"context"
	"errors"
	"math/rand/v2"
	"net"
	"net/netip"
	"sync"
	"time"
)

// Redial delays. java-tron refuses an inbound IP for 60s after a disconnect
// and for an hour after BAD_PROTOCOL / BAD_TX / BAD_BLOCK. Repeated failures
// back off exponentially from the first delay to the cap.
const (
	redialDefault = 65 * time.Second // network errors, doubling
	redialFull    = 5 * time.Minute  // no free slot, doubling
	redialBanned  = 65 * time.Minute
	redialSilent  = 30 * time.Minute // times four each time

	maxRedialDefault = 30 * time.Minute
	maxRedialFull    = 40 * time.Minute
	maxRedialSilent  = 8 * time.Hour
	maxRedialGood    = 5 * time.Minute // network or full, once it has gossiped
	redialJitter     = 0.2             // added on top, never subtracted

	maxDialing = 4
	// Run keeps at most this many connections to one host (see hostGroup), so
	// that a host with many ports cannot take every slot.
	maxOutboundPerHost = 2 // java-tron's maxConnectionsWithSameIp
	maxCandidates      = 4096
)

// candidate is what the dialer remembers about one address.
type candidate struct {
	next   time.Time // not dialled before this
	fails  int       // network and no-free-slot failures
	silent int
	banned int
	good   bool // has sent inventory and not gone silent since
	busy   bool // picked by Run and not yet finished or released
}

type dialer struct {
	mu         sync.Mutex
	candidates map[string]*candidate // keyed by address
}

func newDialer() dialer { return dialer{candidates: make(map[string]*candidate)} }

// AddCandidates adds host:port dial candidates for Run. Known addresses keep
// their history.
func (m *Manager) AddCandidates(addrs ...string) {
	m.dialer.mu.Lock()
	defer m.dialer.mu.Unlock()
	for _, a := range addrs {
		if _, _, err := net.SplitHostPort(a); err != nil {
			continue
		}
		if _, ok := m.dialer.candidates[a]; !ok && len(m.dialer.candidates) < maxCandidates {
			m.dialer.candidates[a] = new(candidate)
		}
	}
}

// hostGroup is what maxOutboundPerHost counts addr under: the address for
// IPv4, the /64 for IPv6, since one host usually has all of it, and otherwise
// the host name as written.
func hostGroup(addr string) string {
	host, _, _ := net.SplitHostPort(addr)
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return host
	}
	if ip = ip.Unmap(); ip.Is4() {
		return ip.String()
	}
	prefix, _ := ip.Prefix(64) // cannot fail for IPv6
	return prefix.String()
}

// backoff is base multiplied by factor for each occurrence after the first,
// at most limit.
func backoff(base, limit time.Duration, factor, n int) time.Duration {
	d := base
	for i := 1; i < n && d < limit; i++ {
		d *= time.Duration(factor)
	}
	return min(d, limit)
}

// redialDelay records in c how a dial or connection ended and returns how long
// to leave the address alone, before jitter. gossiped means the connection
// delivered inventory, which clears the history.
func redialDelay(c *candidate, err error, gossiped bool) time.Duration {
	if gossiped {
		*c = candidate{next: c.next, good: true}
	}
	if errors.Is(err, errSilent) {
		c.good = false
		c.silent++
		return backoff(redialSilent, maxRedialSilent, 4, c.silent)
	}
	var reason string
	var d *DisconnectError
	if errors.As(err, &d) {
		reason = d.Reason
	}
	if reason == "BAD_PROTOCOL" || reason == "BAD_TX" || reason == "BAD_BLOCK" {
		return redialBanned
	}
	if gossiped {
		return redialDefault
	}
	var delay time.Duration
	switch reason {
	case "TIME_BANNED":
		c.banned++
		return []time.Duration{redialDefault, redialFull, redialBanned}[min(c.banned, 3)-1]
	case "TOO_MANY_PEERS", "TOO_MANY_PEERS_WITH_SAME_IP", "MAX_CONNECTION_WITH_SAME_IP":
		c.fails++
		delay = backoff(redialFull, maxRedialFull, 2, c.fails)
	default:
		c.fails++
		delay = backoff(redialDefault, maxRedialDefault, 2, c.fails)
	}
	if c.good {
		delay = min(delay, maxRedialGood)
	}
	return delay
}

// finished schedules the next dial of an address after a failed dial or a
// closed connection.
func (m *Manager) finished(addr string, err error, gossiped bool) {
	m.dialer.mu.Lock()
	defer m.dialer.mu.Unlock()
	c := m.dialer.candidates[addr]
	d := redialDelay(c, err, gossiped)
	c.busy = false
	// Only upwards: several delays sit just above one of java-tron's bans.
	c.next = time.Now().Add(d + time.Duration(rand.Float64()*redialJitter*float64(d)))
}

// release frees the reservation of a dial or peer that Run itself abandoned.
func (m *Manager) release(addr string) {
	m.dialer.mu.Lock()
	defer m.dialer.mu.Unlock()
	c := m.dialer.candidates[addr]
	c.next, c.busy = time.Now().Add(redialDefault), false
}

// pick reserves a random due candidate, preferring those that have gossiped.
// Hosts already at maxOutboundPerHost are passed over.
func (m *Manager) pick() (string, bool) {
	m.dialer.mu.Lock()
	defer m.dialer.mu.Unlock()
	now := time.Now()
	var good, due []string
	busy := make(map[string]int) // by hostGroup
	for a, c := range m.dialer.candidates {
		if c.busy {
			busy[hostGroup(a)]++
		}
	}
	for a, c := range m.dialer.candidates {
		switch {
		case !now.After(c.next) || len(busy) > 0 && busy[hostGroup(a)] >= maxOutboundPerHost:
		case c.good:
			good = append(good, a)
		default:
			due = append(due, a)
		}
	}
	if len(good) > 0 {
		due = good
	}
	if len(due) == 0 {
		return "", false
	}
	a := due[rand.IntN(len(due))]
	c := m.dialer.candidates[a]
	c.next, c.busy = now.Add(24*time.Hour), true // until finished or release
	return a, true
}

// candidateCounts returns the pool size, how many candidates may be dialled now
// and how many have gossiped.
func (m *Manager) candidateCounts() (total, due, good int) {
	m.dialer.mu.Lock()
	defer m.dialer.mu.Unlock()
	now := time.Now()
	for _, c := range m.dialer.candidates {
		if now.After(c.next) {
			due++
		}
		if c.good {
			good++
		}
	}
	return len(m.dialer.candidates), due, good
}

// Run keeps MaxPeers outbound peers connected from the candidates until ctx or
// the manager ends.
func (m *Manager) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	context.AfterFunc(m.ctx, cancel)
	var wg sync.WaitGroup
	defer wg.Wait()
	var mu sync.Mutex
	active := 0 // dialing or connected
	dialing := 0
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	report := time.NewTicker(time.Minute)
	defer report.Stop()
	for {
		for {
			mu.Lock()
			room := active < m.cfg.MaxPeers && dialing < maxDialing
			mu.Unlock()
			if !room {
				break
			}
			addr, ok := m.pick()
			if !ok {
				break
			}
			mu.Lock()
			active++
			dialing++
			mu.Unlock()
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { mu.Lock(); active--; mu.Unlock() }()
				p, err := m.Dial(ctx, addr)
				mu.Lock()
				dialing--
				mu.Unlock()
				if err != nil {
					m.logf("dial %s: %v", addr, err)
					if ctx.Err() != nil {
						m.release(addr) // cut short by us, not the peer's fault
					} else {
						m.finished(addr, err, false)
					}
					return
				}
				m.logf("%s: connected head=%d code=%q", addr, p.state.Head.Height(), p.codeVersion())
				select {
				case <-p.Done():
					s := p.Stats()
					m.finished(addr, p.Err(), s.TxInvReceived+s.BlockInvReceived > 0)
				case <-ctx.Done():
					m.release(addr)
				}
			}()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		case <-report.C:
			total, due, good := m.candidateCounts()
			m.logf("p2p: candidates total=%d due=%d good=%d", total, due, good)
		}
	}
}
