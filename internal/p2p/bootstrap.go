package p2p

import (
	"context"
	"time"
)

// Bootstrap adds dial candidates from the network's seeds, its DNS trees and a
// short UDP crawl. Discovery failures are logged, not returned: the seeds are
// always added.
func (m *Manager) Bootstrap(ctx context.Context) {
	m.AddCandidates(m.cfg.Network.Seeds...)
	for _, url := range m.cfg.Network.DNSTrees {
		c, cancel := context.WithTimeout(ctx, 10*time.Second)
		nodes, err := ResolveTree(c, url, 100, nil)
		cancel()
		if err != nil {
			m.logf("dns %s: %v", url, err)
		}
		m.AddCandidates(m.filterDiscovered(nodes)...)
	}
	c, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	nodes, err := m.Discover(c, m.cfg.Network.Seeds)
	if err != nil {
		m.logf("discovery: %v", err)
	}
	m.AddCandidates(nodes...)
}

// DiscoveryInterval is how often a running follower calls Bootstrap again.
const DiscoveryInterval = 30 * time.Minute

// Rediscover calls Bootstrap every interval until ctx or the manager ends, so
// that the candidate pool does not stay as it was at startup.
func (m *Manager) Rediscover(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.ctx.Done():
			return
		case <-t.C:
			m.Bootstrap(ctx)
		}
	}
}
