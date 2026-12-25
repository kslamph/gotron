package p2p

import (
	"context"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/kslamph/gotron/pb/core"
)

func TestRedialBackoff(t *testing.T) {
	disconnected := func(reason string) error {
		return fmt.Errorf("handshake: %w", &DisconnectError{Reason: reason})
	}
	const s, m, h = time.Second, time.Minute, time.Hour
	for _, tc := range []struct {
		name string
		good bool
		err  error
		want []time.Duration // successive occurrences
	}{
		{"network", false, io.EOF, []time.Duration{65 * s, 130 * s, 260 * s, 520 * s, 1040 * s, 30 * m, 30 * m}},
		{"network, good", true, io.EOF, []time.Duration{65 * s, 130 * s, 260 * s, 5 * m, 5 * m}},
		{"full", false, disconnected("TOO_MANY_PEERS"), []time.Duration{5 * m, 10 * m, 20 * m, 40 * m, 40 * m}},
		{"same ip", false, disconnected("MAX_CONNECTION_WITH_SAME_IP"), []time.Duration{5 * m, 10 * m}},
		{"full, good", true, disconnected("TOO_MANY_PEERS_WITH_SAME_IP"), []time.Duration{5 * m, 5 * m}},
		{"silent", false, errSilent, []time.Duration{30 * m, 2 * h, 8 * h, 8 * h}},
		{"time banned", false, disconnected("TIME_BANNED"), []time.Duration{65 * s, 5 * m, 65 * m, 65 * m}},
		{"bad block", true, disconnected("BAD_BLOCK"), []time.Duration{65 * m, 65 * m}},
	} {
		c := &candidate{good: tc.good}
		for i, want := range tc.want {
			if got := redialDelay(c, tc.err, false); got != want {
				t.Errorf("%s #%d: %s, want %s", tc.name, i+1, got, want)
			}
		}
	}
}

func TestRedialHistoryClearsOnlyAfterGossip(t *testing.T) {
	c := new(candidate)
	redialDelay(c, io.EOF, false)
	redialDelay(c, errSilent, false)
	// A connection that delivered nothing keeps the history.
	if d := redialDelay(c, io.EOF, false); d != 2*redialDefault || c.good {
		t.Fatalf("bare connection: %s %+v", d, c)
	}
	if d := redialDelay(c, io.EOF, true); d != redialDefault || *c != (candidate{good: true}) {
		t.Fatalf("after gossip: %s %+v", d, c)
	}
	// Gossip then silence: first silent strike, no longer preferred.
	if d := redialDelay(c, errSilent, true); d != redialSilent || c.good || c.silent != 1 {
		t.Fatalf("went silent: %s %+v", d, c)
	}
}

func TestPickPrefersDueGoodCandidates(t *testing.T) {
	m := newTestManager(t, Config{})
	m.AddCandidates("10.0.0.1:1", "10.0.0.2:1", "10.0.0.3:1", "10.0.0.4:1")
	m.dialer.mu.Lock()
	m.dialer.candidates["10.0.0.2:1"].good = true
	m.dialer.candidates["10.0.0.3:1"].good = true
	m.dialer.candidates["10.0.0.3:1"].next = time.Now().Add(time.Hour)
	m.dialer.candidates["10.0.0.4:1"].next = time.Now().Add(time.Hour)
	m.dialer.mu.Unlock()
	var got []string
	for a, ok := m.pick(); ok; a, ok = m.pick() {
		got = append(got, a)
	}
	if fmt.Sprint(got) != "[10.0.0.2:1 10.0.0.1:1]" {
		t.Fatalf("picked %v", got)
	}
}

func TestPickLimitsConnectionsPerHost(t *testing.T) {
	m := newTestManager(t, Config{})
	v4 := []string{"10.0.0.1:1", "10.0.0.1:2", "[::ffff:10.0.0.1]:3"}
	v6 := []string{"[2001:db8::1]:1", "[2001:db8::2]:1", "[2001:db8::ffff:1]:2"}
	other := []string{"10.0.0.2:1", "[2001:db8:0:1::1]:1"}
	m.AddCandidates(v4...)
	m.AddCandidates(v6...)
	m.AddCandidates(other...)
	pickAll := func() map[string]int {
		got := map[string]int{}
		for a, ok := m.pick(); ok; a, ok = m.pick() {
			got[hostGroup(a)]++
		}
		return got
	}
	want := "map[10.0.0.1:2 10.0.0.2:1 2001:db8:0:1::/64:1 2001:db8::/64:2]"
	if got := fmt.Sprint(pickAll()); got != want {
		t.Fatalf("picked %s, want %s", got, want)
	}

	// A connection that ends frees its host's slot for another of its ports.
	var held []string
	m.dialer.mu.Lock()
	for _, a := range v4 {
		if m.dialer.candidates[a].busy {
			held = append(held, a)
		}
	}
	m.dialer.mu.Unlock()
	// Each way of ending is checked on its own: the third port gets the slot.
	const third = "map[10.0.0.1:1]"
	m.finished(held[0], io.EOF, false)
	if got := fmt.Sprint(pickAll()); got != third {
		t.Fatalf("after finished, picked %s", got)
	}
	m.dialer.mu.Lock()
	m.dialer.candidates[held[0]].next = time.Time{}
	m.dialer.mu.Unlock()
	if got := pickAll(); len(got) != 0 {
		t.Fatalf("a due candidate of a full host was picked: %v", got)
	}
	m.release(held[1])
	if got := fmt.Sprint(pickAll()); got != third {
		t.Fatalf("after release, picked %s", got)
	}
}

// Run must tell redialDelay whether the connection delivered inventory, and
// spread the delay upwards only.
func TestRunRecordsHowPeersEnded(t *testing.T) {
	for _, gossip := range []bool{true, false} {
		s := newFakeServer(t, peerState())
		m := newTestManager(t, Config{})
		m.AddCandidates(s.addr)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { defer close(done); m.Run(ctx) }()

		n := recv(t, s.nodes, "dial")
		var p *Peer
		for p == nil {
			if peers := m.Peers(); len(peers) == 1 {
				p = peers[0]
			}
			time.Sleep(time.Millisecond)
		}
		if gossip {
			_, id := testTx(1)
			n.send(t, MsgInventory, &core.Inventory{Type: core.Inventory_TRX, Ids: [][]byte{id[:]}})
			n.expect(t, MsgFetchInvData, new(core.Inventory))
		}
		start := time.Now()
		n.t.conn.Close()
		recv(t, p.Done(), "close")

		var c candidate
		for deadline := start.Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
			m.dialer.mu.Lock()
			c = *m.dialer.candidates[s.addr]
			m.dialer.mu.Unlock()
			if c.next.Before(start.Add(time.Hour)) { // no longer reserved
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("not rescheduled")
			}
		}
		cancel()
		<-done
		wantFails := 1
		if gossip {
			wantFails = 0
		}
		if c.good != gossip || c.fails != wantFails {
			t.Errorf("gossip=%v: %+v", gossip, c)
		}
		lo, hi := redialDefault, redialDefault+redialDefault/5
		if d := c.next.Sub(start); d < lo || d > hi+time.Second {
			t.Errorf("gossip=%v: delay %s", gossip, d)
		}
	}
}

func TestRediscoverRefillsUntilCancelled(t *testing.T) {
	m := newTestManager(t, Config{})
	m.cfg.Network.Seeds = []string{"127.0.0.1:1"}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); m.Rediscover(ctx, 10*time.Millisecond) }()
	deadline := time.Now().Add(5 * time.Second)
	for total := 0; total == 0; total, _, _ = m.candidateCounts() {
		if time.Now().After(deadline) {
			t.Fatal("no candidates added")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	recv(t, done, "Rediscover to return")
}
