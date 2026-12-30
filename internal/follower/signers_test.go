package follower

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

// fakeWitnesses serves ListWitnesses and GetAccount.
type fakeWitnesses struct {
	api.WalletClient

	mu      sync.Mutex
	active  []tron.Address
	standby []tron.Address
	perm    map[tron.Address]tron.Address // delegated signing keys
	missing map[tron.Address]bool         // accounts answered empty
	err     error
	lists   int
	looked  []time.Time // GetAccount calls
}

func (f *fakeWitnesses) set(change func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change()
}

func (f *fakeWitnesses) listCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lists
}

func (f *fakeWitnesses) ListWitnesses(context.Context, *api.EmptyMessage, ...grpc.CallOption) (*api.WitnessList, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lists++
	if f.err != nil {
		return nil, f.err
	}
	out := &api.WitnessList{}
	for _, a := range f.active {
		out.Witnesses = append(out.Witnesses, &core.Witness{Address: a.Bytes(), IsJobs: true})
	}
	for _, a := range f.standby {
		out.Witnesses = append(out.Witnesses, &core.Witness{Address: a.Bytes()})
	}
	return out, nil
}

func (f *fakeWitnesses) GetAccount(_ context.Context, in *core.Account, _ ...grpc.CallOption) (*core.Account, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.looked = append(f.looked, time.Now())
	a, err := tron.AddressFromBytes(in.Address)
	if err != nil {
		return nil, err
	}
	if f.missing[a] {
		return &core.Account{}, nil
	}
	out := &core.Account{Address: in.Address}
	if k, ok := f.perm[a]; ok {
		out.WitnessPermission = &core.Permission{Keys: []*core.Key{{Address: k.Bytes(), Weight: 1}}}
	}
	return out, nil
}

func addresses(ws []witnessKey) []tron.Address {
	out := make([]tron.Address, len(ws))
	for i, w := range ws {
		out[i] = w.addr
	}
	return out
}

func loadedSet(t *testing.T, cfg SignerSetConfig) *SignerSet {
	t.Helper()
	s := NewSignerSet(cfg)
	if err := s.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	return s
}

func runSet(t *testing.T, s *SignerSet) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

func TestSignerSetPermissionKeyAndStandby(t *testing.T) {
	w := makeWitnesses(1, 2, 3)
	delegate := makeWitnesses(9)[0]
	f := &fakeWitnesses{
		active:  addresses(w[:2]),
		standby: addresses(w[2:]),
		perm:    map[tron.Address]tron.Address{w[0].addr: delegate.addr},
	}
	s := loadedSet(t, SignerSetConfig{Client: f})
	if !s.AllowSigner(w[0].addr, delegate.addr) {
		t.Fatal("delegated key rejected")
	}
	if s.AllowSigner(w[0].addr, w[0].addr) {
		t.Fatal("raw witness key accepted despite a permission key")
	}
	if !s.AllowSigner(w[1].addr, w[1].addr) {
		t.Fatal("own key rejected")
	}
	if s.AllowSigner(w[1].addr, delegate.addr) {
		t.Fatal("another witness's key accepted")
	}
	if s.AllowSigner(w[2].addr, w[2].addr) {
		t.Fatal("standby witness accepted")
	}
	if s.Count() != 2 {
		t.Fatalf("count %d", s.Count())
	}
}

func TestSignerSetFailedRefreshKeepsSet(t *testing.T) {
	w := makeWitnesses(1, 2)
	f := &fakeWitnesses{active: addresses(w[:1])}
	if err := NewSignerSet(SignerSetConfig{Client: &fakeWitnesses{}}).Load(context.Background()); err == nil {
		t.Fatal("empty witness list accepted")
	}
	s := loadedSet(t, SignerSetConfig{Client: f})
	for name, breakIt := range map[string]func(){
		"rpc error":       func() { f.err = errors.New("down") },
		"no active":       func() { f.err, f.active = nil, nil },
		"missing account": func() { f.active, f.missing = addresses(w), map[tron.Address]bool{w[1].addr: true} },
	} {
		f.set(breakIt)
		before := s.Failures()
		if err := s.Load(context.Background()); err == nil {
			t.Fatalf("%s: no error", name)
		}
		if s.Failures() != before+1 || s.Count() != 1 || !s.AllowSigner(w[0].addr, w[0].addr) {
			t.Fatalf("%s: set not kept", name)
		}
		if s.AllowSigner(w[1].addr, w[1].addr) {
			t.Fatalf("%s: unknown signer accepted", name)
		}
	}
}

func TestSignerSetOverlap(t *testing.T) {
	w := makeWitnesses(1, 2, 3)
	f := &fakeWitnesses{active: addresses(w[:1])}
	s := loadedSet(t, SignerSetConfig{Client: f, Overlap: 200 * time.Millisecond})
	for _, next := range w[1:] { // two quick rotations must not cut the first short
		f.set(func() { f.active = []tron.Address{next.addr} })
		if err := s.Load(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	for _, k := range w {
		if !s.AllowSigner(k.addr, k.addr) {
			t.Fatal("rejected inside the overlap")
		}
	}
	if s.Count() != 1 {
		t.Fatalf("count %d includes overlap", s.Count())
	}
	time.Sleep(250 * time.Millisecond)
	if s.AllowSigner(w[0].addr, w[0].addr) || s.AllowSigner(w[1].addr, w[1].addr) || !s.AllowSigner(w[2].addr, w[2].addr) {
		t.Fatal("wrong set after the overlap")
	}
}

func TestSignerSetMissRefreshIsRateLimited(t *testing.T) {
	w := makeWitnesses(1, 2)
	f := &fakeWitnesses{active: addresses(w[:1])}
	const gap = 150 * time.Millisecond
	s := loadedSet(t, SignerSetConfig{Client: f, MinRefreshGap: gap})
	runSet(t, s)
	start := time.Now()
	f.set(func() { f.active = addresses(w) })
	// The miss arrives inside the cooldown: deferred, not dropped.
	waitFor(t, "signer state", func() bool { return s.AllowSigner(w[1].addr, w[1].addr) })
	if got := f.listCalls(); got != 2 {
		t.Fatalf("lists %d", got)
	}
	for time.Since(start) < 2*gap {
		s.AllowSigner(w[0].addr, w[1].addr)
		time.Sleep(5 * time.Millisecond)
	}
	if got := f.listCalls(); got > 2+int(time.Since(start)/gap) {
		t.Fatalf("misses not rate limited: %d lists", got)
	}
}

// A branch signed by invented keys must not move anything.
func TestSignerSetRejectsForgedBranch(t *testing.T) {
	real := make([]uint64, 27)
	forged := make([]uint64, 27)
	for i := range real {
		real[i], forged[i] = uint64(i+1), uint64(i+101)
	}
	w, fake := makeWitnesses(real...), makeWitnesses(forged...)
	s := loadedSet(t, SignerSetConfig{Client: &fakeWitnesses{active: addresses(w)}})
	bus := eventbus.New(eventbus.Config{})
	defer bus.Close()
	e := NewEngine(Config{WitnessMode: WitnessSignerPolicy, SignerPolicy: s}, bus, nil)
	defer e.Stop()

	anchor := makeBlock(t, 100, tron.BlockID{1}, w[0].addr, w[0].priv, nil, 0)
	if err := e.HandleBlock(anchor); err != nil {
		t.Fatal(err)
	}
	sub, err := bus.SubscribeBlocks(context.Background(), eventbus.BlockFilter{})
	if err != nil {
		t.Fatal(err)
	}

	for name, header := range map[string]func(i int) tron.Address{
		"invented witnesses": func(i int) tron.Address { return fake[i].addr },
		"real witnesses":     func(i int) tron.Address { return w[i].addr },
	} {
		parent := blockIDOf(t, anchor)
		for i := range fake {
			b := makeBlock(t, 101+int64(i), parent, header(i), fake[i].priv, nil, 0)
			if err := e.HandleBlock(b); !errors.Is(err, ErrInvalidBlock) {
				t.Fatalf("%s: block %d: %v", name, i, err)
			}
			parent = blockIDOf(t, b)
		}
	}
	st := e.Stats()
	if st.HeadHeight != 100 || st.HighestSeen != 100 || st.HasSolid || st.BufferedBlocks != 0 || st.InvalidBlocks != 54 {
		t.Fatalf("%+v", st)
	}
	select {
	case ev := <-sub.C():
		t.Fatalf("published %v", ev.Type)
	default:
	}
}

type mapSource map[int64]*core.Block

func (m mapSource) BlockByNum(_ context.Context, num int64) (*core.Block, error) {
	b, ok := m[num]
	if !ok {
		return nil, errors.New("no such block")
	}
	return b, nil
}

// A new witness's block is rejected, triggers a refresh, and comes back
// through gap repair once a later block shows the head is behind.
func TestSignerSetRotationRecoversByRepair(t *testing.T) {
	w := makeWitnesses(1, 2)
	f := &fakeWitnesses{active: addresses(w[:1])}
	s := loadedSet(t, SignerSetConfig{Client: f, MinRefreshGap: 10 * time.Millisecond})
	runSet(t, s)

	b1 := makeBlock(t, 100, tron.BlockID{1}, w[0].addr, w[0].priv, nil, 0)
	b2 := makeBlock(t, 101, blockIDOf(t, b1), w[1].addr, w[1].priv, nil, 0)
	b3 := makeBlock(t, 102, blockIDOf(t, b2), w[0].addr, w[0].priv, nil, 0)
	e := NewEngine(Config{
		WitnessMode: WitnessSignerPolicy, SignerPolicy: s, BlockSource: mapSource{101: b2, 102: b3},
		RepairGrace: 20 * time.Millisecond, RepairBackoffMin: 20 * time.Millisecond,
	}, nil, nil)
	if err := e.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer e.Stop()
	if err := e.HandleBlock(b1); err != nil {
		t.Fatal(err)
	}
	f.set(func() { f.active = addresses(w) })
	if err := e.HandleBlock(b2); !errors.Is(err, ErrInvalidBlock) {
		t.Fatalf("before the refresh: %v", err)
	}
	waitFor(t, "signer state", func() bool { return s.Count() == 2 })
	if err := e.HandleBlock(b3); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "signer state", func() bool { return e.Stats().HeadHeight == 102 })
}

func TestSignerSetRunStops(t *testing.T) {
	s := loadedSet(t, SignerSetConfig{Client: &fakeWitnesses{active: addresses(makeWitnesses(1))}})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Run(ctx)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return")
	}
	buf := make([]byte, 1<<20)
	waitFor(t, "signer state", func() bool {
		return !strings.Contains(string(buf[:runtime.Stack(buf, true)]), "(*SignerSet).fetch.func")
	})
}

// After a long outage the missed blocks may be signed by a witness that has
// since left the active set. The trusted source still delivers them, while
// the same block is refused from gossip.
func TestSignerSetGapOfFormerWitness(t *testing.T) {
	w := makeWitnesses(1, 2)
	s := loadedSet(t, SignerSetConfig{Client: &fakeWitnesses{active: addresses(w[:1])}})
	b1 := makeBlock(t, 100, tron.BlockID{1}, w[0].addr, w[0].priv, nil, 0)
	former := makeBlock(t, 101, blockIDOf(t, b1), w[1].addr, w[1].priv, nil, 0)
	b3 := makeBlock(t, 102, blockIDOf(t, former), w[0].addr, w[0].priv, nil, 0)
	cfg := repairConfig(mapSource{101: former})
	cfg.WitnessMode, cfg.SignerPolicy = WitnessSignerPolicy, s
	e, sub := startRepairEngine(t, cfg, nil)
	feed(t, e, b1)
	if err := e.HandleBlock(former); !errors.Is(err, ErrInvalidBlock) {
		t.Fatalf("gossiped: %v", err)
	}
	feed(t, e, b3)
	waitHealed(t, e, 102)
	expectHeights(t, sub, []*core.Block{b1, former, b3})
}

func (f *fakeWitnesses) lookups() []time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]time.Time(nil), f.looked...)
}

func waitLookups(t *testing.T, f *fakeWitnesses, n int) []time.Time {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(time.Millisecond) {
		if l := f.lookups(); len(l) >= n {
			return l
		}
	}
	t.Fatalf("%d lookups, want %d", len(f.lookups()), n)
	return nil
}

func spreadWitnesses(n int) *fakeWitnesses {
	f := &fakeWitnesses{}
	for i := range n {
		a := tron.Address{0x41, byte(i + 1)}
		f.active = append(f.active, a)
	}
	return f
}

func TestSignerSetSpreadsScheduledRefresh(t *testing.T) {
	f := spreadWitnesses(5)
	s := loadedSet(t, SignerSetConfig{Client: f, RefreshInterval: 500 * time.Millisecond, Spread: 200 * time.Millisecond})
	if got := len(f.lookups()); got != 5 {
		t.Fatalf("%d lookups by Load, want 5", got)
	}
	runSet(t, s)
	l := waitLookups(t, f, 10)[5:10]
	// Four gaps of 40ms; a gap never ends early.
	if d := l[4].Sub(l[0]); d < 120*time.Millisecond {
		t.Errorf("scheduled lookups took %v, want them spread", d)
	}
}

func TestSignerSetMissIsNotSpread(t *testing.T) {
	f := spreadWitnesses(5)
	s := loadedSet(t, SignerSetConfig{Client: f, MinRefreshGap: time.Millisecond, Spread: time.Minute})
	runSet(t, s)
	s.AllowSigner(tron.Address{0x41, 0xff}, tron.Address{0x41, 0xff})
	waitLookups(t, f, 10) // spaced, these would take 48s
}

func TestSignerSetMissHurriesSpreadRefresh(t *testing.T) {
	f := spreadWitnesses(5)
	s := loadedSet(t, SignerSetConfig{Client: f, RefreshInterval: 4 * time.Minute, MinRefreshGap: time.Millisecond, Spread: time.Minute})
	s.mu.Lock()
	s.lastTry = time.Now().Add(-time.Hour) // the scheduled refresh is due
	s.mu.Unlock()
	runSet(t, s)
	waitLookups(t, f, 6) // the spaced refresh has begun
	s.AllowSigner(tron.Address{0x41, 0xff}, tron.Address{0x41, 0xff})
	waitLookups(t, f, 15) // it finishes at once, and a fresh one follows
}

func TestSignerSetSpreadCapped(t *testing.T) {
	if got := NewSignerSet(SignerSetConfig{}).cfg.Spread; got != DefaultSignerSpread {
		t.Errorf("default spread %v, want %v", got, DefaultSignerSpread)
	}
	if got := NewSignerSet(SignerSetConfig{RefreshInterval: time.Second}).cfg.Spread; got != time.Second/2 {
		t.Errorf("spread %v, want half the interval", got)
	}
}
