package gotron

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kslamph/gotron/internal/follower"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
)

// trustUpstream is a full node with alice as its one active witness, signing
// with delegate when set.
type trustUpstream struct {
	fakeFull
	mu       sync.Mutex
	delegate *crypto.PrivateKey
	blocks   map[int64]*core.Block
	listErr  error
	fetches  int // GetBlockByNum calls above genesis
}

func newTrustUpstream() *trustUpstream {
	return &trustUpstream{fakeFull: fakeFull{genesis: genesisBlock}, blocks: map[int64]*core.Block{}}
}

func (u *trustUpstream) set(change func()) {
	u.mu.Lock()
	defer u.mu.Unlock()
	change()
}

func (u *trustUpstream) fetched() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.fetches
}

func (u *trustUpstream) ListWitnesses(ctx context.Context, m *api.EmptyMessage) (*api.WitnessList, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.listErr != nil {
		return nil, u.listErr
	}
	return u.fakeFull.ListWitnesses(ctx, m)
}

func (u *trustUpstream) GetAccount(_ context.Context, a *core.Account) (*core.Account, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	out := &core.Account{Address: a.Address}
	if u.delegate != nil {
		out.WitnessPermission = &core.Permission{Keys: []*core.Key{{Address: u.delegate.Address().Bytes(), Weight: 1}}}
	}
	return out, nil
}

func (u *trustUpstream) GetBlockByNum(_ context.Context, m *api.NumberMessage) (*core.Block, error) {
	if m.Num == 0 {
		return u.genesis, nil
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	u.fetches++
	if b, ok := u.blocks[m.Num]; ok {
		return b, nil
	}
	return &core.Block{}, nil
}

// blockBy builds a block of witness signed by key.
func blockBy(t *testing.T, num int64, parent BlockID, witness tron.Address, key *crypto.PrivateKey) (*core.Block, BlockID) {
	t.Helper()
	b, _ := signedBlock(t, num, parent)
	b.BlockHeader.RawData.WitnessAddress = witness.Bytes()
	sig, err := crypto.Sign(crypto.SHA256(must(proto.Marshal(b.BlockHeader.RawData))), key)
	if err != nil {
		t.Fatal(err)
	}
	b.BlockHeader.WitnessSignature = sig[:]
	return b, must(follower.ComputeBlockID(b))
}

func withTiming(timing followerTiming) Option { return func(o *options) { o.timing = timing } }

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("never: " + what)
		}
	}
}

func followerStats(t *testing.T, n *Node) FollowerStats {
	t.Helper()
	s, ok := n.FollowerStats()
	if !ok {
		t.Fatal("no follower stats")
	}
	return s
}

func TestFollowerSignerPolicyAndRepair(t *testing.T) {
	up := newTrustUpstream()
	up.delegate = bobKey
	net0 := &fakeTransport{}
	alice := aliceKey.Address()
	n := startNode(t, followerConfig(), WithP2PTransport(net0),
		WithFallbackConns(fallbackConn(t, up), nil),
		withTiming(followerTiming{repairGrace: 20 * time.Millisecond, repairBackoff: 20 * time.Millisecond}))

	b1, id1 := blockBy(t, 100, BlockID{1}, alice, bobKey)
	b2, id2 := blockBy(t, 101, id1, alice, bobKey)
	b3, _ := blockBy(t, 102, id2, alice, bobKey)
	up.set(func() { up.blocks[101], up.blocks[102] = b2, b3 })
	raw, _ := blockBy(t, 100, BlockID{1}, alice, aliceKey)
	if err := net0.inbound.HandleBlock(raw); err == nil {
		t.Fatal("raw witness key accepted despite a permission key")
	}
	for _, b := range []*core.Block{b1, b3} { // 101 is missed
		if err := net0.inbound.HandleBlock(b); err != nil {
			t.Fatal(err)
		}
	}
	// The backfill counter is bumped just after the head moves.
	eventually(t, "gap repaired from the upstream", func() bool {
		s := followerStats(t, n)
		return s.HeadHeight == 102 && s.BackfilledBlocks == 1
	})
	s := followerStats(t, n)
	if s.SignerCount != 1 || s.SignerRefreshFailures != 0 || s.InvalidBlocks != 1 {
		t.Fatalf("%+v", s)
	}
}

func TestFollowerCrossCheckAndRefreshStats(t *testing.T) {
	up := newTrustUpstream()
	net0 := &fakeTransport{}
	n := must(New(followerConfig(), WithP2PTransport(net0), WithFallbackConns(fallbackConn(t, up), nil),
		withTiming(followerTiming{crossCheck: 10 * time.Millisecond, signerRefresh: 20 * time.Millisecond})))
	if _, ok := n.FollowerStats(); ok {
		t.Fatal("stats before start")
	}
	if err := n.Start(testContext(t)); err != nil {
		t.Fatal(err)
	}
	defer n.Stop(context.Background())

	parent := BlockID{1}
	blocks := map[int64]*core.Block{}
	for num := int64(100); num <= 105; num++ {
		var b *core.Block
		b, parent = signedBlock(t, num, parent)
		blocks[num] = b
		if err := net0.inbound.HandleBlock(b); err != nil {
			t.Fatal(err)
		}
	}
	// The upstream has no block at that height: an error, not a mismatch.
	eventually(t, "cross-checks", func() bool { return up.fetched() >= 3 })
	up.set(func() { up.blocks[102] = blocks[102] })
	seen := up.fetched()
	eventually(t, "agreeing cross-checks", func() bool { return up.fetched() >= seen+3 })
	if s := followerStats(t, n); s.UpstreamMismatches != 0 {
		t.Fatalf("%+v", s)
	}
	other, _ := signedBlock(t, 102, BlockID{9})
	up.set(func() { up.blocks[102], up.listErr = other, errors.New("down") })
	eventually(t, "mismatch and failed refresh", func() bool {
		s := followerStats(t, n)
		return s.UpstreamMismatches > 0 && s.SignerRefreshFailures > 0
	})
	if s := followerStats(t, n); s.HeadHeight != 105 || s.SignerCount != 1 {
		t.Fatalf("%+v", s)
	}
	next, _ := signedBlock(t, 106, parent)
	if err := net0.inbound.HandleBlock(next); err != nil {
		t.Fatalf("set not kept: %v", err)
	}

	if err := n.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, ok := n.FollowerStats(); ok {
		t.Fatal("stats after stop")
	}
	buf := make([]byte, 1<<20)
	eventually(t, "follower goroutines gone", func() bool {
		stacks := string(buf[:runtime.Stack(buf, true)])
		for _, fn := range []string{"(*crossChecker).run", "(*SignerSet).Run", "(*Engine).repairLoop", "(*TxPool)."} {
			if strings.Contains(stacks, fn) {
				return false
			}
		}
		return true
	})
}

func TestFollowerSignerLoadFailureFailsStart(t *testing.T) {
	up := newTrustUpstream()
	up.listErr = errors.New("nope")
	n := must(New(followerConfig(), WithP2PTransport(&fakeTransport{}), WithFallbackConns(fallbackConn(t, up), nil)))
	if err := n.Start(testContext(t)); err == nil || !strings.Contains(err.Error(), "load witness signers") {
		t.Fatalf("start: %v", err)
	}
}

func TestFollowerWitnessModes(t *testing.T) {
	alice, bob := aliceKey.Address(), bobKey.Address()
	start := func(cfg Config) (*fakeTransport, *[]string) {
		net0 := &fakeTransport{}
		var mu sync.Mutex
		logs := &[]string{}
		startNode(t, cfg, WithP2PTransport(net0), WithLogger(func(f string, a ...any) {
			mu.Lock()
			defer mu.Unlock()
			*logs = append(*logs, fmt.Sprintf(f, a...))
		}))
		return net0, logs
	}
	byBob, _ := blockBy(t, 100, BlockID{1}, bob, bobKey)
	delegated, _ := blockBy(t, 100, BlockID{1}, alice, bobKey)

	net0, logs := start(followerConfig())
	if err := net0.inbound.HandleBlock(delegated); err != nil {
		t.Fatal(err)
	}
	if strings.Count(strings.Join(*logs, "\n"), "not authenticated") != 1 {
		t.Fatalf("logs %q", *logs)
	}

	cfg := followerConfig()
	cfg.P2P.WitnessMode, cfg.P2P.WitnessAllowlist = WitnessAllowlist, []string{alice.Base58()}
	net0, _ = start(cfg)
	if err := net0.inbound.HandleBlock(byBob); err == nil {
		t.Fatal("allowlist let bob in")
	}

	cfg = followerConfig()
	cfg.P2P.WitnessMode = WitnessStrict
	net0, _ = start(cfg)
	if err := net0.inbound.HandleBlock(delegated); err == nil {
		t.Fatal("strict let a delegate in")
	}
}

func TestFollowerStatsOnlyInFollowerMode(t *testing.T) {
	if _, ok := startNode(t, DefaultConfig(ModeDevNet)).FollowerStats(); ok {
		t.Fatal("devnet has follower stats")
	}
}

func TestFollowerTrustConfig(t *testing.T) {
	c, err := load(t, `
mode: follower
fallback: {grpc: "127.0.0.1:50051"}
p2p: {witness_mode: signer_policy, recent_blocks: 64, max_buffered_blocks: 32, tx_workers: 2, tx_queue: 100}
events: {recent_blocks: 8, recent_logs: 9}
`)
	if err != nil || c.P2P.RecentBlocks != 64 || c.P2P.MaxBufferedBlocks != 32 || c.P2P.TxWorkers != 2 ||
		c.P2P.TxQueue != 100 || c.Events != (EventsConfig{RecentBlocks: 8, RecentLogs: 9}) {
		t.Fatalf("%+v %v", c, err)
	}
	for name, yaml := range map[string]string{
		"policy without upstream": "mode: follower\np2p: {witness_mode: signer_policy}\n",
		"solidity only":           "mode: follower\nfallback: {grpc_solidity: \"a:1\"}\np2p: {witness_mode: signer_policy}\n",
		"unknown mode":            "mode: follower\np2p: {witness_mode: off}\n",
		"empty allowlist":         "mode: follower\np2p: {witness_mode: allowlist}\n",
		"bad allowlist":           "mode: follower\np2p: {witness_mode: allowlist, witness_allowlist: [nope]}\n",
		"recent_blocks":           "mode: follower\np2p: {recent_blocks: -1}\n",
		"max_buffered_blocks":     "mode: follower\np2p: {max_buffered_blocks: -1}\n",
		"tx_workers":              "mode: follower\np2p: {tx_workers: -1}\n",
		"tx_queue":                "mode: follower\np2p: {tx_queue: -1}\n",
		"event blocks":            "mode: devnet\nevents: {recent_blocks: -1}\n",
		"event logs":              "mode: follower\nevents: {recent_logs: -1}\n",
	} {
		if _, err := load(t, yaml); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
