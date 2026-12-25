package p2p

// Live interop against real TRON peers. Opt in with GOTRON_LIVE_P2P=1.
//
//	GOTRON_P2P_NET      nile (default) or mainnet
//	GOTRON_P2P_STRATEGY mirror (default), genesis or genesis-sync
//	GOTRON_P2P_DURATION run time after the first connection (default 90s)
//	GOTRON_P2P_PEERS    outbound peer target (default 3)
//	GOTRON_P2P_ADDRS    comma separated host:port, replacing seeds and discovery
//	GOTRON_P2P_RELAY    number of received transactions to re-announce (default 0)

import (
	"bytes"
	"context"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"
)

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func TestLivePeers(t *testing.T) {
	if os.Getenv("GOTRON_LIVE_P2P") != "1" {
		t.Skip("set GOTRON_LIVE_P2P=1 to dial real TRON peers")
	}
	network := Nile()
	if envOr("GOTRON_P2P_NET", "nile") == "mainnet" {
		network = Mainnet()
	}
	strategy := map[string]HeadStrategy{"mirror": HeadMirror, "genesis": HeadGenesis, "genesis-sync": HeadGenesisSync}[envOr("GOTRON_P2P_STRATEGY", "mirror")]
	duration, err := time.ParseDuration(envOr("GOTRON_P2P_DURATION", "90s"))
	if err != nil {
		t.Fatal(err)
	}
	peers, _ := strconv.Atoi(envOr("GOTRON_P2P_PEERS", "3"))
	relay, _ := strconv.Atoi(envOr("GOTRON_P2P_RELAY", "0"))

	var mu sync.Mutex
	var blocks, witnessOK, txs, sigOK, sigTried, relayed, sigErrLogged int
	signers := map[string]map[tron.Address]bool{} // witness -> block signing keys seen
	ids := map[int64]tron.BlockID{}
	parents := map[int64][]byte{}
	var m *Manager
	m, err = NewManager(Config{
		Network: network, Strategy: strategy, MaxPeers: peers,
		Logf: t.Logf,
		OnBlock: func(e BlockEvent) {
			mu.Lock()
			defer mu.Unlock()
			blocks++
			raw := e.Block.BlockHeader.RawData
			// The header bytes hash to the id suffix, so a signature by the witness
			// over that hash proves the block was decoded from the right bytes.
			rawBytes, _ := proto.Marshal(raw)
			signer, err := crypto.RecoverAddress(crypto.SHA256(rawBytes), e.Block.BlockHeader.WitnessSignature)
			if err == nil {
				if bytes.Equal(signer.Bytes(), raw.WitnessAddress) {
					witnessOK++
				}
				w := string(raw.WitnessAddress)
				if signers[w] == nil {
					signers[w] = map[tron.Address]bool{}
				}
				signers[w][signer] = true
			}
			ids[raw.Number], parents[raw.Number] = e.ID, raw.ParentHash
			t.Logf("BLOCK %d id=%s txs=%d age=%dms from %s", raw.Number, e.ID, len(e.Block.Transactions),
				time.Now().UnixMilli()-raw.Timestamp, e.Peer)
		},
		OnTransactions: func(e TxEvent) {
			mu.Lock()
			defer mu.Unlock()
			for i, tx := range e.Txs {
				txs++
				if txs <= 5 {
					t.Logf("TX %s type=%s from %s", tron.Hash(e.IDs[i]), tx.RawData.Contract[0].Type, e.Peer)
				}
				if len(tx.Signature) == 1 {
					sigTried++
					if _, err := crypto.RecoverAddress(tron.Hash(e.IDs[i]), tx.Signature[0]); err == nil {
						sigOK++
					} else if sigErrLogged < 3 {
						sigErrLogged++
						t.Logf("SIGERR %s len=%d: %v", tron.Hash(e.IDs[i]), len(tx.Signature[0]), err)
					}
				}
				if relayed < relay {
					n, err := m.BroadcastTransaction(tx)
					t.Logf("RELAY %s announced to %d peers err=%v", tron.Hash(e.IDs[i]), n, err)
					relayed++
				}
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if a := os.Getenv("GOTRON_P2P_ADDRS"); a != "" {
		m.AddCandidates(strings.Split(a, ",")...)
	} else {
		m.Bootstrap(ctx)
	}
	runDone := make(chan struct{})
	go func() { m.Run(ctx); close(runDone) }()

	connectBy := time.After(time.Minute)
	for len(m.Peers()) == 0 {
		select {
		case <-connectBy:
			t.Fatal("no peer completed the handshake within 1m")
		case <-time.After(100 * time.Millisecond):
		}
	}
	start := time.Now()
	seen := map[*Peer]bool{}
	report := func() {
		for _, p := range m.Peers() {
			if !seen[p] {
				seen[p] = true
				h := p.Hello()
				t.Logf("PEER %s head=%d solid=%d lowest=%d nodeType=%d code=%q", p.Addr(), h.HeadBlockId.Number,
					h.SolidBlockId.Number, h.LowestBlockNum, h.NodeType, h.CodeVersion)
			}
		}
		for p := range seen {
			t.Logf("STATS t=%s %s alive=%t %+v", time.Since(start).Round(time.Second), p.Addr(), p.Err() == nil, p.Stats())
		}
	}
	tick := time.NewTicker(30 * time.Second)
	defer tick.Stop()
	end := time.After(duration)
	for running := true; running; {
		select {
		case <-tick.C:
			report()
		case <-end:
			running = false
		}
	}
	report()
	alive := len(m.Peers())
	mu.Lock()
	t.Logf("TOTAL strategy=%s net=%s blocks=%d witnessVerified=%d txs=%d sigRecovered=%d/%d relayed=%d alive=%d dropped=%d",
		envOr("GOTRON_P2P_STRATEGY", "mirror"), network.Name, blocks, witnessOK, txs, sigOK, sigTried, relayed, alive, m.DroppedEvents())
	linked, linkable, multiKey := 0, 0, 0
	for n, parent := range parents {
		if prev, ok := ids[n-1]; ok {
			linkable++
			if bytes.Equal(prev.Bytes(), parent) {
				linked++
			}
		}
	}
	for _, s := range signers {
		if len(s) > 1 {
			multiKey++
		}
	}
	t.Logf("CHAIN parentLinked=%d/%d witnesses=%d witnessesWithSeveralSigningKeys=%d", linked, linkable, len(signers), multiKey)
	b, x := blocks, txs
	mu.Unlock()
	cancel()
	<-runDone
	var pongs, inv uint64
	for p := range seen {
		s := p.Stats()
		pongs += s.PongsReceived
		inv += s.TxInvReceived + s.BlockInvReceived
	}
	switch strategy {
	case HeadGenesis:
		if alive == 0 {
			t.Error("genesis strategy: no peer stayed connected")
		}
		if inv != 0 {
			t.Errorf("genesis strategy received %d inventory hashes, expected none", inv)
		}
	default:
		if b == 0 || x == 0 || pongs == 0 {
			t.Errorf("want blocks, transactions and pongs; got blocks=%d txs=%d pongs=%d", b, x, pongs)
		}
	}
}
