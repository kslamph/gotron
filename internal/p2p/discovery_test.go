package p2p

import (
	"context"
	"encoding/base64"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pbp2p "github.com/kslamph/gotron/pb/p2p"
	"github.com/kslamph/gotron/pkg/crypto"
)

func TestResolveTree(t *testing.T) {
	key, err := crypto.PrivateKeyFromBytes(sha256Bytes("tree key"))
	if err != nil {
		t.Fatal(err)
	}
	pub := key.PublicKey().Bytes()
	compressed := append([]byte{2 + pub[64]&1}, pub[1:33]...)

	eps, _ := proto.Marshal(&pbp2p.EndPoints{Nodes: []*pbp2p.Endpoint{
		{Address: []byte("192.0.2.1"), Port: 18888},
		{AddressIpv6: []byte("2001:db8::1"), Port: 18889},
		{Address: []byte("not an ip"), Port: 1},
	}})
	nodes := nodesPrefix + base64.RawURLEncoding.EncodeToString(eps)
	branch := branchPrefix + entryHash(nodes)
	lroot := entryHash("tree-branch:")
	tr := &pbp2p.DnsRoot_TreeRoot{ERoot: []byte(entryHash(branch)), LRoot: []byte(lroot), Seq: 3}

	wantText := "eRoot: \"" + entryHash(branch) + "\"\nlRoot: \"" + lroot + "\"\nseq: 3\n"
	if got := rootSigningText(tr); got != wantText {
		t.Fatalf("signing text %q", got)
	}
	sig, err := crypto.Sign(crypto.Keccak256([]byte(wantText)), key)
	if err != nil {
		t.Fatal(err)
	}
	if sig[64] < 27 {
		sig[64] += 27 // web3j's convention
	}
	root, _ := proto.Marshal(&pbp2p.DnsRoot{TreeRoot: tr, Signature: []byte(base64.RawURLEncoding.EncodeToString(sig[:]))})
	zone := map[string]string{
		"tree.example":                      rootPrefix + base64.RawURLEncoding.EncodeToString(root),
		entryHash(branch) + ".tree.example": branch,
		entryHash(nodes) + ".tree.example":  nodes,
	}
	lookup := func(_ context.Context, name string) ([]string, error) { return []string{zone[name]}, nil }
	url := treeScheme + b32.EncodeToString(compressed) + "@tree.example"

	got, err := ResolveTree(context.Background(), url, 10, lookup)
	if err != nil || !slices.Equal(got, []string{"192.0.2.1:18888", "[2001:db8::1]:18889"}) {
		t.Fatalf("got %v err %v", got, err)
	}

	zone[entryHash(nodes)+".tree.example"] = nodes + "A"
	if _, err := ResolveTree(context.Background(), url, 10, lookup); err == nil || !strings.Contains(err.Error(), "hash mismatch") {
		t.Fatalf("tampered entry: %v", err)
	}

	other, _ := crypto.PrivateKeyFromBytes(sha256Bytes("other key"))
	op := other.PublicKey().Bytes()
	badURL := treeScheme + b32.EncodeToString(append([]byte{2 + op[64]&1}, op[1:33]...)) + "@tree.example"
	if _, err := ResolveTree(context.Background(), badURL, 10, lookup); err == nil || !strings.Contains(err.Error(), "another key") {
		t.Fatalf("wrong signer: %v", err)
	}
}

func sha256Bytes(s string) []byte { h := sha256Of([]byte(s)); return h[:] }

func TestMainnetTreeURLParses(t *testing.T) {
	for _, u := range Mainnet().DNSTrees {
		if _, err := parseTreeURL(u); err != nil {
			t.Fatal(err)
		}
	}
}

func TestParseKad(t *testing.T) {
	// type 0x02, PongMessage{echo: 7}
	typ, msg, err := parseKad([]byte{KadPong, 0x10, 0x07})
	if err != nil || typ != KadPong || msg.(*pbp2p.PongMessage).Echo != 7 {
		t.Fatalf("%v %v %v", typ, msg, err)
	}
	for _, bad := range [][]byte{nil, {KadPing}, {0x09, 0x00}, {KadPing, 0xff}, make([]byte, maxDiscoveryPacket)} {
		if _, _, err := parseKad(bad); err == nil {
			t.Fatalf("accepted %d bytes %x", len(bad), bad[:min(len(bad), 4)])
		}
	}
}

func TestDiscover(t *testing.T) {
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	go func() {
		buf := make([]byte, maxDiscoveryPacket)
		for {
			n, from, err := conn.ReadFromUDP(buf)
			if err != nil {
				return
			}
			typ, _, err := parseKad(buf[:n])
			if err != nil {
				continue
			}
			var reply []byte
			switch typ {
			case KadPing:
				reply, _ = encodeMsg(KadPong, &pbp2p.PongMessage{Echo: 7})
			case KadFindNode:
				reply, _ = encodeMsg(KadNeighbors, &pbp2p.Neighbours{Neighbours: []*pbp2p.Endpoint{{Address: []byte("127.0.0.1"), Port: 9}}})
			}
			conn.WriteToUDP(reply, from)
		}
	}()
	// By default the loopback neighbour is neither returned nor pinged.
	strict := newTestManager(t, Config{})
	sctx, scancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer scancel()
	if got, err := strict.Discover(sctx, []string{conn.LocalAddr().String()}); err != nil || len(got) != 0 {
		t.Fatalf("private neighbour not filtered: %v err %v", got, err)
	}
	m := newTestManager(t, Config{AllowPrivateDiscovered: true})
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	got, err := m.Discover(ctx, []string{conn.LocalAddr().String()})
	if err != nil || !slices.Equal(got, []string{"127.0.0.1:9"}) {
		t.Fatalf("got %v err %v", got, err)
	}
}
