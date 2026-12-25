// Package p2ptest provides a scripted TRON peer for tests of code that dials
// one through a p2p.Manager.
package p2ptest

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/kslamph/gotron/internal/p2p"
	"github.com/kslamph/gotron/pb/core"
	pbp2p "github.com/kslamph/gotron/pb/p2p"
	"github.com/kslamph/gotron/pkg/tron"
)

// Peer is the accepting side of one uncompressed connection.
type Peer struct {
	Addr  string
	ready chan struct{} // closed after the handshake
	conn  net.Conn
	in    chan []byte
}

// Listen starts a peer of network that accepts one connection and reports head
// at the given height.
func Listen(t testing.TB, network p2p.Network, head uint64) *Peer {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	p := &Peer{Addr: l.Addr().String(), ready: make(chan struct{}), in: make(chan []byte, 64)}
	go func() {
		conn, err := l.Accept()
		if err != nil {
			return
		}
		t.Cleanup(func() { conn.Close() })
		br := bufio.NewReader(conn)
		read := func() ([]byte, error) {
			n, err := binary.ReadUvarint(br)
			if err != nil {
				return nil, err
			}
			if n == 0 || n > 1<<20 {
				return nil, io.ErrUnexpectedEOF
			}
			b := make([]byte, n)
			_, err = io.ReadFull(br, b)
			return b, err
		}
		p.conn = conn
		if _, err := read(); err != nil { // transport HELLO
			return
		}
		block := func(n uint64) *core.HelloMessage_BlockId {
			return &core.HelloMessage_BlockId{Hash: tron.NewBlockID(n, [32]byte{}).Bytes(), Number: int64(n)}
		}
		if p.write(p2p.MsgHello, &pbp2p.HelloMessage{
			From:      &pbp2p.Endpoint{NodeId: bytes.Repeat([]byte{9}, 64)},
			NetworkId: network.ID,
		}) != nil || p.write(p2p.MsgChainHello, &core.HelloMessage{
			GenesisBlockId: &core.HelloMessage_BlockId{Hash: network.Genesis.Bytes()},
			HeadBlockId:    block(head),
			SolidBlockId:   block(head),
		}) != nil {
			return
		}
		if _, err := read(); err != nil { // the dialer's chain HELLO
			return
		}
		close(p.ready)
		defer close(p.in)
		for {
			msg, err := read()
			if err != nil {
				return
			}
			p.in <- msg
		}
	}()
	return p
}

// Wait blocks until the handshake is done.
func (p *Peer) Wait(t testing.TB) {
	t.Helper()
	select {
	case <-p.ready:
	case <-time.After(5 * time.Second):
		t.Fatal("p2ptest: no handshake")
	}
}

func (p *Peer) write(typ byte, body proto.Message) error {
	b, err := proto.Marshal(body)
	if err != nil {
		return err
	}
	msg := append([]byte{typ}, b...)
	_, err = p.conn.Write(append(binary.AppendUvarint(nil, uint64(len(msg))), msg...))
	return err
}

// Send writes one message. Call Wait first.
func (p *Peer) Send(t testing.TB, typ byte, body proto.Message) {
	t.Helper()
	if err := p.write(typ, body); err != nil {
		t.Fatal(err)
	}
}

// Fetched reports whether this peer is asked for data within d.
func (p *Peer) Fetched(d time.Duration) bool {
	deadline := time.After(d)
	for {
		select {
		case msg, ok := <-p.in:
			if !ok {
				return false
			}
			if msg[0] == p2p.MsgFetchInvData {
				return true
			}
		case <-deadline:
			return false
		}
	}
}
