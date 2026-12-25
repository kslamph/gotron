package p2p

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/kslamph/gotron/pb/core"
	pbp2p "github.com/kslamph/gotron/pb/p2p"
	"github.com/kslamph/gotron/pkg/tron"
)

// HeadStrategy selects what a stateless node reports in the chain HELLO when
// it dials a peer.
type HeadStrategy int

const (
	// HeadMirror waits for the peer's HELLO and echoes its head and solid
	// block ids. java-tron compares our head with the head in its own HELLO,
	// so equality clears both sync flags and gossip starts immediately.
	HeadMirror HeadStrategy = iota
	// HeadGenesis reports genesis. java-tron keeps the connection but never
	// sends inventory (needSyncFromUs stays set). For experiments only.
	HeadGenesis
	// HeadGenesisSync reports genesis and then clears needSyncFromUs with
	// SYNC_BLOCK_CHAIN requests.
	HeadGenesisSync
)

const (
	transportVersion = 1 // Parameter.version: enables CompressMessage
	nodeTypeLite     = 1
	nodeIDLen        = 64
)

// ChainState is the head and solidified block a node advertises.
type ChainState struct {
	Head, Solid tron.BlockID
}

// ErrGenesisMismatch means the peer is on a different chain.
var ErrGenesisMismatch = errors.New("p2p: genesis block mismatch")

// DisconnectError reports a peer-initiated disconnect or handshake rejection.
type DisconnectError struct {
	Layer  string // "p2p", "p2p-hello" or "chain"
	Code   int32
	Reason string
}

func (e *DisconnectError) Error() string {
	return fmt.Sprintf("p2p: peer disconnected (%s layer): %s(%d)", e.Layer, e.Reason, e.Code)
}

func parseDisconnect(msg []byte) error {
	if msg[0] == MsgDisconnect {
		var d pbp2p.P2PDisconnectMessage
		if err := proto.Unmarshal(msg[1:], &d); err != nil {
			return fmt.Errorf("%w: disconnect: %v", ErrBadFrame, err)
		}
		return &DisconnectError{Layer: "p2p", Code: int32(d.Reason), Reason: d.Reason.String()}
	}
	var d core.DisconnectMessage
	if err := proto.Unmarshal(msg[1:], &d); err != nil {
		return fmt.Errorf("%w: disconnect: %v", ErrBadFrame, err)
	}
	return &DisconnectError{Layer: "chain", Code: int32(d.Reason), Reason: d.Reason.String()}
}

var helloCodes = map[int32]string{
	1: "TOO_MANY_PEERS", 2: "DIFFERENT_VERSION", 3: "TIME_BANNED",
	4: "DUPLICATE_PEER", 5: "MAX_CONNECTION_WITH_SAME_IP",
}

type identity struct {
	nodeID []byte
	ip     string
	port   int32
}

func (i identity) endpoint() *pbp2p.Endpoint {
	return &pbp2p.Endpoint{NodeId: i.nodeID, Address: []byte(i.ip), Port: i.port}
}

func (i identity) coreEndpoint() *core.Endpoint {
	return &core.Endpoint{NodeId: i.nodeID, Address: []byte(i.ip), Port: i.port}
}

type transport struct {
	conn       net.Conn
	br         *bufio.Reader
	compressed bool
}

func (t *transport) read() ([]byte, error) {
	limit := MaxPreHandshakeLen
	if t.compressed {
		limit = MaxMessageLen
	}
	frame, err := readFrame(t.br, limit)
	if err != nil {
		return nil, err
	}
	if t.compressed {
		if frame, err = decompress(frame); err != nil {
			return nil, err
		}
	}
	if len(frame) == 0 {
		return nil, fmt.Errorf("%w: empty message", ErrBadFrame)
	}
	return frame, nil
}

func (t *transport) write(msg []byte) error {
	limit := MaxPreHandshakeLen
	if t.compressed {
		limit = MaxMessageLen
		var err error
		if msg, err = compress(msg); err != nil {
			return err
		}
	}
	out, err := appendFrame(nil, msg, limit)
	if err != nil {
		return err
	}
	_, err = t.conn.Write(out)
	return err
}

func (t *transport) writeMsg(typ byte, body proto.Message) error {
	b, err := encodeMsg(typ, body)
	if err != nil {
		return err
	}
	return t.write(b)
}

type handshakeResult struct {
	transport *pbp2p.HelloMessage
	chain     *core.HelloMessage
	peerState ChainState
}

type handshakeParams struct {
	self     identity
	network  Network
	strategy HeadStrategy
	// local is what an accepting node advertises; it must speak first or two
	// mirroring nodes would wait on each other.
	local ChainState
}

func blockIDMsg(id tron.BlockID) *core.HelloMessage_BlockId {
	return &core.HelloMessage_BlockId{Hash: id.Bytes(), Number: int64(id.Height())}
}

func parseBlockID(m *core.HelloMessage_BlockId) (tron.BlockID, error) {
	var id tron.BlockID
	if len(m.GetHash()) != len(id) {
		return id, fmt.Errorf("%w: block id length %d", ErrBadFrame, len(m.GetHash()))
	}
	copy(id[:], m.Hash)
	if m.Number < 0 || id.Height() != uint64(m.Number) {
		return id, fmt.Errorf("%w: block id height %d != number %d", ErrBadFrame, id.Height(), m.Number)
	}
	return id, nil
}

func (p handshakeParams) chainHello(state ChainState, lowest int64) *core.HelloMessage {
	h := &core.HelloMessage{
		From:           p.self.coreEndpoint(), // node id must equal the transport one
		Version:        p.network.ID,
		Timestamp:      time.Now().UnixMilli(),
		GenesisBlockId: blockIDMsg(p.network.Genesis),
		SolidBlockId:   blockIDMsg(state.Solid),
		HeadBlockId:    blockIDMsg(state.Head),
		LowestBlockNum: lowest,
		CodeVersion:    []byte("gotron"),
	}
	if lowest > 1 {
		h.NodeType = nodeTypeLite
	}
	return h
}

func (p handshakeParams) transportHello() *pbp2p.HelloMessage {
	return &pbp2p.HelloMessage{
		From:      p.self.endpoint(),
		NetworkId: p.network.ID,
		Timestamp: time.Now().UnixMilli(),
		Version:   transportVersion,
	}
}

func readTransportHello(t *transport, networkID int32) (*pbp2p.HelloMessage, error) {
	msg, err := t.read()
	if err != nil {
		return nil, err
	}
	if msg[0] == MsgDisconnect {
		return nil, parseDisconnect(msg)
	}
	if msg[0] != MsgHello {
		return nil, fmt.Errorf("%w: expected p2p HELLO, got type %#02x", ErrBadFrame, msg[0])
	}
	h := new(pbp2p.HelloMessage)
	if err := proto.Unmarshal(msg[1:], h); err != nil {
		return nil, fmt.Errorf("%w: p2p HELLO: %v", ErrBadFrame, err)
	}
	if h.Code != 0 {
		return nil, &DisconnectError{Layer: "p2p-hello", Code: h.Code, Reason: helloCodes[h.Code]}
	}
	if h.NetworkId != networkID {
		return nil, fmt.Errorf("p2p: network id %d, want %d", h.NetworkId, networkID)
	}
	if len(h.From.GetNodeId()) != nodeIDLen {
		return nil, fmt.Errorf("%w: node id length %d", ErrBadFrame, len(h.From.GetNodeId()))
	}
	return h, nil
}

// readChainHello consumes messages until the chain HELLO arrives.
func readChainHello(t *transport, p handshakeParams, res *handshakeResult) error {
	for i := 0; i < 16; i++ {
		msg, err := t.read()
		if err != nil {
			return err
		}
		switch msg[0] {
		case MsgDisconnect, MsgChainDisconnect:
			return parseDisconnect(msg)
		case MsgPing:
			if err := t.writeMsg(MsgPong, &pbp2p.KeepAliveMessage{Timestamp: time.Now().UnixMilli()}); err != nil {
				return err
			}
		case MsgChainHello:
			h := new(core.HelloMessage)
			if err := proto.Unmarshal(msg[1:], h); err != nil {
				return fmt.Errorf("%w: chain HELLO: %v", ErrBadFrame, err)
			}
			genesis, err := parseBlockID(h.GenesisBlockId)
			if err != nil {
				return err
			}
			if genesis != p.network.Genesis {
				return fmt.Errorf("%w: peer %s, want %s", ErrGenesisMismatch, genesis, p.network.Genesis)
			}
			if res.peerState.Head, err = parseBlockID(h.HeadBlockId); err != nil {
				return err
			}
			if res.peerState.Solid, err = parseBlockID(h.SolidBlockId); err != nil {
				return err
			}
			res.chain = h
			return nil
		default:
			return fmt.Errorf("%w: message %#02x before chain HELLO", ErrBadFrame, msg[0])
		}
	}
	return fmt.Errorf("%w: no chain HELLO", ErrBadFrame)
}

// dialHandshake runs both handshake layers on an outbound connection.
func dialHandshake(t *transport, p handshakeParams) (*handshakeResult, error) {
	if err := t.writeMsg(MsgHello, p.transportHello()); err != nil {
		return nil, err
	}
	hello, err := readTransportHello(t, p.network.ID)
	if err != nil {
		return nil, err
	}
	t.compressed = hello.Version >= 1
	res := &handshakeResult{transport: hello}
	if err := readChainHello(t, p, res); err != nil {
		return nil, err
	}
	state, lowest := res.peerState, int64(res.peerState.Head.Height())
	if p.strategy != HeadMirror {
		state, lowest = ChainState{Head: p.network.Genesis, Solid: p.network.Genesis}, 0
	}
	if err := t.writeMsg(MsgChainHello, p.chainHello(state, lowest)); err != nil {
		return nil, err
	}
	return res, nil
}

// acceptHandshake runs both layers on an inbound connection.
func acceptHandshake(t *transport, p handshakeParams) (*handshakeResult, error) {
	hello, err := readTransportHello(t, p.network.ID)
	if err != nil {
		return nil, err
	}
	// The reply precedes compression.
	if err := t.writeMsg(MsgHello, p.transportHello()); err != nil {
		return nil, err
	}
	t.compressed = hello.Version >= 1
	if err := t.writeMsg(MsgChainHello, p.chainHello(p.local, int64(p.local.Head.Height()))); err != nil {
		return nil, err
	}
	res := &handshakeResult{transport: hello}
	if err := readChainHello(t, p, res); err != nil {
		return nil, err
	}
	return res, nil
}
