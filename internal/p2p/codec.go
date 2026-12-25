package p2p

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/golang/snappy"
	"google.golang.org/protobuf/proto"

	pbp2p "github.com/kslamph/gotron/pb/p2p"
)

// Frame limits (java-tron Parameter). Both are exclusive: a declared length
// greater than or equal to the limit is rejected.
const (
	MaxPreHandshakeLen = 1024
	MaxMessageLen      = 5 * 1024 * 1024
)

// Transport-layer (:p2p) message types. The first payload byte is >= 0x80.
const (
	MsgPing       byte = 0xff
	MsgPong       byte = 0xfe
	MsgHello      byte = 0xfd
	MsgStatus     byte = 0xfc
	MsgDisconnect byte = 0xfb
)

// Chain-layer (framework) message types. The first payload byte is < 0x80.
const (
	MsgBlock           byte = 0x02
	MsgTransactions    byte = 0x03
	MsgInventory       byte = 0x06
	MsgFetchInvData    byte = 0x07
	MsgSyncBlockChain  byte = 0x08
	MsgChainInventory  byte = 0x09
	MsgPbftCommit      byte = 0x14
	MsgChainHello      byte = 0x20
	MsgChainDisconnect byte = 0x21
	MsgPbft            byte = 0x34
)

var (
	ErrFrameTooLarge = errors.New("p2p: frame length over limit")
	ErrBadFrame      = errors.New("p2p: malformed frame")
)

// readFrame reads one varint32-length-prefixed frame whose length is < limit.
func readFrame(r *bufio.Reader, limit int) ([]byte, error) {
	var n uint64
	for shift := 0; ; shift += 7 {
		b, err := r.ReadByte()
		if err != nil {
			return nil, err
		}
		n |= uint64(b&0x7f) << shift
		if b < 0x80 {
			break
		}
		if shift == 28 {
			return nil, fmt.Errorf("%w: varint32 too long", ErrBadFrame)
		}
	}
	if n >= uint64(limit) {
		return nil, fmt.Errorf("%w: %d >= %d", ErrFrameTooLarge, n, limit)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

// appendFrame appends the varint32 length prefix and payload to dst.
func appendFrame(dst, payload []byte, limit int) ([]byte, error) {
	if len(payload) >= limit {
		return dst, fmt.Errorf("%w: %d >= %d", ErrFrameTooLarge, len(payload), limit)
	}
	dst = binary.AppendUvarint(dst, uint64(len(payload)))
	return append(dst, payload...), nil
}

// compress wraps a typed message in Connect.CompressMessage, using Snappy
// block format only when it is strictly smaller (ProtoUtil.compressMessage).
func compress(msg []byte) ([]byte, error) {
	cm := &pbp2p.CompressMessage{Type: pbp2p.CompressMessage_uncompress, Data: msg}
	if c := snappy.Encode(nil, msg); len(c) < len(msg) {
		cm.Type, cm.Data = pbp2p.CompressMessage_snappy, c
	}
	return proto.Marshal(cm)
}

// decompress reverses compress, bounding the decoded size before allocating.
func decompress(frame []byte) ([]byte, error) {
	var cm pbp2p.CompressMessage
	if err := proto.Unmarshal(frame, &cm); err != nil {
		return nil, fmt.Errorf("%w: CompressMessage: %v", ErrBadFrame, err)
	}
	switch cm.Type {
	case pbp2p.CompressMessage_uncompress:
		return cm.Data, nil
	case pbp2p.CompressMessage_snappy:
		n, err := snappy.DecodedLen(cm.Data)
		if err != nil {
			return nil, fmt.Errorf("%w: snappy: %v", ErrBadFrame, err)
		}
		if n >= MaxMessageLen {
			return nil, fmt.Errorf("%w: uncompressed %d", ErrFrameTooLarge, n)
		}
		out, err := snappy.Decode(nil, cm.Data)
		if err != nil {
			return nil, fmt.Errorf("%w: snappy: %v", ErrBadFrame, err)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("%w: compress type %d", ErrBadFrame, cm.Type)
	}
}

// encodeMsg prepends the message type byte to the marshalled body.
func encodeMsg(typ byte, body proto.Message) ([]byte, error) {
	return proto.MarshalOptions{}.MarshalAppend([]byte{typ}, body)
}
