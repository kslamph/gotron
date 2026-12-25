package p2p

import (
	"errors"
	"fmt"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"
)

var errWire = errors.New("p2p: malformed protobuf")

// bytesFields returns every length-delimited value of field num, sliced from b
// without re-marshalling, so hashes are taken over the sender's exact bytes.
func bytesFields(b []byte, num protowire.Number) ([][]byte, error) {
	var out [][]byte
	for len(b) > 0 {
		n, typ, l := protowire.ConsumeTag(b)
		if l < 0 {
			return nil, errWire
		}
		b = b[l:]
		if n == num && typ == protowire.BytesType {
			v, l := protowire.ConsumeBytes(b)
			if l < 0 {
				return nil, errWire
			}
			out = append(out, v)
			b = b[l:]
			continue
		}
		l = protowire.ConsumeFieldValue(n, typ, b)
		if l < 0 {
			return nil, errWire
		}
		b = b[l:]
	}
	return out, nil
}

func bytesField(b []byte, num protowire.Number) ([]byte, error) {
	v, err := bytesFields(b, num)
	if err != nil {
		return nil, err
	}
	if len(v) != 1 {
		return nil, fmt.Errorf("%w: field %d occurs %d times", errWire, num, len(v))
	}
	return v[0], nil
}

// txID is SHA256 of Transaction.raw_data (field 1).
func txID(tx []byte) (tron.Hash, error) {
	raw, err := bytesField(tx, 1)
	if err != nil {
		return tron.Hash{}, err
	}
	return crypto.SHA256(raw), nil
}

// blockRawData returns Block.block_header(2).raw_data(1).
func blockRawData(block []byte) ([]byte, error) {
	hdr, err := bytesField(block, 2)
	if err != nil {
		return nil, err
	}
	return bytesField(hdr, 1)
}
