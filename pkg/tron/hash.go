package tron

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

// Hash is a 32-byte hash (SHA-256 / Keccak-256 output).
type Hash [HashLen]byte

// TxID is a transaction ID: SHA256(raw_data) of a transaction.
type TxID [HashLen]byte

// BlockID is a block ID in TRON's format: SHA256(BlockHeader.raw_data) with
// bytes [0:8] overwritten by the big-endian block height (java-tron
// BlockCapsule.BlockId).
type BlockID [HashLen]byte

var ErrInvalidHash = errors.New("tron: invalid hash")

// Bytes returns a copy of h.
func (h Hash) Bytes() []byte {
	b := make([]byte, HashLen)
	copy(b, h[:])
	return b
}

// Hex returns the 64-char lowercase hex form (no 0x prefix).
func (h Hash) Hex() string { return hex.EncodeToString(h[:]) }

// String returns Hex.
func (h Hash) String() string { return h.Hex() }

// IsZero reports whether h is all zero bytes.
func (h Hash) IsZero() bool { return h == Hash{} }

// TxID converts h to a TxID.
func (h Hash) TxID() TxID { return TxID(h) }

// BlockID converts h to a BlockID (verbatim; height is read from [0:8]).
func (h Hash) BlockID() BlockID { return BlockID(h) }

// HashFromBytes converts a 32-byte slice to a Hash.
func HashFromBytes(b []byte) (Hash, error) {
	var h Hash
	if len(b) != HashLen {
		return h, fmt.Errorf("%w: %d bytes, want %d", ErrInvalidHash, len(b), HashLen)
	}
	copy(h[:], b)
	return h, nil
}

func parseHashHex(s string) ([HashLen]byte, error) {
	var out [HashLen]byte
	t := strings.TrimPrefix(s, "0x")
	t = strings.TrimPrefix(t, "0X")
	if len(t) != 2*HashLen {
		return out, fmt.Errorf("%w: %q, want %d hex chars", ErrInvalidHash, s, 2*HashLen)
	}
	if _, err := hex.Decode(out[:], []byte(t)); err != nil {
		return out, fmt.Errorf("%w: %v", ErrInvalidHash, err)
	}
	return out, nil
}

// ParseHashHex parses 64 hex chars, with optional 0x prefix.
func ParseHashHex(s string) (Hash, error) {
	b, err := parseHashHex(s)
	return Hash(b), err
}

// MustParseHashHex is ParseHashHex that panics on error.
func MustParseHashHex(s string) Hash {
	h, err := ParseHashHex(s)
	if err != nil {
		panic(err)
	}
	return h
}

// --- TxID -------------------------------------------------------------------

// Bytes returns a copy of t.
func (t TxID) Bytes() []byte {
	b := make([]byte, HashLen)
	copy(b, t[:])
	return b
}

// Hex returns the 64-char lowercase hex form (no 0x prefix).
func (t TxID) Hex() string { return hex.EncodeToString(t[:]) }

// String returns Hex.
func (t TxID) String() string { return t.Hex() }

// IsZero reports whether t is all zero bytes.
func (t TxID) IsZero() bool { return t == TxID{} }

// Hash converts t to a Hash.
func (t TxID) Hash() Hash { return Hash(t) }

// ParseTxIDHex parses 64 hex chars, with optional 0x prefix.
func ParseTxIDHex(s string) (TxID, error) {
	b, err := parseHashHex(s)
	return TxID(b), err
}

// --- BlockID ----------------------------------------------------------------

// NewBlockID builds a BlockID from a height and SHA256(header raw_data):
// the result is rawHeaderSHA256 with bytes [0:8] replaced by the
// big-endian height, matching java-tron BlockCapsule.BlockId.
func NewBlockID(height uint64, rawHeaderSHA256 [32]byte) BlockID {
	var id BlockID
	copy(id[:], rawHeaderSHA256[:])
	binary.BigEndian.PutUint64(id[0:8], height)
	return id
}

// Height extracts the block height embedded in bytes [0:8].
func (b BlockID) Height() uint64 { return binary.BigEndian.Uint64(b[0:8]) }

// Bytes returns a copy of b.
func (b BlockID) Bytes() []byte {
	out := make([]byte, HashLen)
	copy(out, b[:])
	return out
}

// Hex returns the 64-char lowercase hex form (no 0x prefix).
func (b BlockID) Hex() string { return hex.EncodeToString(b[:]) }

// String returns Hex.
func (b BlockID) String() string { return b.Hex() }

// IsZero reports whether b is all zero bytes.
func (b BlockID) IsZero() bool { return b == BlockID{} }

// Hash converts b to a Hash.
func (b BlockID) Hash() Hash { return Hash(b) }

// ParseBlockIDHex parses 64 hex chars, with optional 0x prefix.
func ParseBlockIDHex(s string) (BlockID, error) {
	raw, err := parseHashHex(s)
	return BlockID(raw), err
}
