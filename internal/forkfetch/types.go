package forkfetch

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
)

// Address is a 21-byte TRON address (0x41 prefix). Self-contained so it can
// be aliased to pkg/tron.
type Address [21]byte

// Hash is a 32-byte value: block id, code hash, storage slot or storage word.
type Hash [32]byte

const addressPrefix = 0x41

// AddressFromEVM prefixes a 20-byte EVM address with 0x41.
func AddressFromEVM(a [20]byte) Address {
	var out Address
	out[0] = addressPrefix
	copy(out[1:], a[:])
	return out
}

// ParseAddress accepts 20-byte or 41-prefixed 21-byte hex, with optional 0x.
func ParseAddress(s string) (Address, error) {
	b, err := decodeHex(s)
	if err != nil {
		return Address{}, fmt.Errorf("forkfetch: address %q: %w", s, err)
	}
	switch {
	case len(b) == 20:
		return AddressFromEVM([20]byte(b)), nil
	case len(b) == 21 && b[0] == addressPrefix:
		return Address(b), nil
	}
	return Address{}, fmt.Errorf("forkfetch: address %q: want 20 bytes, or 21 bytes starting 0x41", s)
}

// EVM returns the address without its 0x41 prefix.
func (a Address) EVM() [20]byte { return [20]byte(a[1:]) }

// Hex returns the 42-character "41..." form used by /wallet/*.
func (a Address) Hex() string { return hex.EncodeToString(a[:]) }

// Hex returns 64 hex characters without 0x.
func (h Hash) Hex() string { return hex.EncodeToString(h[:]) }

func decodeHex(s string) ([]byte, error) {
	s = strings.TrimPrefix(s, "0x")
	return hex.DecodeString(s)
}

// HexBytes decodes the hex strings java-tron emits for proto bytes (visible=false).
type HexBytes []byte

func (b *HexBytes) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	v, err := decodeHex(s)
	if err != nil {
		return err
	}
	*b = v
	return nil
}

func (a *Address) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	if s == "" {
		return nil
	}
	v, err := ParseAddress(s)
	if err != nil {
		return err
	}
	*a = v
	return nil
}

func (h *Hash) UnmarshalJSON(data []byte) error {
	var b HexBytes
	if err := b.UnmarshalJSON(data); err != nil {
		return err
	}
	if len(b) == 0 {
		return nil
	}
	if len(b) != len(h) {
		return fmt.Errorf("hash: want 32 bytes, got %d", len(b))
	}
	copy(h[:], b)
	return nil
}
