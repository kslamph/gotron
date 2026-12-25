package crypto

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/kslamph/gotron/pkg/tron"
)

var (
	ErrInvalidPrivateKey = errors.New("crypto: invalid private key")
	ErrInvalidPublicKey  = errors.New("crypto: invalid public key")
)

// PrivateKey is a secp256k1 private key. Treat values as secrets; use Zero
// to clear key material when done.
type PrivateKey struct {
	key secp256k1.PrivateKey
}

// GeneratePrivateKey returns a new random private key in [1, N-1].
func GeneratePrivateKey() (*PrivateKey, error) {
	k, err := secp256k1.GeneratePrivateKey()
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidPrivateKey, err)
	}
	return &PrivateKey{key: *k}, nil
}

// PrivateKeyFromBytes parses a 32-byte big-endian private key; 0 and >= N
// are rejected, matching java-tron ECKey.isValidPrivateKey.
func PrivateKeyFromBytes(b []byte) (*PrivateKey, error) {
	if len(b) != 32 {
		return nil, fmt.Errorf("%w: %d bytes, want 32", ErrInvalidPrivateKey, len(b))
	}
	var arr [32]byte
	copy(arr[:], b)
	var scalar secp256k1.ModNScalar
	if overflow := scalar.SetBytes(&arr); overflow != 0 || scalar.IsZero() {
		return nil, fmt.Errorf("%w: scalar out of range [1, N)", ErrInvalidPrivateKey)
	}
	return &PrivateKey{key: secp256k1.PrivateKey{Key: scalar}}, nil
}

// ParsePrivateKeyHex parses 64 hex chars, with optional 0x prefix.
func ParsePrivateKeyHex(s string) (*PrivateKey, error) {
	t := strings.TrimPrefix(s, "0x")
	t = strings.TrimPrefix(t, "0X")
	if len(t) != 64 {
		return nil, fmt.Errorf("%w: %q, want 64 hex chars", ErrInvalidPrivateKey, s)
	}
	b, err := hex.DecodeString(t)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidPrivateKey, err)
	}
	return PrivateKeyFromBytes(b)
}

// MustParsePrivateKeyHex is ParsePrivateKeyHex that panics on error.
func MustParsePrivateKeyHex(s string) *PrivateKey {
	k, err := ParsePrivateKeyHex(s)
	if err != nil {
		panic(err)
	}
	return k
}

// Bytes returns a copy of the 32-byte private key.
func (p *PrivateKey) Bytes() []byte {
	b := p.key.Serialize()
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

// Hex returns the 64-char lowercase hex form (no 0x prefix).
func (p *PrivateKey) Hex() string { return hex.EncodeToString(p.Bytes()) }

// Zero clears the key material.
func (p *PrivateKey) Zero() { p.key.Zero() }

// PublicKey is an uncompressed secp256k1 public key: 0x04 || X || Y.
type PublicKey [65]byte

// PublicKeyFromBytes copies b into a PublicKey. Short inputs are
// zero-padded and long inputs truncated; call IsValid (or AddressChecked)
// before trusting the result.
func PublicKeyFromBytes(b []byte) PublicKey {
	var p PublicKey
	copy(p[:], b)
	return p
}

// Bytes returns a copy of the 65-byte uncompressed key.
func (p PublicKey) Bytes() []byte {
	b := make([]byte, len(p))
	copy(b, p[:])
	return b
}

// Hex returns the lowercase hex form (no 0x prefix, starts with "04").
func (p PublicKey) Hex() string { return hex.EncodeToString(p[:]) }

// String returns Hex.
func (p PublicKey) String() string { return p.Hex() }

// IsValid reports whether p is a 65-byte uncompressed key on the curve.
func (p PublicKey) IsValid() bool {
	if p[0] != 0x04 {
		return false
	}
	_, err := secp256k1.ParsePubKey(p[:])
	return err == nil
}

// AddressChecked derives the TRON address, rejecting malformed keys.
func (p PublicKey) AddressChecked() (tron.Address, error) {
	if !p.IsValid() {
		return tron.Address{}, ErrInvalidPublicKey
	}
	return p.Address(), nil
}

// Address derives the TRON address: 0x41 || Keccak256(pubkey[1:])[12:].
// It assumes p is a valid uncompressed key (see IsValid); derivation from
// a malformed key still returns a deterministic but meaningless address.
func (p PublicKey) Address() tron.Address {
	digest := Keccak256(p[1:])
	var a tron.Address
	a[0] = tron.AddressPrefix
	copy(a[1:], digest[12:])
	return a
}

// PublicKey returns the public key corresponding to p.
func (p *PrivateKey) PublicKey() PublicKey {
	return PublicKeyFromBytes(p.key.PubKey().SerializeUncompressed())
}

// Address returns the TRON address corresponding to p.
func (p *PrivateKey) Address() tron.Address { return p.PublicKey().Address() }

// secpKey exposes the underlying key to the sign/verify code in this package.
func (p *PrivateKey) secpKey() *secp256k1.PrivateKey { return &p.key }
