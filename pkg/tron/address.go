// Package tron defines gotron's core value primitives: TRON/EVM addresses,
// hashes and SUN amounts. All types are fixed-size arrays or int64, so they
// are comparable and usable as map keys on hot paths.
package tron

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

// AddressPrefix is the leading byte of every TRON address.
const AddressPrefix = 0x41

// Lengths of the byte forms.
const (
	AddressLen    = 21
	EVMAddressLen = 20
	HashLen       = 32
)

var (
	ErrInvalidAddress  = errors.New("tron: invalid address")
	ErrInvalidChecksum = errors.New("tron: invalid base58 checksum")
	ErrInvalidPrefix   = errors.New("tron: invalid address prefix")
)

// Address is a TRON account/contract address: 0x41 || 20-byte account hash.
type Address [AddressLen]byte

// EVMAddress is a 20-byte Ethereum-style address.
type EVMAddress [EVMAddressLen]byte

// IsZero reports whether a is the zero address (all bytes zero; note this
// also fails IsValidPrefix).
func (a Address) IsZero() bool { return a == Address{} }

// IsValidPrefix reports whether a carries the TRON 0x41 prefix byte.
func (a Address) IsValidPrefix() bool { return a[0] == AddressPrefix }

// Bytes returns a copy of the 21-byte address.
func (a Address) Bytes() []byte {
	b := make([]byte, AddressLen)
	copy(b, a[:])
	return b[:]
}

// AddressFromBytes converts a 21-byte slice (0x41-prefixed) to an Address.
func AddressFromBytes(b []byte) (Address, error) {
	var a Address
	if len(b) != AddressLen {
		return a, fmt.Errorf("%w: %d bytes, want %d", ErrInvalidAddress, len(b), AddressLen)
	}
	if b[0] != AddressPrefix {
		return a, fmt.Errorf("%w: 0x%02x, want 0x%02x", ErrInvalidPrefix, b[0], AddressPrefix)
	}
	copy(a[:], b)
	return a, nil
}

// Hex returns the 42-char lowercase TRON hex form ("41...").
func (a Address) Hex() string { return hex.EncodeToString(a[:]) }

// String returns the Base58Check form.
func (a Address) String() string { return a.Base58() }

// EVM converts a to its 20-byte EVM form (prefix byte stripped).
func (a Address) EVM() EVMAddress {
	var e EVMAddress
	copy(e[:], a[1:])
	return e
}

// FromEVM converts a 20-byte EVM address to a TRON address (0x41-prefixed).
func FromEVM(evm EVMAddress) Address {
	var a Address
	a[0] = AddressPrefix
	copy(a[1:], evm[:])
	return a
}

// --- EVMAddress ------------------------------------------------------------

// IsZero reports whether e is the zero address.
func (e EVMAddress) IsZero() bool { return e == EVMAddress{} }

// Bytes returns a copy of the 20-byte address.
func (e EVMAddress) Bytes() []byte {
	b := make([]byte, EVMAddressLen)
	copy(b, e[:])
	return b[:]
}

// Hex returns the "0x..." lowercase form.
func (e EVMAddress) Hex() string { return "0x" + hex.EncodeToString(e[:]) }

// String returns Hex.
func (e EVMAddress) String() string { return e.Hex() }

// ToTron converts e to a TRON address (0x41-prefixed).
func (e EVMAddress) ToTron() Address { return FromEVM(e) }

// ParseEVMHex parses "0x..." (40 hex chars) or bare 40-char hex.
func ParseEVMHex(s string) (EVMAddress, error) {
	var e EVMAddress
	t := strings.TrimPrefix(s, "0x")
	t = strings.TrimPrefix(t, "0X")
	if len(t) != 2*EVMAddressLen {
		return e, fmt.Errorf("%w: EVM hex %q, want %d hex chars", ErrInvalidAddress, s, 2*EVMAddressLen)
	}
	if _, err := hex.Decode(e[:], []byte(t)); err != nil {
		return EVMAddress{}, fmt.Errorf("%w: %v", ErrInvalidAddress, err)
	}
	return e, nil
}

// MustParseEVMHex is ParseEVMHex that panics on error.
func MustParseEVMHex(s string) EVMAddress {
	e, err := ParseEVMHex(s)
	if err != nil {
		panic(err)
	}
	return e
}

// --- parsing ----------------------------------------------------------------

// ParseHex parses any of:
//   - 42 hex chars "41..." (TRON form), optionally 0x-prefixed
//   - 40 hex chars EVM form, bare or "0x"-prefixed (0x41 is prepended)
func (a *Address) parseHexInto(s string) error {
	t := s
	if strings.HasPrefix(t, "0x") || strings.HasPrefix(t, "0X") {
		t = t[2:]
	}
	switch len(t) {
	case 2 * AddressLen:
		var tmp Address
		if _, err := hex.Decode(tmp[:], []byte(t)); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidAddress, err)
		}
		if tmp[0] != AddressPrefix {
			return fmt.Errorf("%w: 0x%02x, want 0x%02x", ErrInvalidPrefix, tmp[0], AddressPrefix)
		}
		*a = tmp
		return nil
	case 2 * EVMAddressLen:
		e, err := ParseEVMHex(t)
		if err != nil {
			return err
		}
		*a = FromEVM(e)
		return nil
	default:
		return fmt.Errorf("%w: hex %q, want %d or %d hex chars", ErrInvalidAddress, s, 2*AddressLen, 2*EVMAddressLen)
	}
}

// ParseHex parses a TRON or EVM hex address; see Address.parseHexInto.
func ParseHex(s string) (Address, error) {
	var a Address
	if err := a.parseHexInto(s); err != nil {
		return Address{}, err
	}
	return a, nil
}

// MustParseHex is ParseHex that panics on error.
func MustParseHex(s string) Address {
	a, err := ParseHex(s)
	if err != nil {
		panic(err)
	}
	return a
}

// MaxBase58Len caps ParseBase58 input length (a real address is 34 chars);
// the quadratic decoder must never see unbounded untrusted strings.
const MaxBase58Len = 64

// ParseBase58 parses a Base58Check TRON address ("T...").
func ParseBase58(s string) (Address, error) {
	if len(s) > MaxBase58Len {
		return Address{}, fmt.Errorf("%w: %d chars, want <= %d", ErrInvalidAddress, len(s), MaxBase58Len)
	}
	var a Address
	payload, err := base58DecodeCheck(s)
	if err != nil {
		return a, err
	}
	if len(payload) != AddressLen {
		return a, fmt.Errorf("%w: decoded %d bytes, want %d", ErrInvalidAddress, len(payload), AddressLen)
	}
	copy(a[:], payload)
	if a[0] != AddressPrefix {
		return Address{}, fmt.Errorf("%w: 0x%02x, want 0x%02x", ErrInvalidPrefix, a[0], AddressPrefix)
	}
	return a, nil
}

// MustParseBase58 is ParseBase58 that panics on error.
func MustParseBase58(s string) Address {
	a, err := ParseBase58(s)
	if err != nil {
		panic(err)
	}
	return a
}

// Base58 returns the Base58Check encoding ("T...").
func (a Address) Base58() string {
	chk := tronChecksum(a[:])
	full := make([]byte, 0, AddressLen+4)
	full = append(full, a[:]...)
	full = append(full, chk[:]...)
	return base58Encode(full)
}

func tronChecksum(payload []byte) [4]byte {
	first := sha256.Sum256(payload)
	second := sha256.Sum256(first[:])
	var c [4]byte
	copy(c[:], second[:4])
	return c
}

func base58DecodeCheck(s string) ([]byte, error) {
	full, err := base58Decode(s)
	if err != nil {
		return nil, err
	}
	if len(full) < 5 {
		return nil, fmt.Errorf("%w: decoded %d bytes", ErrInvalidAddress, len(full))
	}
	payload, got := full[:len(full)-4], full[len(full)-4:]
	want := tronChecksum(payload)
	for i := range want {
		if got[i] != want[i] {
			return nil, ErrInvalidChecksum
		}
	}
	return payload, nil
}

const base58Alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"

var base58Rev [256]int16

func init() {
	for i := range base58Rev {
		base58Rev[i] = -1
	}
	for i := 0; i < len(base58Alphabet); i++ {
		base58Rev[base58Alphabet[i]] = int16(i)
	}
}

func base58Encode(data []byte) string {
	zeros := 0
	for zeros < len(data) && data[zeros] == 0 {
		zeros++
	}
	// Repeated base-256 -> base-58 division; data is 25 bytes.
	buf := make([]byte, 0, len(data)*2)
	tmp := make([]byte, len(data))
	copy(tmp, data)
	for anyNonZero(tmp) {
		rem := 0
		for i := range tmp {
			acc := rem<<8 | int(tmp[i])
			tmp[i] = byte(acc / 58)
			rem = acc % 58
		}
		buf = append(buf, base58Alphabet[rem])
		if !anyNonZero(tmp) {
			break
		}
	}
	for i := 0; i < zeros; i++ {
		buf = append(buf, '1')
	}
	// Reverse buf in place.
	for l, r := 0, len(buf)-1; l < r; l, r = l+1, r-1 {
		buf[l], buf[r] = buf[r], buf[l]
	}
	return string(buf)
}

func anyNonZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return true
		}
	}
	return false
}

func base58Decode(s string) ([]byte, error) {
	if s == "" {
		return nil, fmt.Errorf("%w: empty base58 string", ErrInvalidAddress)
	}
	zeros := 0
	for zeros < len(s) && s[zeros] == '1' {
		zeros++
	}
	// Size estimate; grow as needed by exact division-free accumulation.
	out := make([]byte, 0, len(s))
	for i := zeros; i < len(s); i++ {
		v := base58Rev[s[i]]
		if v < 0 {
			return nil, fmt.Errorf("%w: invalid base58 character %q", ErrInvalidAddress, s[i])
		}
		carry := int(v)
		for j := len(out) - 1; j >= 0; j-- {
			acc := int(out[j])*58 + carry
			out[j] = byte(acc & 0xff)
			carry = acc >> 8
		}
		for carry > 0 {
			out = append([]byte{byte(carry & 0xff)}, out...)
			carry >>= 8
		}
	}
	full := make([]byte, zeros+len(out))
	copy(full[zeros:], out)
	return full, nil
}
