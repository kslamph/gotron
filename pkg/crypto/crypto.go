// Package crypto provides gotron's cryptographic primitives: SHA-256,
// Keccak-256 and secp256k1 signing/recovery matching java-tron ECKey.
package crypto

import (
	"crypto/sha256"

	"github.com/kslamph/gotron/pkg/tron"
	"golang.org/x/crypto/sha3"
)

// SHA256 hashes the concatenation of data parts.
func SHA256(data ...[]byte) tron.Hash {
	h := sha256.New()
	for _, d := range data {
		_, _ = h.Write(d)
	}
	var out tron.Hash
	copy(out[:], h.Sum(nil))
	return out
}

// DoubleSHA256 is SHA256(SHA256(data...)) — the Base58Check checksum hash.
func DoubleSHA256(data ...[]byte) tron.Hash {
	first := SHA256(data...)
	return SHA256(first[:])
}

// Keccak256 hashes the concatenation of data parts with legacy Keccak-256
// (the pre-FIPS padding used by Ethereum/TRON, not SHA3-256).
func Keccak256(data ...[]byte) tron.Hash {
	h := sha3.NewLegacyKeccak256()
	for _, d := range data {
		_, _ = h.Write(d)
	}
	var out tron.Hash
	copy(out[:], h.Sum(nil))
	return out
}

// TxID returns SHA256(rawData), the TRON transaction ID of raw_data bytes.
func TxID(rawData []byte) tron.Hash { return SHA256(rawData) }

// AddressFromPubKeyBytes derives a TRON address from an uncompressed
// public key (0x04 || X || Y, 65 bytes): 0x41 || Keccak256(X||Y)[12:].
func AddressFromPubKeyBytes(uncompressed []byte) (tron.Address, error) {
	return PublicKeyFromBytes(uncompressed).AddressChecked()
}
