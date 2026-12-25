package tvm

import (
	"crypto/sha256"
	"encoding/binary"

	"github.com/ethereum/go-ethereum/crypto"
	"github.com/holiman/uint256"
)

// AddressPrefix is the first byte of every TRON address.
const AddressPrefix = 0x41

// TronAddr is a 21-byte TRON address (0x41 || 20 bytes), the only form that
// crosses the StateDB boundary.
type TronAddr [21]byte

// EVMAddr is the 20-byte form seen by contract code.
type EVMAddr [20]byte

// Hash is a 32-byte word: hashes, storage keys and values, log topics.
type Hash [32]byte

// Tron adds the TRON prefix.
func (a EVMAddr) Tron() TronAddr {
	var t TronAddr
	t[0] = AddressPrefix
	copy(t[1:], a[:])
	return t
}

// EVM strips the TRON prefix.
func (a TronAddr) EVM() EVMAddr { return EVMAddr(a[1:]) }

// wordAddr takes the low 160 bits of a stack word (java DataWord.toTronAddress).
func wordAddr(w *uint256.Int) TronAddr { return EVMAddr(w.Bytes20()).Tron() }

// addrWord is the clean 160-bit form pushed by ADDRESS, CALLER and ORIGIN.
func addrWord(a TronAddr) uint256.Int {
	var w uint256.Int
	w.SetBytes(a[1:])
	return w
}

// fullAddrWord keeps the 0x41 byte. java-tron pushes new DataWord(21 bytes) for
// CREATE/CREATE2 results and COINBASE, and ecrecover returns the same shape.
func fullAddrWord(a TronAddr) uint256.Int {
	var w uint256.Int
	w.SetBytes(a[:])
	return w
}

// Keccak256 hashes the concatenation of the inputs.
func Keccak256(data ...[]byte) Hash { return Hash(crypto.Keccak256Hash(data...)) }

func sha256Sum(b []byte) Hash { return sha256.Sum256(b) }

// hashToAddr is java Hash.sha3omit12: 0x41 || keccak256(data)[12:].
func hashToAddr(data ...[]byte) TronAddr {
	h := Keccak256(data...)
	return EVMAddr(h[12:]).Tron()
}

// DeployAddress is the address of a CreateSmartContract transaction:
// keccak256(txID || ownerAddress21)[12:].
func DeployAddress(txID Hash, owner TronAddr) TronAddr {
	return hashToAddr(txID[:], owner[:])
}

// CreateAddress is the CREATE opcode address:
// keccak256(rootTxID || uint64be(nonce))[12:]. The creator is not an input.
func CreateAddress(rootTxID Hash, nonce uint64) TronAddr {
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], nonce)
	return hashToAddr(rootTxID[:], n[:])
}

// Create2Address is keccak256(0x41 || sender20 || salt || keccak256(code))[12:].
func Create2Address(sender TronAddr, salt Hash, code []byte) TronAddr {
	codeHash := Keccak256(code)
	return hashToAddr(sender[:], salt[:], codeHash[:])
}

// Log is an emitted event. Address is the emitting contract.
type Log struct {
	Address TronAddr
	Topics  []Hash
	Data    []byte
}

// word is a 256-bit stack word.
type word = uint256.Int
