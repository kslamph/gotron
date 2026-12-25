package crypto

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"runtime"
	"sync"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/decred/dcrd/dcrec/secp256k1/v4/ecdsa"
	"github.com/kslamph/gotron/pkg/tron"
)

var (
	ErrInvalidSignature = errors.New("crypto: invalid signature")
	ErrHighS            = errors.New("crypto: high-S signature")
)

// secp256k1 group order N and N/2 (low-S bound), matching java-tron CURVE.getN().
var (
	curveOrder, _ = new(big.Int).SetString(
		"FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364141", 16)
	halfOrder = new(big.Int).Rsh(new(big.Int).Set(curveOrder), 1)
)

// Sign signs hash with priv (RFC 6979 deterministic, low-S) and returns the
// TRON signature layout [R(32) || S(32) || V(1)] where V = 27 + recoveryID
// in {27, 28} for every practical signature — the same header byte java-tron
// ECKey emits. (A transaction's on-wire signature bytes use V-27, i.e.
// {0, 1}; RecoverAddress accepts both forms.)
func Sign(hash tron.Hash, priv *PrivateKey) ([65]byte, error) {
	var out [65]byte
	if priv == nil {
		return out, fmt.Errorf("%w: nil private key", ErrInvalidSignature)
	}
	compact := ecdsa.SignCompact(priv.secpKey(), hash[:], false)
	// compact: [27+recId || R || S] -> TRON: [R || S || 27+recId]
	copy(out[0:32], compact[1:33])
	copy(out[32:64], compact[33:65])
	out[64] = compact[0]
	return out, nil
}

// SignatureRecoveryID maps a signature V byte to a recovery ID in [0, 3],
// accepting every form java-tron accepts:
//   - 0..7       (TRON on-wire form; java-tron Rsv adds 27 to v < 27,
//     giving headers 27..34, so recovery ID is v % 4)
//   - 27..30     (java-tron ECKey header form)
//   - 31..34     (java-tron header form with the >=31 adjustment)
//
// Note: the TVM ecrecover precompile is stricter (V in {27, 28} only);
// callers needing precompile semantics must validate V separately.
func SignatureRecoveryID(v byte) (int, error) {
	switch {
	case v < 8:
		return int(v) % 4, nil
	case v >= 27 && v <= 30:
		return int(v) - 27, nil
	case v >= 31 && v <= 34:
		return int(v) - 31, nil
	default:
		return 0, fmt.Errorf("%w: V=%d out of range", ErrInvalidSignature, v)
	}
}

// RecoverOptions tunes RecoverAddressWithOptions.
type RecoverOptions struct {
	// RequireLowS rejects signatures with S > N/2. The default (false)
	// matches java-tron, whose strict recovery checks S in [1, N) only.
	RequireLowS bool
}

// RecoverAddress recovers the signer address from a 65-byte TRON signature
// [R || S || V]. V may be 0..7 or 27..34 (see SignatureRecoveryID). R and S
// must lie in [1, N); high-S signatures are accepted, matching java-tron
// ECKey.signatureToKeyBytes strict validation.
func RecoverAddress(hash tron.Hash, sig []byte) (tron.Address, error) {
	return RecoverAddressWithOptions(hash, sig, RecoverOptions{})
}

// RecoverAddressWithOptions is RecoverAddress with malleability options.
func RecoverAddressWithOptions(hash tron.Hash, sig []byte, opts RecoverOptions) (tron.Address, error) {
	if len(sig) != 65 {
		return tron.Address{}, fmt.Errorf("%w: %d bytes, want 65", ErrInvalidSignature, len(sig))
	}
	recID, err := SignatureRecoveryID(sig[64])
	if err != nil {
		return tron.Address{}, err
	}
	r := new(big.Int).SetBytes(sig[0:32])
	s := new(big.Int).SetBytes(sig[32:64])
	if r.Sign() == 0 || r.Cmp(curveOrder) >= 0 {
		return tron.Address{}, fmt.Errorf("%w: R out of range [1, N)", ErrInvalidSignature)
	}
	if s.Sign() == 0 || s.Cmp(curveOrder) >= 0 {
		return tron.Address{}, fmt.Errorf("%w: S out of range [1, N)", ErrInvalidSignature)
	}
	if opts.RequireLowS && s.Cmp(halfOrder) > 0 {
		return tron.Address{}, ErrHighS
	}
	compact := make([]byte, 65)
	compact[0] = byte(27 + recID)
	copy(compact[1:33], sig[0:32])
	copy(compact[33:65], sig[32:64])
	pub, _, err := ecdsa.RecoverCompact(compact, hash[:])
	if err != nil {
		return tron.Address{}, fmt.Errorf("%w: %v", ErrInvalidSignature, err)
	}
	return PublicKeyFromBytes(pub.SerializeUncompressed()).Address(), nil
}

// Verify reports whether sig ([R||S||V]; V ignored) is a valid signature by
// pub over hash. Malformed inputs verify as false.
func Verify(hash tron.Hash, sig [65]byte, pub PublicKey) bool {
	parsed, err := secp256k1.ParsePubKey(pub[:])
	if err != nil {
		return false
	}
	r := new(big.Int).SetBytes(sig[0:32])
	s := new(big.Int).SetBytes(sig[32:64])
	if r.Sign() == 0 || r.Cmp(curveOrder) >= 0 || s.Sign() == 0 || s.Cmp(curveOrder) >= 0 {
		return false
	}
	var rs, ss secp256k1.ModNScalar
	var rb, sb [32]byte
	copy(rb[:], sig[0:32])
	copy(sb[:], sig[32:64])
	if rs.SetBytes(&rb) != 0 || ss.SetBytes(&sb) != 0 {
		return false
	}
	return ecdsa.NewSignature(&rs, &ss).Verify(hash[:], parsed)
}

// VerifyItem is one signature to check in VerifyBatch: the signature must
// recover to Signer over Hash.
type VerifyItem struct {
	Hash      tron.Hash
	Signature [65]byte
	Signer    tron.Address
}

// VerifyBatch verifies items concurrently with up to workers goroutines
// (workers <= 0 means GOMAXPROCS), preserving input order in the result:
// result[i] is true iff items[i].Signature recovers to items[i].Signer
// over items[i].Hash. An already-cancelled context returns ctx.Err().
func VerifyBatch(ctx context.Context, items []VerifyItem, workers int) ([]bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := make([]bool, len(items))
	if len(items) == 0 {
		return out, nil
	}
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	if workers > len(items) {
		workers = len(items)
	}
	jobs := make(chan int)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				addr, err := RecoverAddress(items[i].Hash, items[i].Signature[:])
				out[i] = err == nil && addr == items[i].Signer
			}
		}()
	}
send:
	for i := range items {
		select {
		case <-ctx.Done():
			break send
		case jobs <- i:
		}
	}
	close(jobs)
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
