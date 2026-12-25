package follower

import (
	"crypto/sha256"
	"fmt"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/kslamph/gotron/pb/core"
	gcrypto "github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"
)

// NormalizeSignature validates a TRON signature length (65..68 bytes,
// java-tron PER_SIGN_LENGTH..MAX_PER_SIGN_LENGTH) and returns its first
// 65 bytes with any trailing bytes dropped. java-tron's Rsv.fromSignature
// reads exactly bytes [0:65] (r, s, v); trailing bytes in the 66..68
// range are ignored there but rejected by pkg/crypto.RecoverAddress,
// which requires exactly 65 bytes — hence this slice.
func NormalizeSignature(sig []byte) ([]byte, error) {
	if len(sig) < MinSignatureLength || len(sig) > MaxSignatureLength {
		return nil, fmt.Errorf("%w: signature length %d, want %d..%d",
			ErrInvalidTransaction, len(sig), MinSignatureLength, MaxSignatureLength)
	}
	return sig[:65], nil
}

// RecoverSigner recovers the signer address from a 65..68-byte signature
// over hash, slicing trailing bytes via NormalizeSignature.
func RecoverSigner(hash tron.Hash, sig []byte) (tron.Address, error) {
	s65, err := NormalizeSignature(sig)
	if err != nil {
		return tron.Address{}, err
	}
	return gcrypto.RecoverAddress(hash, s65)
}

// blockNode is one validated block retained by the Tracker.
type blockNode struct {
	block  *core.Block
	id     tron.BlockID
	height int64
	parent tron.BlockID
	// signer is the recovered witness signer (zero when WitnessOff or
	// the genesis empty-signature case and the witness address is
	// unparseable).
	signer tron.Address
	// witnessKey identifies the confirming witness for solidity:
	// recovered signer when available, else header witness_address
	// bytes, else "".
	witnessKey string
}

// validateBlock checks everything a stateless follower can check without
// account state: header presence, non-negative height, BlockID
// consistency with the raw_data bytes (and with expectedID when given),
// parent-hash shape, txTrieRoot (exact java-tron Merkle), and the
// witness signature per cfg.WitnessMode. Transaction signatures inside
// the block are *not* re-verified here (that is the tx pool's pending
// path; block acceptance in java-tron additionally needs account
// permissions/state a follower does not have).
func validateBlock(block *core.Block, expectedID tron.BlockID, cfg Config) (*blockNode, error) {
	if block == nil || block.GetBlockHeader() == nil || block.GetBlockHeader().GetRawData() == nil {
		return nil, fmt.Errorf("%w: nil block header", ErrInvalidBlock)
	}
	hdr := block.GetBlockHeader()
	raw := hdr.GetRawData()
	num := raw.GetNumber()
	if num < 0 {
		return nil, fmt.Errorf("%w: negative block number %d", ErrInvalidBlock, num)
	}
	rawBytes, err := proto.Marshal(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: marshal header raw_data: %v", ErrInvalidBlock, err)
	}
	rawHash := sha256.Sum256(rawBytes)
	id := tron.NewBlockID(uint64(num), rawHash)
	if !expectedID.IsZero() && expectedID != id {
		return nil, fmt.Errorf("%w: block id mismatch: computed %s claimed %s", ErrInvalidBlock, id.Hex(), expectedID.Hex())
	}
	parentBytes := raw.GetParentHash()
	if len(parentBytes) != 0 && len(parentBytes) != tron.HashLen {
		return nil, fmt.Errorf("%w: parentHash %d bytes, want 32", ErrInvalidBlock, len(parentBytes))
	}
	var parent tron.BlockID
	copy(parent[:], parentBytes)

	if err := ValidateTxTrieRoot(block); err != nil {
		return nil, err
	}

	n := &blockNode{block: block, id: id, height: num, parent: parent}
	witnessAddr, witnessParseErr := tron.AddressFromBytes(raw.GetWitnessAddress())
	if witnessParseErr == nil {
		n.witnessKey = string(witnessAddr[:])
	} else if len(raw.GetWitnessAddress()) > 0 {
		n.witnessKey = string(raw.GetWitnessAddress())
	}

	if cfg.WitnessMode == WitnessOff {
		return n, nil
	}
	sig := hdr.GetWitnessSignature()
	if len(sig) == 0 {
		if num == 0 {
			if witnessParseErr == nil {
				n.signer = witnessAddr
			}
			return n, nil
		}
		if hasPQSignature(hdr) {
			// Not verified. RecoveredOnly authenticates no signer anyway, so
			// it loses nothing, and refusing would stall it at this block.
			if cfg.WitnessMode == WitnessRecoveredOnly && witnessParseErr == nil {
				return n, nil
			}
			return nil, fmt.Errorf("%w: post-quantum witness signature at height %d cannot be verified", ErrInvalidBlock, num)
		}
		return nil, fmt.Errorf("%w: missing witness signature at height %d", ErrInvalidBlock, num)
	}
	if len(sig) < MinSignatureLength || len(sig) > MaxSignatureLength {
		return nil, fmt.Errorf("%w: witness signature length %d, want %d..%d",
			ErrInvalidBlock, len(sig), MinSignatureLength, MaxSignatureLength)
	}
	var hash tron.Hash
	copy(hash[:], rawHash[:])
	signer, err := gcrypto.RecoverAddress(hash, sig[:65])
	if err != nil {
		return nil, fmt.Errorf("%w: witness signature recovery at height %d: %v", ErrInvalidBlock, num, err)
	}
	n.signer = signer
	if witnessParseErr == nil {
		n.witnessKey = string(signer[:])
	}
	switch cfg.WitnessMode {
	case WitnessStrict:
		if witnessParseErr != nil {
			return nil, fmt.Errorf("%w: bad witness_address at height %d: %v", ErrInvalidBlock, num, witnessParseErr)
		}
		if signer != witnessAddr {
			return nil, fmt.Errorf("%w: witness signer %s != witness_address %s at height %d",
				ErrInvalidBlock, signer.Hex(), witnessAddr.Hex(), num)
		}
	case WitnessSignerAllowlist:
		if cfg.WitnessAllowlist == nil {
			return nil, fmt.Errorf("%w: signer allowlist empty at height %d", ErrInvalidBlock, num)
		}
		if _, ok := cfg.WitnessAllowlist[signer]; !ok {
			return nil, fmt.Errorf("%w: witness signer %s not allowlisted at height %d", ErrInvalidBlock, signer.Hex(), num)
		}
	case WitnessSignerPolicy:
		if witnessParseErr != nil {
			return nil, fmt.Errorf("%w: bad witness_address at height %d: %v", ErrInvalidBlock, num, witnessParseErr)
		}
		if cfg.SignerPolicy == nil || !cfg.SignerPolicy.AllowSigner(witnessAddr, signer) {
			return nil, fmt.Errorf("%w: signer %s not allowed for witness %s at height %d",
				ErrInvalidBlock, signer.Hex(), witnessAddr.Hex(), num)
		}
	case WitnessRecoveredOnly:
		// Cryptographic validity checked above; signer recorded for
		// solidity. Delegated witness-permission keys pass here.
	default:
		return nil, fmt.Errorf("%w: unknown witness mode %d", ErrInvalidBlock, int(cfg.WitnessMode))
	}
	return n, nil
}

// pqAuthSigField is BlockHeader.pq_auth_sig, the FN-DSA-512 or ML-DSA-44
// signature that java-tron's release_post_quantum branch puts in place of
// witness_signature. Our protobufs predate it, so it is an unknown field.
const pqAuthSigField = 3

func hasPQSignature(hdr *core.BlockHeader) bool {
	for b := []byte(hdr.ProtoReflect().GetUnknown()); len(b) > 0; {
		num, typ, n := protowire.ConsumeField(b)
		if n < 0 {
			return false
		}
		if num == pqAuthSigField && typ == protowire.BytesType {
			return true
		}
		b = b[n:]
	}
	return false
}
