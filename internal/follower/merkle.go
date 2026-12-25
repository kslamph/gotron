package follower

import (
	"crypto/sha256"
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/kslamph/gotron/pb/core"
	gcrypto "github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"
)

// TxMerkleHash returns the Merkle leaf hash java-tron uses for one
// transaction: SHA256(Transaction.toByteArray()) — the SHA256 of the
// *entire* marshaled Transaction (raw_data, signatures and ret if present),
// NOT the TxID (SHA256(raw_data)).
func TxMerkleHash(tx *core.Transaction) (tron.Hash, error) {
	if tx == nil {
		return tron.Hash{}, fmt.Errorf("%w: nil transaction", ErrInvalidTransaction)
	}
	b, err := proto.Marshal(tx)
	if err != nil {
		return tron.Hash{}, fmt.Errorf("%w: marshal transaction: %v", ErrInvalidTransaction, err)
	}
	sum := sha256.Sum256(b)
	var h tron.Hash
	copy(h[:], sum[:])
	return h, nil
}

// TxTrieRoot computes a block's txTrieRoot exactly as java-tron does
// (BlockCapsule.calcMerkleRoot + utils.MerkleTree.build):
//
//   - no transactions -> the zero hash (calcMerkleRoot returns ZERO_HASH
//     before MerkleTree.build is ever called);
//   - leaves are TxMerkleHash(full Transaction bytes) per transaction;
//   - parents are SHA256(leftHash || rightHash);
//   - an odd leftover node at any level is *promoted unchanged* to the
//     next level (MerkleTree.createLeaf(left, nil) keeps left.hash), it
//     is never duplicated;
//   - a single leaf is the root itself.
func TxTrieRoot(txs []*core.Transaction) (tron.Hash, error) {
	if len(txs) == 0 {
		return tron.Hash{}, nil
	}
	level := make([]tron.Hash, 0, len(txs))
	for _, tx := range txs {
		h, err := TxMerkleHash(tx)
		if err != nil {
			return tron.Hash{}, err
		}
		level = append(level, h)
	}
	for len(level) > 1 {
		next := make([]tron.Hash, 0, (len(level)+1)/2)
		for i := 0; i < len(level); i += 2 {
			if i+1 >= len(level) {
				next = append(next, level[i]) // odd leaf promoted unchanged
				continue
			}
			next = append(next, gcrypto.SHA256(level[i][:], level[i+1][:]))
		}
		level = next
	}
	return level[0], nil
}

// CalcTxTrieRoot is an alias for TxTrieRoot.
func CalcTxTrieRoot(txs []*core.Transaction) (tron.Hash, error) { return TxTrieRoot(txs) }

// ValidateTxTrieRoot reports whether block's header txTrieRoot equals the
// root computed from its transactions. A missing (empty) txTrieRoot is
// treated as the zero hash.
func ValidateTxTrieRoot(block *core.Block) error {
	if block == nil || block.GetBlockHeader() == nil || block.GetBlockHeader().GetRawData() == nil {
		return fmt.Errorf("%w: nil block header", ErrInvalidBlock)
	}
	raw := block.GetBlockHeader().GetRawData()
	want, err := TxTrieRoot(block.GetTransactions())
	if err != nil {
		return err
	}
	got := raw.GetTxTrieRoot()
	if len(got) == 0 {
		if want.IsZero() {
			return nil
		}
		return fmt.Errorf("%w: txTrieRoot missing, want %x", ErrInvalidBlock, want[:])
	}
	if len(got) != 32 {
		return fmt.Errorf("%w: txTrieRoot %d bytes, want 32", ErrInvalidBlock, len(got))
	}
	var g tron.Hash
	copy(g[:], got)
	if g != want {
		return fmt.Errorf("%w: txTrieRoot mismatch at height %d: header %x computed %x",
			ErrInvalidBlock, raw.GetNumber(), g[:], want[:])
	}
	return nil
}

// ComputeBlockID returns the block ID java-tron assigns: SHA256 of the
// marshaled BlockHeader.raw_data with bytes [0:8] replaced by the
// big-endian height (BlockCapsule.getBlockId).
func ComputeBlockID(block *core.Block) (tron.BlockID, error) {
	if block == nil || block.GetBlockHeader() == nil || block.GetBlockHeader().GetRawData() == nil {
		return tron.BlockID{}, fmt.Errorf("%w: nil block header", ErrInvalidBlock)
	}
	raw := block.GetBlockHeader().GetRawData()
	if raw.GetNumber() < 0 {
		return tron.BlockID{}, fmt.Errorf("%w: negative block number %d", ErrInvalidBlock, raw.GetNumber())
	}
	b, err := proto.Marshal(raw)
	if err != nil {
		return tron.BlockID{}, fmt.Errorf("%w: marshal raw_data: %v", ErrInvalidBlock, err)
	}
	h := sha256.Sum256(b)
	return tron.NewBlockID(uint64(raw.GetNumber()), h), nil
}
