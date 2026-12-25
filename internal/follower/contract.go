package follower

import (
	"context"

	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

// BlockSource serves canonical blocks by height from a trusted-enough
// upstream. The engine uses it to repair gaps; every returned block is still
// validated like a gossiped one, except that WitnessSignerPolicy is not asked:
// it knows only the current witnesses, and a gap may reach back before they
// were elected. That also admits its blocks with a post-quantum witness
// signature, which cannot be verified here. The source must therefore be as trusted as the policy's own
// origin. A height the source does not have yet is an error.
type BlockSource interface {
	BlockByNum(ctx context.Context, num int64) (*core.Block, error)
}

// BlockSyncer is optionally implemented by a P2PTransport that can pull
// missing blocks from peers. *p2p.Manager implements it.
type BlockSyncer interface {
	// SyncBlocks pulls the blocks that follow the newest summary block a
	// peer knows, using one peer at a time, and returns nil once that peer
	// has nothing newer. summary is our canonical chain, oldest first,
	// 1..30 ids. deliver gets each batch in ascending height order on the
	// calling goroutine; the next batch is requested only after it returns,
	// and an error from it ends the sync and is returned. Delivered blocks
	// do not also go through the OnBlock callback.
	SyncBlocks(ctx context.Context, summary []tron.BlockID, deliver func([]*core.Block) error) error
}

// SignerPolicy decides whether signer may sign blocks of witness. It must be
// safe for concurrent use and must not block on I/O.
type SignerPolicy interface {
	AllowSigner(witness, signer tron.Address) bool
}
