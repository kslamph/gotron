package p2p_test

import (
	"github.com/kslamph/gotron/internal/follower"
	"github.com/kslamph/gotron/internal/p2p"
)

var _ follower.BlockSyncer = (*p2p.Manager)(nil)
