package gotron

import (
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

// Core values.
type (
	Block       = core.Block
	Transaction = core.Transaction
	Address     = tron.Address
	TxID        = tron.TxID
	BlockID     = tron.BlockID
)
