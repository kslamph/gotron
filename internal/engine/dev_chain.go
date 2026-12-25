package engine

import (
	"context"

	"github.com/kslamph/gotron/internal/actuator"
	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/internal/follower"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

// Chain reads. devchain locks itself and returns copies.

func notFound(format string, args ...any) error {
	return backend.Errorf(backend.ErrNotFound, format, args...)
}

func height(b *core.Block) int64 { return b.GetBlockHeader().GetRawData().GetNumber() }

func (d *DevBackend) headHeight() int64 {
	n, _ := d.chain.Head()
	return int64(n)
}

// NowBlock returns the head or solid block.
func (d *DevBackend) NowBlock(ctx context.Context, solid bool) (*core.Block, error) {
	if err := d.alive(ctx); err != nil {
		return nil, err
	}
	b := d.chain.NowBlock()
	if solid {
		b = d.chain.SolidBlock()
	}
	if b == nil {
		return nil, notFound("block")
	}
	return b, nil
}

// BlockByNum returns a block. In fork mode the anchor block is header only
// and older blocks are not held.
func (d *DevBackend) BlockByNum(ctx context.Context, num int64, solid bool) (*core.Block, error) {
	if err := d.alive(ctx); err != nil {
		return nil, err
	}
	if num < 0 || solid && uint64(num) > d.chain.SolidHeight() {
		return nil, notFound("block %d", num)
	}
	b, err := d.chain.BlockByNum(uint64(num))
	if err != nil {
		return nil, notFound("block %d", num)
	}
	return b, nil
}

// BlockByID returns a block by ID.
func (d *DevBackend) BlockByID(ctx context.Context, id tron.BlockID) (*core.Block, error) {
	if err := d.alive(ctx); err != nil {
		return nil, err
	}
	b, err := d.chain.BlockByID(id)
	if err != nil {
		return nil, notFound("block %s", id.Hex())
	}
	return b, nil
}

// BlocksByRange returns [start, end) up to the head.
func (d *DevBackend) BlocksByRange(ctx context.Context, start, end int64) ([]*core.Block, error) {
	return query(d, ctx, func() ([]*core.Block, error) { return d.blocksByRange(ctx, start, end) })
}

func (d *DevBackend) blocksByRange(ctx context.Context, start, end int64) ([]*core.Block, error) {
	if err := backend.CheckBlockRange(start, end); err != nil {
		return nil, err
	}
	if start < d.first {
		return nil, notFound("blocks below %d", d.first)
	}
	out := []*core.Block{}
	for n, head := start, d.headHeight(); n < end && n <= head; n++ {
		b, err := d.BlockByNum(ctx, n, false)
		if err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, nil
}

func (d *DevBackend) solidInfo(id tron.TxID, solid bool) (*core.TransactionInfo, error) {
	info, ok := d.chain.TransactionInfoByID(id)
	if !ok || solid && uint64(info.GetBlockNumber()) > d.chain.SolidHeight() {
		return nil, notFound("transaction %s", id.Hex())
	}
	return info, nil
}

// TransactionByID returns a mined transaction.
func (d *DevBackend) TransactionByID(ctx context.Context, id tron.TxID, solid bool) (*core.Transaction, error) {
	if err := d.alive(ctx); err != nil {
		return nil, err
	}
	if _, err := d.solidInfo(id, solid); err != nil {
		return nil, err
	}
	tx, ok := d.chain.TransactionByID(id)
	if !ok {
		return nil, notFound("transaction %s", id.Hex())
	}
	return tx, nil
}

// TransactionInfoByID returns a receipt.
func (d *DevBackend) TransactionInfoByID(ctx context.Context, id tron.TxID, solid bool) (*core.TransactionInfo, error) {
	if err := d.alive(ctx); err != nil {
		return nil, err
	}
	return d.solidInfo(id, solid)
}

// TransactionInfosByBlockNum returns a block's receipts.
func (d *DevBackend) TransactionInfosByBlockNum(ctx context.Context, num int64, solid bool) ([]*core.TransactionInfo, error) {
	if d.mode == backend.ModeFork && num == d.first {
		return nil, notFound("receipts of the fork anchor")
	}
	b, err := d.BlockByNum(ctx, num, solid)
	if err != nil {
		return nil, err
	}
	out := []*core.TransactionInfo{}
	for _, tx := range b.GetTransactions() {
		info, err := d.solidInfo(actuator.TxIDOf(tx), false)
		if err != nil {
			return nil, err
		}
		out = append(out, info)
	}
	return out, nil
}

// GetLogs scans mined blocks. A fork holds no logs at or below its anchor,
// so ranges reaching there are refused rather than answered partially.
func (d *DevBackend) GetLogs(ctx context.Context, q backend.LogQuery) ([]eventbus.ContractLogEvent, error) {
	return query(d, ctx, func() ([]eventbus.ContractLogEvent, error) { return d.getLogs(ctx, q) })
}

func (d *DevBackend) getLogs(ctx context.Context, q backend.LogQuery) ([]eventbus.ContractLogEvent, error) {
	var from, to int64
	if q.BlockID != nil {
		b, err := d.BlockByID(ctx, *q.BlockID)
		if err != nil {
			return nil, err
		}
		from = height(b)
		to = from
	} else {
		var err error
		if from, to, err = q.Range(d.headHeight()); err != nil {
			return nil, err
		}
	}
	if d.mode == backend.ModeFork && from <= d.first && from <= to {
		return nil, notFound("logs at or below the fork anchor %d", d.first)
	}
	out := []eventbus.ContractLogEvent{}
	for n := from; n <= to; n++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		b, err := d.BlockByNum(ctx, n, false)
		if err != nil {
			return nil, err
		}
		if len(b.GetTransactions()) == 0 {
			continue
		}
		id, err := follower.ComputeBlockID(b)
		if err != nil {
			return nil, err
		}
		if q.BlockID != nil && id != *q.BlockID {
			return nil, notFound("block %s is not canonical", q.BlockID.Hex())
		}
		var index int64
		for _, tx := range b.GetTransactions() {
			txid := actuator.TxIDOf(tx)
			info, err := d.solidInfo(txid, false)
			if err != nil {
				return nil, err
			}
			for _, l := range info.GetLog() {
				if ev := backend.NewLogEvent(id, n, txid, index, l); q.Matches(ev) {
					out = append(out, ev)
				}
				index++
			}
		}
	}
	return out, nil
}
