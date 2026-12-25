package devchain

import (
	"context"
	"crypto/sha256"
	"fmt"

	"github.com/kslamph/gotron/internal/actuator"
	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/internal/follower"
	"github.com/kslamph/gotron/internal/state"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
)

// Broadcast admits a signed transaction.
//   - Pre-validation failures (signature, contract shape, expiration,
//     TAPOS ref_block, fee_limit) reject before inclusion.
//   - Duplicate tx IDs (mempool or already mined) reject with
//     ErrDuplicateTransaction.
//   - StrategyAutomine immediately mines a block containing the tx.
//     A valid tx that fails in the VM (REVERT/OUT_OF_ENERGY/...) IS
//     included with a FAILED receipt and its fees charged; a hard
//     process failure (validation-class execute error or StateDB
//     sticky error) rejects the broadcast and mines no block.
//   - Interval/Manual admit to the mempool and emit PendingTxEvent;
//     txs are packed by the ticker / Mine. A tx that expires before
//     its block timestamp is dropped at packing time (documented).
func (c *Chain) Broadcast(ctx context.Context, tx *core.Transaction) (tron.TxID, error) {
	return c.admit(ctx, tx, false)
}

// BroadcastLocal admits a transaction this process built for an unlocked or
// impersonated account. It must be unsigned; only signature verification is
// skipped, at admission and at mining. Never pass it a client's transaction.
func (c *Chain) BroadcastLocal(ctx context.Context, tx *core.Transaction) (tron.TxID, error) {
	return c.admit(ctx, tx, true)
}

func (c *Chain) admit(ctx context.Context, tx *core.Transaction, local bool) (tron.TxID, error) {
	if err := ctxErr(ctx); err != nil {
		return tron.TxID{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fatal != nil {
		return tron.TxID{}, c.fatal
	}
	validate := c.proc.ValidateTx
	if local {
		validate = c.proc.ValidateLocalTx
	}
	if err := validate(tx); err != nil {
		return tron.TxID{}, err
	}
	id := actuator.TxIDOf(tx)
	if _, dup := c.txs[id]; dup {
		return tron.TxID{}, fmt.Errorf("%w: %s already mined", ErrDuplicateTransaction, id.Hex())
	}
	if _, dup := c.mempoolID[id]; dup {
		return tron.TxID{}, fmt.Errorf("%w: %s already in mempool", ErrDuplicateTransaction, id.Hex())
	}
	if local {
		c.local[tx] = struct{}{}
	}
	switch c.strat {
	case StrategyAutomine:
		_, rejected, err := c.mineBlockLocked(c.tsForNextLocked(0), []*core.Transaction{tx}, true)
		// This transaction's own reason wins over a queued one's.
		if rerr, bad := rejected[id]; bad {
			err = rerr
		}
		if err != nil {
			delete(c.local, tx)
			return tron.TxID{}, err
		}
		return id, nil
	default: // Interval, Manual
		c.mempool = append(c.mempool, tx)
		c.mempoolID[id] = struct{}{}
		c.bus.PublishPendingTx(eventbus.PendingTxEvent{
			TxID:         id,
			Tx:           tx,
			ReceivedAtMs: c.clockMs(),
		})
		return id, nil
	}
}

func ctxErr(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	return ctx.Err()
}

// mineBlockLocked packs mempool txs plus extra (in order) into one
// block at ts. Hard-failed txs are dropped (returned in rejected) and
// their state effects reverted by the actuator; soft VM failures are
// included with receipts. With requireIncluded, a block with zero
// included txs is aborted (context restored) and an error returned —
// used by Automine so a rejected broadcast mines no empty block.
func (c *Chain) mineBlockLocked(ts int64, extra []*core.Transaction, requireIncluded bool) (*core.Block, map[tron.TxID]error, error) {
	if c.fatal != nil {
		return nil, nil, c.fatal
	}
	height := c.headNum + 1
	parentID := c.headID
	deadlineParent := parentID

	// Placeholder ID for the block context during execution (the real
	// ID depends on the tx trie root, known only after execution).
	phRaw := &core.BlockHeaderRaw{
		Timestamp: ts, Number: int64(height),
		ParentHash: parentID.Bytes(), WitnessAddress: c.witness.Bytes(), Version: 1,
	}
	phBytes, err := proto.Marshal(phRaw)
	if err != nil {
		return nil, nil, err
	}
	phID := tron.NewBlockID(height, sha256.Sum256(phBytes))
	c.db.SetBlockContext(height, ts, toTronAddr(c.witness), state.Hash(phID))

	pending := make([]*core.Transaction, 0, len(c.mempool)+len(extra))
	pending = append(pending, c.mempool...)
	pending = append(pending, extra...)

	var included []*core.Transaction
	var infos []*core.TransactionInfo
	var ids []tron.TxID
	rejected := map[tron.TxID]error{}
	for _, tx := range pending {
		id := actuator.TxIDOf(tx)
		process := c.proc.ProcessAt
		if _, ok := c.local[tx]; ok {
			process = c.proc.ProcessLocalAt
		}
		info, ret, err := process(tx, ts, int64(height))
		if err != nil {
			rejected[id] = err
			continue
		}
		// Set Ret on a copy: the pending-tx event, a snapshot mempool or an
		// earlier block may share tx, and the trie root covers Ret.
		tx = proto.Clone(tx).(*core.Transaction)
		tx.Ret = []*core.Transaction_Result{ret}
		included = append(included, tx)
		infos = append(infos, info)
		ids = append(ids, id)
	}
	if requireIncluded && len(included) == 0 {
		// Restore the previous block context; rejected txs already
		// reverted their own effects inside ProcessAt.
		c.db.SetBlockContext(c.headNum, c.headTs, toTronAddr(c.witness), state.Hash(parentID))
		var first error
		for _, tx := range pending {
			if e, ok := rejected[actuator.TxIDOf(tx)]; ok {
				first = e
				break
			}
		}
		if first == nil {
			first = fmt.Errorf("%w: no transaction included", actuator.ErrInvalidTx)
		}
		return nil, rejected, first
	}

	// Drop packed txs (included or hard-rejected) from the mempool.
	if len(pending) > 0 {
		remove := map[tron.TxID]struct{}{}
		for _, tx := range pending {
			remove[actuator.TxIDOf(tx)] = struct{}{}
			delete(c.local, tx)
		}
		kept := c.mempool[:0]
		for _, tx := range c.mempool {
			if _, drop := remove[actuator.TxIDOf(tx)]; !drop {
				kept = append(kept, tx)
			}
		}
		c.mempool = kept
		for id := range remove {
			delete(c.mempoolID, id)
		}
	}

	// From here on a failure leaves executed state without its block.
	root, err := follower.TxTrieRoot(included)
	if err != nil {
		return nil, rejected, c.failLocked(err)
	}
	raw := &core.BlockHeaderRaw{
		Timestamp:      ts,
		TxTrieRoot:     root[:],
		ParentHash:     deadlineParent.Bytes(),
		Number:         int64(height),
		WitnessId:      0,
		WitnessAddress: c.witness.Bytes(),
		Version:        1,
	}
	sig, blockID, err := c.signHeader(raw)
	if err != nil {
		return nil, rejected, c.failLocked(err)
	}
	block := &core.Block{
		Transactions: included,
		BlockHeader:  &core.BlockHeader{RawData: raw, WitnessSignature: sig},
	}
	oldSolid := c.solid
	var target uint64
	if height >= c.solidLag {
		target = height - c.solidLag
	}
	newSolid := min(max(oldSolid, target), height)

	// Later blocks continue from a requested timestamp.
	if c.nextTs != 0 && ts == c.nextTs {
		c.baseMs.Add(ts - c.clockMs())
		c.nextTs = 0
	}

	// Persist (one Pebble batch; no-op for Mem/Fork) before publishing.
	c.db.SetBlockContext(height, ts, toTronAddr(c.witness), state.Hash(blockID))
	records, err := c.blockRecords(height, block, infos)
	if err != nil {
		return nil, rejected, c.failLocked(err)
	}
	if err := c.commitLocked(height, newSolid, blockID, records...); err != nil {
		return nil, rejected, err
	}

	c.byNum[height] = block
	c.byID[blockID] = height
	for i, id := range ids {
		c.txs[id] = included[i]
		c.infos[id] = infos[i]
	}
	c.headNum = height
	c.headID = blockID
	c.headTs = ts
	c.solid = newSolid
	c.proc.RegisterRefBlock(blockID)

	// Events: BlockNew, then BlockSolid for newly solid heights, then
	// contract logs (with the real block ID).
	c.bus.PublishBlock(eventbus.BlockEvent{
		Type: eventbus.BlockNew, Height: int64(height), BlockID: blockID,
		Block: block, TimestampMs: ts,
	})
	for h := oldSolid + 1; h <= newSolid; h++ {
		if b, ok := c.byNum[h]; ok {
			c.bus.PublishBlock(eventbus.BlockEvent{
				Type: eventbus.BlockSolid, Height: int64(h), BlockID: c.headIDForLocked(h),
				Block: b, TimestampMs: ts,
			})
		}
	}
	logIndex := int64(0)
	for i, info := range infos {
		for _, lg := range info.Log {
			ev := logEventLocked(blockID, height, ids[i], logIndex, lg)
			c.bus.PublishLog(ev)
			logIndex++
		}
	}
	return block, rejected, nil
}

func (c *Chain) headIDForLocked(height uint64) tron.BlockID {
	for id, n := range c.byID {
		if n == height {
			return id
		}
	}
	return tron.BlockID{}
}

func logEventLocked(blockID tron.BlockID, height uint64, txID tron.TxID, idx int64, lg *core.TransactionInfo_Log) eventbus.ContractLogEvent {
	ev := eventbus.ContractLogEvent{
		BlockID: blockID, Height: int64(height), TxID: txID, LogIndex: idx,
		RawLog: lg,
	}
	// RawLog.Address is the 20-byte EVM form (java-tron LogInfo); the
	// event's ContractAddress is the 21-byte TRON form.
	if len(lg.Address) == 20 {
		var a tron.Address
		a[0] = tron.AddressPrefix
		copy(a[1:], lg.Address)
		ev.ContractAddress = a
	} else if addr, err := tron.AddressFromBytes(lg.Address); err == nil {
		ev.ContractAddress = addr
	}
	for _, t := range lg.Topics {
		var topic [32]byte
		copy(topic[:], t)
		ev.Topics = append(ev.Topics, topic)
	}
	ev.Data = append([]byte(nil), lg.Data...)
	return ev
}
