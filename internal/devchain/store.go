package devchain

// Chain persistence, for a devnet over a persistent StateDB. Every commit is
// one batch holding the state together with the records below, so the stored
// state, blocks and head always agree. The mempool is not stored.

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"

	"github.com/kslamph/gotron/internal/actuator"
	"github.com/kslamph/gotron/internal/follower"
	"github.com/kslamph/gotron/internal/state"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
)

const (
	// formatVersion is the layout of the records below.
	formatVersion = 1

	keyVersion = "version" // formatVersion
	// keyClock is genesis timestamp minus the wall time the chain was
	// created at, so the chain clock continues across restarts.
	keyClock     = "clock"
	keyOffset    = "offset"    // IncreaseTime total
	keyHead      = "head"      // height, solid height, block ID
	keyProposals = "proposals" // gob actuator.ProposalsState
	prefixBlock  = "block/"    // + height: core.Block
	prefixInfo   = "info/"     // + height + index: core.TransactionInfo
)

var (
	// ErrLegacyDataDir reports stored state with no stored chain.
	ErrLegacyDataDir = errors.New("devchain: data directory predates chain persistence; recreate it (it has not been modified)")
	// ErrNotPersisted reports that a commit failed: memory is ahead of the
	// disk, so the chain refuses further writes until it is reopened.
	ErrNotPersisted = errors.New("devchain: chain stopped after a failed commit; restart the node")
)

func blockKey(height uint64) string { return fmt.Sprintf("%s%016x", prefixBlock, height) }

func u64(v uint64) []byte { return binary.BigEndian.AppendUint64(nil, v) }

func checkVersion(v []byte) error {
	if !bytes.Equal(v, u64(formatVersion)) {
		return fmt.Errorf("%w: data directory format %x, this build reads %d", ErrInvalidConfig, v, formatVersion)
	}
	return nil
}

// InspectDataDir reports whether dir holds a stored chain, without modifying
// it. A directory with state but no chain, or with an unknown format, is an
// error.
func InspectDataDir(dir string) (stored bool, err error) {
	hasData, version, err := state.ProbeDir(dir, keyVersion)
	switch {
	case err != nil:
		return false, err
	case version != nil:
		return true, checkVersion(version)
	case hasData:
		return false, fmt.Errorf("%w: %s", ErrLegacyDataDir, dir)
	}
	return false, nil
}

// commitLocked commits the state with the head it belongs to and records.
func (c *Chain) commitLocked(height, solid uint64, id tron.BlockID, records ...state.Record) error {
	var proposals bytes.Buffer
	if c.persist {
		if err := gob.NewEncoder(&proposals).Encode(c.proc.SnapshotProposals()); err != nil {
			return c.failLocked(err)
		}
		records = append(records,
			state.Record{Key: keyHead, Value: append(append(u64(height), u64(solid)...), id[:]...)},
			state.Record{Key: keyOffset, Value: u64(uint64(c.offsetMs.Load()))},
			state.Record{Key: keyClock, Value: u64(uint64(c.baseMs.Load() - c.startRealMs))},
			state.Record{Key: keyProposals, Value: proposals.Bytes()},
		)
	}
	if err := c.db.CommitBlock(height, records...); err != nil {
		return c.failLocked(err)
	}
	return nil
}

// failLocked stops a persistent chain whose memory has moved past its disk.
func (c *Chain) failLocked(err error) error {
	if c.persist && c.fatal == nil {
		c.fatal = fmt.Errorf("%w: %v", ErrNotPersisted, err)
	}
	return err
}

// commitAdminLocked persists a change made between blocks.
func (c *Chain) commitAdminLocked() error {
	if !c.persist {
		return nil
	}
	c.db.SetBlockContext(c.headNum, c.headTs, toTronAddr(c.witness), state.Hash(c.headID))
	return c.commitLocked(c.headNum, c.solid, c.headID)
}

// blockRecords are the records of one new block.
func (c *Chain) blockRecords(height uint64, block *core.Block, infos []*core.TransactionInfo) ([]state.Record, error) {
	if !c.persist {
		return nil, nil
	}
	b, err := proto.Marshal(block)
	if err != nil {
		return nil, err
	}
	out := []state.Record{{Key: blockKey(height), Value: b}}
	for i, info := range infos {
		v, err := proto.Marshal(info)
		if err != nil {
			return nil, err
		}
		out = append(out, state.Record{Key: fmt.Sprintf("%s%016x/%08x", prefixInfo, height, i), Value: v})
	}
	return out, nil
}

// load restores a stored chain into c, reporting false for a new one.
func (c *Chain) load(cfg Config) (bool, error) {
	if !c.persist {
		return false, nil
	}
	version, ok, err := c.db.Record(keyVersion)
	if err != nil {
		return false, err
	}
	if !ok {
		committed, err := c.db.HasCommittedState()
		if err == nil && committed {
			err = ErrLegacyDataDir
		}
		return false, err
	}
	if err := checkVersion(version); err != nil {
		return false, err
	}
	corrupt := func(what string) error { return fmt.Errorf("devchain: corrupt chain store: %s", what) }

	err = c.db.Records(prefixBlock, func(key string, val []byte) error {
		b := new(core.Block)
		if err := proto.Unmarshal(val, b); err != nil {
			return err
		}
		height := uint64(len(c.byNum))
		id, err := follower.ComputeBlockID(b)
		if err != nil {
			return err
		}
		raw := b.GetBlockHeader().GetRawData()
		if key != blockKey(height) || uint64(raw.GetNumber()) != height ||
			height > 0 && !bytes.Equal(raw.GetParentHash(), c.headID[:]) {
			return corrupt(fmt.Sprintf("block %d", height))
		}
		if height == 0 {
			c.genesisID = id
		}
		c.byNum[height] = b
		c.byID[id] = height
		c.headNum, c.headID, c.headTs = height, id, raw.GetTimestamp()
		c.proc.RegisterRefBlock(id)
		for _, tx := range b.GetTransactions() {
			c.txs[actuator.TxIDOf(tx)] = tx
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	err = c.db.Records(prefixInfo, func(_ string, val []byte) error {
		info := new(core.TransactionInfo)
		if err := proto.Unmarshal(val, info); err != nil {
			return err
		}
		var id tron.TxID
		copy(id[:], info.GetId())
		c.infos[id] = info
		return nil
	})
	if err != nil {
		return false, err
	}

	fixed := func(key string, size int) ([]byte, error) {
		v, ok, err := c.db.Record(key)
		if err == nil && (!ok || len(v) != size) {
			err = corrupt(key)
		}
		return v, err
	}
	head, err := fixed(keyHead, 16+len(c.headID))
	if err != nil {
		return false, err
	}
	if len(c.byNum) == 0 || binary.BigEndian.Uint64(head) != c.headNum ||
		!bytes.Equal(head[16:], c.headID[:]) || c.db.BlockNumber() != c.headNum {
		return false, corrupt("head does not match the blocks and state")
	}
	c.solid = binary.BigEndian.Uint64(head[8:])
	if c.headNum >= c.solidLag {
		c.solid = max(c.solid, c.headNum-c.solidLag)
	}

	genesisTs := c.byNum[0].GetBlockHeader().GetRawData().GetTimestamp()
	if cfg.GenesisTimestampMs != 0 && cfg.GenesisTimestampMs != genesisTs {
		return false, fmt.Errorf("%w: genesis timestamp %d, but the stored chain's is %d",
			ErrInvalidConfig, cfg.GenesisTimestampMs, genesisTs)
	}

	skew, err := fixed(keyClock, 8)
	if err != nil {
		return false, err
	}
	offset, err := fixed(keyOffset, 8)
	if err != nil {
		return false, err
	}
	c.offsetMs.Store(int64(binary.BigEndian.Uint64(offset)))
	// Chain time resumes at least one block step after the head.
	c.baseMs.Store(max(c.startRealMs+int64(binary.BigEndian.Uint64(skew)),
		c.headTs+c.blockIntervalMs-c.offsetMs.Load()))

	enc, ok, err := c.db.Record(keyProposals)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, corrupt(keyProposals)
	}
	var proposals actuator.ProposalsState
	if err := gob.NewDecoder(bytes.NewReader(enc)).Decode(&proposals); err != nil {
		return false, err
	}
	c.proc.RestoreProposals(proposals)
	c.db.SetBlockContext(c.headNum, c.headTs, toTronAddr(c.witness), state.Hash(c.headID))
	return true, c.db.Error()
}
