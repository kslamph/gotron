package devchain

import (
	"fmt"

	"github.com/kslamph/gotron/internal/state"
	"github.com/kslamph/gotron/pkg/tron"
)

// mutate runs an admin state change and commits it. A state failure is left
// on the StateDB for a caller that wants to classify it.
func (c *Chain) mutate(fn func()) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fatal != nil {
		return c.fatal
	}
	fn()
	if err := c.db.Error(); err != nil {
		return err
	}
	return c.commitAdminLocked()
}

// SetCode replaces the runtime code at addr; see state.AdminSetCode.
func (c *Chain) SetCode(addr tron.Address, code []byte) error {
	return c.mutate(func() { c.db.AdminSetCode(toTronAddr(addr), code) })
}

// SetStorageAt writes one storage word, overriding a fork's remote value.
func (c *Chain) SetStorageAt(addr tron.Address, slot, value tron.Hash) error {
	return c.mutate(func() {
		a := toTronAddr(addr)
		if !c.db.Exist(a) {
			if c.db.Error() != nil {
				return
			}
			c.db.CreateAccount(a)
		}
		c.db.SetState(a, state.Hash(slot), state.Hash(value))
	})
}

// SetReward sets the reward an account can withdraw.
func (c *Chain) SetReward(addr tron.Address, amount tron.SUN) error {
	if amount < 0 {
		return fmt.Errorf("%w: negative reward %d", ErrInvalidConfig, int64(amount))
	}
	return c.mutate(func() {
		a := toTronAddr(addr)
		if !c.db.Exist(a) {
			if c.db.Error() != nil {
				return
			}
			c.db.CreateAccount(a)
		}
		c.db.SetRewardBalance(a, int64(amount))
	})
}

// SetNextBlockTimestamp fixes the timestamp (ms) of the next block, which
// must be after the head's. The chain clock moves to it when that block is
// produced, so later blocks continue from it. It is not persisted.
func (c *Chain) SetNextBlockTimestamp(ms int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fatal != nil {
		return c.fatal
	}
	if ms <= c.headTs {
		return fmt.Errorf("%w: timestamp %d ms is not after the head block's %d ms", ErrInvalidConfig, ms, c.headTs)
	}
	c.nextTs = ms
	return nil
}

// NextBlockTimestamp is the pending timestamp in ms, or 0.
func (c *Chain) NextBlockTimestamp() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.nextTs
}

// SetAutomine switches between mining each transaction on admission and
// holding it until Mine. Enabling it mines what is already pending. Disabling
// it when it is off changes nothing.
func (c *Chain) SetAutomine(enabled bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fatal != nil {
		return c.fatal
	}
	if !enabled {
		if c.strat == StrategyAutomine {
			c.strat = StrategyManual
		}
		return nil
	}
	c.strat = StrategyAutomine
	if len(c.mempool) == 0 {
		return nil
	}
	_, _, err := c.mineBlockLocked(c.tsForNextLocked(0), nil, false)
	return err
}

// Known reports whether a transaction is mined or pending.
func (c *Chain) Known(id tron.TxID) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	_, mined := c.txs[id]
	_, pending := c.mempoolID[id]
	return mined || pending
}
