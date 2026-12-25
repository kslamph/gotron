package actuator

import (
	"fmt"

	"github.com/kslamph/gotron/internal/state"
	"github.com/kslamph/gotron/internal/tvm"
	"github.com/kslamph/gotron/pb/core"
)

// Delegation lock terms, following java-tron DelegateResourceActuator.
// Lock periods are counted in blocks of blockIntervalMs.
const (
	blockIntervalMs           = 3000
	defaultDelegateLockBlocks = 3 * 86_400_000 / blockIntervalMs // DELEGATE_PERIOD
	// mainnetMaxDelegateLockBlocks is mainnet's getMaxDelegateLockPeriod
	// (30 days), read from its chain parameters on 2026-12-25. java-tron's
	// own initial value is defaultDelegateLockBlocks, which disables
	// lock_period.
	mainnetMaxDelegateLockBlocks = 864_000
)

func (p *Processor) maxDelegateLockPeriod() int64 {
	return p.paramOr(mainnetMaxDelegateLockBlocks, "getMaxDelegateLockPeriod", "maxDelegateLockPeriod", "MAX_DELEGATE_LOCK_PERIOD")
}

// supportMaxDelegateLockPeriod gates the contract's lock_period field.
func (p *Processor) supportMaxDelegateLockPeriod() bool {
	return p.maxDelegateLockPeriod() > defaultDelegateLockBlocks &&
		p.paramOr(14, "unfreezeDelayDays", "getUnfreezeDelayDays", "UNFREEZE_DELAY_DAYS") > 0
}

// delegateLockPeriod is the lock length in blocks of a locked delegation.
func (p *Processor) delegateLockPeriod(m *core.DelegateResourceContract) int64 {
	if p.supportMaxDelegateLockPeriod() && m.LockPeriod != 0 {
		return m.LockPeriod
	}
	return defaultDelegateLockBlocks
}

// checkDelegateLock validates lock_period and that a new lock does not end
// before the resource's current one. Without the gate both always hold.
func (p *Processor) checkDelegateLock(owner, receiver state.TronAddr, m *core.DelegateResourceContract, res tvm.ResourceType) error {
	if !m.Lock || !p.supportMaxDelegateLockPeriod() {
		return nil
	}
	period, limit := p.delegateLockPeriod(m), p.maxDelegateLockPeriod()
	if period < 0 || period > limit {
		return fmt.Errorf("%w: the lock period of delegate resource cannot be less than 0 and cannot exceed %d", ErrInvalidContract, limit)
	}
	_, locked, ok := p.db.DelegationV2Records(owner, receiver)
	if !ok {
		return nil
	}
	name, expire := "BANDWIDTH", locked.ExpireBandwidth
	if res == tvm.ResourceEnergy {
		name, expire = "ENERGY", locked.ExpireEnergy
	}
	if remain := expire - p.db.BlockTimestamp(); period*blockIntervalMs < remain {
		return fmt.Errorf("%w: the lock period for %s this time cannot be less than the remaining time[%dms] of the last lock period for %s", ErrInvalidContract, name, remain, name)
	}
	return nil
}
