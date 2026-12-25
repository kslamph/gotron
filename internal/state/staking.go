package state

import (
	"fmt"
	"math/big"
	"slices"

	"github.com/kslamph/gotron/internal/tvm"
)

// This file implements StakingState (Stake 2.0 + V1 unfreeze + witness
// voting/rewards), ResourceQuery (precompiles 0x1000005-0x1000015),
// EnergyModel and SELFDESTRUCT, following java-tron's
// nativecontract/*Processor, FreezeV2Util, VoteRewardUtil and
// Program.suicide/suicide2/canSuicide2. All arithmetic is integer.
//
// Documented simplifications (no DelegationStore VI history, no maintenance
// cycles, no forkfetch delegation endpoint):
//   - RewardBalance/WithdrawReward use the stored Allowance; cycle rewards
//     are accrued by maintenance/proto import, not recomputed here.
//   - ReceivedVoteCount is maintained incrementally by VoteWitness and
//     vote-clearing operations instead of at maintenance.
//   - Resource usage decay uses a linear window recovery (see recoverUsage).
//   - Remote (fork) per-pair delegation records are unavailable; see
//     backend_fork.go.

// ---------- TronPower helpers ----------

func (a *accountRecord) tronPower() int64 {
	var tp int64
	for _, f := range a.FrozenV1BW {
		tp += f.Balance
	}
	tp += a.FrozenV1Energy.Balance
	tp += a.DelegatedV1BW + a.DelegatedV1Energy
	tp += a.FrozenV2[0] + a.FrozenV2[1]
	tp += a.DelegatedV2BW + a.DelegatedV2Energy
	return tp
}

func (a *accountRecord) allTronPower() int64 {
	switch {
	case a.OldTronPower == -1:
		return a.TronPowerV1.Balance + a.FrozenV2[2]
	case a.OldTronPower == 0:
		return a.tronPower() + a.TronPowerV1.Balance + a.FrozenV2[2]
	default:
		return a.OldTronPower + a.TronPowerV1.Balance + a.FrozenV2[2]
	}
}

func initializeOldTronPower(rec *accountRecord) {
	if rec.OldTronPower == 0 {
		v := rec.tronPower()
		if v == 0 {
			v = -1
		}
		rec.OldTronPower = v
	}
}

func (a *accountRecord) frozenV2WithDelegated(res tvm.ResourceType) int64 {
	switch res {
	case tvm.ResourceBandwidth:
		return a.FrozenV2[0] + a.DelegatedV2BW
	case tvm.ResourceEnergy:
		return a.FrozenV2[1] + a.DelegatedV2Energy
	case tvm.ResourceTronPower:
		return a.FrozenV2[2]
	}
	return 0
}

func weightOf(rec *accountRecord, res tvm.ResourceType) int64 {
	return rec.frozenV2WithDelegated(res) / TRXPrecision
}

func (s *StateDB) addTotalWeightDelta(res tvm.ResourceType, delta int64) {
	if delta == 0 {
		return
	}
	s.mutateGlobals(func(g *globalsRecord) {
		switch res {
		case tvm.ResourceBandwidth:
			g.TotalNetWeight += delta
		case tvm.ResourceEnergy:
			g.TotalEnergyWeight += delta
		case tvm.ResourceTronPower:
			g.TotalTronPowerWgt += delta
		}
	})
}

// adjustWeightAfter computes the global weight delta around a mutation of
// rec: call before with the old clone, after with the new record.
func (s *StateDB) adjustWeightAfter(res tvm.ResourceType, before int64, afterRec *accountRecord) {
	if afterRec == nil {
		return
	}
	s.addTotalWeightDelta(res, weightOf(afterRec, res)-before)
}

func validResource(res tvm.ResourceType) bool {
	return res == tvm.ResourceBandwidth || res == tvm.ResourceEnergy || res == tvm.ResourceTronPower
}

func (s *StateDB) unfreezingCount(rec *accountRecord, now int64) int {
	n := 0
	for _, u := range rec.UnfrozenV2 {
		if u.ExpireTime > now {
			n++
		}
	}
	return n
}

// withdrawExpiredUnfreezeLocked removes expired UnfrozenV2 entries from rec
// (a working copy), adds their sum to rec.Balance and returns the sum.
// P2-2: the sum and the balance addition are overflow-checked (add64).
func withdrawExpiredUnfreezeLocked(rec *accountRecord, now int64) (int64, error) {
	var sum int64
	kept := rec.UnfrozenV2[:0]
	// careful: rec is a working clone, in-place filter is fine
	for _, u := range rec.UnfrozenV2 {
		if u.ExpireTime <= now {
			nv, ok := add64(sum, u.Amount)
			if !ok {
				return 0, ErrOverflow
			}
			sum = nv
		} else {
			kept = append(kept, u)
		}
	}
	if sum != 0 {
		nv, ok := add64(rec.Balance, sum)
		if !ok {
			return 0, ErrOverflow
		}
		rec.UnfrozenV2 = kept
		rec.Balance = nv
	}
	return sum, nil
}

// scaleVotesLocked proportionally scales votes down to ownedTronPower
// (integer arithmetic, after a TronPower unfreeze with invalid old power).
func scaleVotesLocked(rec *accountRecord, owned int64) {
	if len(rec.Votes) == 0 {
		return
	}
	var total int64
	for _, v := range rec.Votes {
		total += v.Count
	}
	if total <= 0 {
		return
	}
	limit := owned / TRXPrecision
	if total <= limit {
		return
	}
	out := rec.Votes[:0]
	for _, v := range rec.Votes {
		// newVote = vote * owned / total / PRECISION (java formula)
		bv := new(big.Int).Mul(big.NewInt(v.Count), big.NewInt(owned))
		bv.Quo(bv, big.NewInt(total))
		bv.Quo(bv, big.NewInt(TRXPrecision))
		nv := bv.Int64()
		if nv > 0 {
			out = append(out, voteRecord{Witness: v.Witness, Count: nv})
		}
	}
	rec.Votes = out
}

// syncWitnessVoteCounts applies old->new vote deltas to witness records.
// It must be called with the before/after vote lists (clones).
func (s *StateDB) syncWitnessVoteCounts(oldVotes, newVotes []voteRecord) {
	delta := map[TronAddr]int64{}
	for _, v := range oldVotes {
		delta[v.Witness] -= v.Count
	}
	for _, v := range newVotes {
		delta[v.Witness] += v.Count
	}
	for w, d := range delta {
		if d == 0 {
			continue
		}
		_, _ = s.mutateWitness(w, true, func(rec *witnessRecord) error {
			rec.VoteCount += d
			if rec.VoteCount < 0 {
				rec.VoteCount = 0
			}
			if !rec.IsCandidate {
				// Votes for a witness implicitly keep the candidate
				// record; VoteWitness validates candidacy beforehand.
				rec.IsCandidate = true
			}
			return nil
		})
	}
}

// adjustVotesAfterUnfreezeLocked implements java's updateVote tail for
// UnfreezeBalanceV2/Unfreeze (new resource model assumed):
//   - old power valid (!=-1): clear all votes (caller invalidates old power)
//   - old power invalid and resource is TronPower: proportional scaling
//   - old power invalid and BW/Energy: no change
//
// oldVotes/newVotes sync is done by the caller via mutateAccount on rec.
func adjustVotesAfterUnfreezeLocked(rec *accountRecord, res tvm.ResourceType) {
	if len(rec.Votes) == 0 {
		return
	}
	if rec.OldTronPower != -1 {
		rec.Votes = nil
		return
	}
	if res == tvm.ResourceTronPower {
		scaleVotesLocked(rec, rec.allTronPower())
	}
}

// accrueRewardLocked is VoteRewardUtil.withdrawReward without a VI store:
// computed cycle rewards are zero here, so allowance is unchanged. Rewards
// enter Allowance via maintenance, proto import, or SetRewardBalance.
func accrueRewardLocked(rec *accountRecord) {}

// ---------- FreezeBalanceV2 ----------

func (s *StateDB) FreezeBalanceV2(owner TronAddr, amount int64, res tvm.ResourceType) error {
	rec, ok := s.loadAccountRec(owner)
	if !ok {
		return fmt.Errorf("%w: %x", ErrAccountNotFound, owner[:])
	}
	if !validResource(res) {
		return fmt.Errorf("%w: %d", ErrInvalidResource, int(res))
	}
	if amount < TRXPrecision {
		return fmt.Errorf("%w: frozen balance must be >= 1 TRX (%d)", ErrInvalidAmount, amount)
	}
	if amount > rec.Balance {
		return fmt.Errorf("%w: frozen %d > balance %d", ErrInsufficient, amount, rec.Balance)
	}
	if _, ok := add64(rec.FrozenV2[res], amount); !ok {
		return ErrOverflow
	}
	before := weightOf(rec, res)
	_, err := s.mutateAccount(owner, false, func(r *accountRecord) error {
		initializeOldTronPower(r)
		r.FrozenV2[res] += amount
		r.Balance -= amount
		return nil
	})
	if err != nil {
		return err
	}
	after, _ := s.loadAccountRec(owner)
	s.adjustWeightAfter(res, before, after)
	return nil
}

// ---------- UnfreezeBalanceV2 ----------

func (s *StateDB) UnfreezeBalanceV2(owner TronAddr, amount int64, res tvm.ResourceType) (int64, error) {
	now := s.nowMs()
	rec, ok := s.loadAccountRec(owner)
	if !ok {
		return 0, fmt.Errorf("%w: %x", ErrAccountNotFound, owner[:])
	}
	if !validResource(res) {
		return 0, fmt.Errorf("%w: %d", ErrInvalidResource, int(res))
	}
	if s.unfreezingCount(rec, now) >= UnfreezeMaxTimes {
		return 0, ErrUnfreezeLimit
	}
	if rec.FrozenV2[res] <= 0 {
		return 0, fmt.Errorf("%w: no frozenBalanceV2(%d)", ErrNoFrozen, int(res))
	}
	if amount <= 0 || amount > rec.FrozenV2[res] {
		return 0, fmt.Errorf("%w: unfreeze %d vs frozen %d", ErrInvalidAmount, amount, rec.FrozenV2[res])
	}
	before := weightOf(rec, res)
	oldVotes := append([]voteRecord(nil), rec.Votes...)
	var withdrawn int64
	expireAt := now + s.unfreezeDelayDays()*frozenPeriodMs
	_, err := s.mutateAccount(owner, false, func(r *accountRecord) error {
		accrueRewardLocked(r)
		w, werr := withdrawExpiredUnfreezeLocked(r, now)
		if werr != nil {
			return werr
		}
		withdrawn = w
		initializeOldTronPower(r)
		adjustVotesAfterUnfreezeLocked(r, res)
		if r.OldTronPower != -1 {
			r.OldTronPower = -1
		}
		r.FrozenV2[res] -= amount
		r.UnfrozenV2 = append(r.UnfrozenV2, unfreezeV2Record{Type: int32(res), Amount: amount, ExpireTime: expireAt})
		return nil
	})
	if err != nil {
		return 0, err
	}
	after, _ := s.loadAccountRec(owner)
	s.adjustWeightAfter(res, before, after)
	if after != nil {
		s.syncWitnessVoteCounts(oldVotes, after.Votes)
	}
	return withdrawn, nil
}

// ---------- CancelAllUnfreezeV2 ----------

func (s *StateDB) CancelAllUnfreezeV2(owner TronAddr) (int64, error) {
	now := s.nowMs()
	rec, ok := s.loadAccountRec(owner)
	if !ok {
		return 0, fmt.Errorf("%w: %x", ErrAccountNotFound, owner[:])
	}
	var withdrawn int64
	// Weight deltas per resource: compute before/after weights overall.
	beforeW := [3]int64{weightOf(rec, tvm.ResourceBandwidth), weightOf(rec, tvm.ResourceEnergy), weightOf(rec, tvm.ResourceTronPower)}
	_, err := s.mutateAccount(owner, false, func(r *accountRecord) error {
		for _, u := range r.UnfrozenV2 {
			if u.ExpireTime > now {
				if u.Type >= 0 && u.Type <= 2 {
					nv, ok := add64(r.FrozenV2[u.Type], u.Amount)
					if !ok {
						return ErrOverflow
					}
					r.FrozenV2[u.Type] = nv
				}
			} else {
				nv, ok := add64(withdrawn, u.Amount)
				if !ok {
					return ErrOverflow
				}
				withdrawn = nv
			}
		}
		nv, ok := add64(r.Balance, withdrawn)
		if !ok {
			return ErrOverflow
		}
		r.Balance = nv
		r.UnfrozenV2 = nil
		return nil
	})
	if err != nil {
		return 0, err
	}
	after, _ := s.loadAccountRec(owner)
	if after != nil {
		s.addTotalWeightDelta(tvm.ResourceBandwidth, weightOf(after, tvm.ResourceBandwidth)-beforeW[0])
		s.addTotalWeightDelta(tvm.ResourceEnergy, weightOf(after, tvm.ResourceEnergy)-beforeW[1])
		s.addTotalWeightDelta(tvm.ResourceTronPower, weightOf(after, tvm.ResourceTronPower)-beforeW[2])
	}
	return withdrawn, nil
}

// ---------- WithdrawExpireUnfreeze ----------

func (s *StateDB) WithdrawExpireUnfreeze(owner TronAddr) (int64, error) {
	now := s.nowMs()
	rec, ok := s.loadAccountRec(owner)
	if !ok {
		return 0, fmt.Errorf("%w: %x", ErrAccountNotFound, owner[:])
	}
	var total int64
	for _, u := range rec.UnfrozenV2 {
		if u.ExpireTime <= now {
			nv, ok := add64(total, u.Amount)
			if !ok {
				return 0, ErrOverflow
			}
			total = nv
		}
	}
	if total <= 0 {
		return 0, nil
	}
	if _, ok := add64(rec.Balance, total); !ok {
		return 0, ErrOverflow
	}
	_, err := s.mutateAccount(owner, false, func(r *accountRecord) error {
		kept := r.UnfrozenV2[:0]
		for _, u := range r.UnfrozenV2 {
			if u.ExpireTime > now {
				kept = append(kept, u)
			}
		}
		nv, ok := add64(r.Balance, total)
		if !ok {
			return ErrOverflow
		}
		r.UnfrozenV2 = kept
		r.Balance = nv
		return nil
	})
	if err != nil {
		return 0, err
	}
	return total, nil
}

// ---------- Delegate / UnDelegate (V2) ----------

// DelegateResource adds an unlocked delegation, as java-tron's TVM
// DelegateResourceProcessor does: it never locks and leaves expired locks
// where they are. Native transactions use DelegateResourceWithLock.
func (s *StateDB) DelegateResource(owner, receiver TronAddr, amount int64, res tvm.ResourceType) error {
	return s.delegate(owner, receiver, amount, res, 0, false)
}

// DelegateResourceWithLock is java-tron's DelegateResourceActuator path: it
// first unlocks expired locks of the pair, then delegates. lockExpireMs 0
// adds to the unlocked part; otherwise the amount is added to the locked
// part and the resource's lock expiry is replaced. The extension rule (the
// new expiry may not be earlier than the current one) is the caller's check.
func (s *StateDB) DelegateResourceWithLock(owner, receiver TronAddr, amount int64, res tvm.ResourceType, lockExpireMs int64) error {
	return s.delegate(owner, receiver, amount, res, lockExpireMs, true)
}

func (s *StateDB) delegate(owner, receiver TronAddr, amount int64, res tvm.ResourceType, lockExpireMs int64, unlockExpired bool) error {
	if res != tvm.ResourceBandwidth && res != tvm.ResourceEnergy {
		return fmt.Errorf("%w: %d", ErrInvalidResource, int(res))
	}
	orec, ok := s.loadAccountRec(owner)
	if !ok {
		return fmt.Errorf("%w: %x", ErrAccountNotFound, owner[:])
	}
	if owner == receiver {
		return fmt.Errorf("%w: receiver equals owner", ErrInvalidAmount)
	}
	if amount < TRXPrecision {
		return fmt.Errorf("%w: delegate balance must be >= 1 TRX (%d)", ErrInvalidAmount, amount)
	}
	rrec, ok := s.loadAccountRec(receiver)
	if !ok {
		return fmt.Errorf("%w: %x", ErrReceiverNotFound, receiver[:])
	}
	_ = rrec
	if s.IsContract(receiver) {
		return ErrReceiverIsContract
	}
	if amount > s.delegatableLocked(orec, res) {
		return fmt.Errorf("%w: delegate %d exceeds delegatable", ErrInsufficient, amount)
	}
	if unlockExpired {
		if err := s.UnlockExpiredDelegation(owner, receiver); err != nil {
			return err
		}
	}
	// delegation record
	if _, err := s.mutateDelegation(owner, receiver, true, true, func(d *delegationRecord) error {
		switch {
		case res == tvm.ResourceBandwidth && lockExpireMs == 0:
			d.Bandwidth += amount
		case res == tvm.ResourceBandwidth:
			d.LockedBandwidth += amount
			d.ExpireBandwidth = lockExpireMs
		case lockExpireMs == 0:
			d.Energy += amount
		default:
			d.LockedEnergy += amount
			d.ExpireEnergy = lockExpireMs
		}
		return nil
	}); err != nil {
		return err
	}
	if _, err := s.mutateAccount(owner, false, func(r *accountRecord) error {
		if res == tvm.ResourceBandwidth {
			r.DelegatedV2BW += amount
			r.FrozenV2[0] -= amount
		} else {
			r.DelegatedV2Energy += amount
			r.FrozenV2[1] -= amount
		}
		return nil
	}); err != nil {
		return err
	}
	_, err := s.mutateAccount(receiver, false, func(r *accountRecord) error {
		if res == tvm.ResourceBandwidth {
			r.AcquiredV2BW += amount
		} else {
			r.AcquiredV2Energy += amount
		}
		return nil
	})
	return err
}

// UnlockExpiredDelegation moves the pair's expired locks into the unlocked
// part (java DelegatedResourceStore.unLockExpireResource). A lock expiring
// exactly now is still locked.
func (s *StateDB) UnlockExpiredDelegation(owner, receiver TronAddr) error {
	now := s.nowMs()
	d, ok := s.loadDelegationRec(owner, receiver, true)
	if !ok || (d.LockedBandwidth == 0 || d.ExpireBandwidth >= now) &&
		(d.LockedEnergy == 0 || d.ExpireEnergy >= now) {
		return nil
	}
	_, err := s.mutateDelegation(owner, receiver, true, false, func(d *delegationRecord) error {
		if d.ExpireBandwidth < now {
			d.Bandwidth += d.LockedBandwidth
			d.LockedBandwidth, d.ExpireBandwidth = 0, 0
		}
		if d.ExpireEnergy < now {
			d.Energy += d.LockedEnergy
			d.LockedEnergy, d.ExpireEnergy = 0, 0
		}
		return nil
	})
	return err
}

// DelegationAmounts is one of the two V2 records of a delegation pair; the
// expiries (ms) are zero in the unlocked one.
type DelegationAmounts struct {
	Bandwidth       int64
	Energy          int64
	ExpireBandwidth int64
	ExpireEnergy    int64
}

// DelegationV2Records returns the unlocked and locked V2 records from->to.
// Expired locks not yet moved are still reported in locked.
func (s *StateDB) DelegationV2Records(from, to TronAddr) (unlocked, locked DelegationAmounts, ok bool) {
	d, found := s.loadDelegationRec(from, to, true)
	if !found {
		return DelegationAmounts{}, DelegationAmounts{}, false
	}
	return DelegationAmounts{Bandwidth: d.Bandwidth, Energy: d.Energy},
		DelegationAmounts{d.LockedBandwidth, d.LockedEnergy, d.ExpireBandwidth, d.ExpireEnergy}, true
}

// AvailableUnDelegateResource returns what a native UnDelegateResource may
// take back: the unlocked part plus an expired lock.
func (s *StateDB) AvailableUnDelegateResource(from, to TronAddr, res tvm.ResourceType) int64 {
	unlocked, locked, _ := s.DelegationV2Records(from, to)
	now := s.nowMs()
	if res == tvm.ResourceBandwidth {
		if locked.ExpireBandwidth < now {
			return unlocked.Bandwidth + locked.Bandwidth
		}
		return unlocked.Bandwidth
	}
	if locked.ExpireEnergy < now {
		return unlocked.Energy + locked.Energy
	}
	return unlocked.Energy
}

// UnDelegateResource takes back unlocked resource only, as java-tron's TVM
// UnDelegateResourceProcessor does. Native transactions call
// UnlockExpiredDelegation first.
func (s *StateDB) UnDelegateResource(owner, receiver TronAddr, amount int64, res tvm.ResourceType) error {
	if res != tvm.ResourceBandwidth && res != tvm.ResourceEnergy {
		return fmt.Errorf("%w: %d", ErrInvalidResource, int(res))
	}
	if _, ok := s.loadAccountRec(owner); !ok {
		return fmt.Errorf("%w: %x", ErrAccountNotFound, owner[:])
	}
	if amount <= 0 {
		return fmt.Errorf("%w: undelegate amount must be > 0", ErrInvalidAmount)
	}
	drec, ok := s.loadDelegationRec(owner, receiver, true)
	if !ok {
		return ErrDelegationNotFound
	}
	have := drec.Energy
	if res == tvm.ResourceBandwidth {
		have = drec.Bandwidth
	}
	if have < amount {
		return fmt.Errorf("%w: request=%d balance=%d", ErrInsufficient, amount, have)
	}
	// Receiver acquired adjustment + proportional usage transfer (integer;
	// java computes the same transfer, clamped to unDelegateMaxUsage, with
	// doubles — here the proportional share only, capped at recovered usage).
	if rrec, rok := s.loadAccountRec(receiver); rok {
		nowSlot := s.headSlot()
		transfer := int64(0)
		if res == tvm.ResourceBandwidth {
			if all := allFrozenBandwidth(rrec); all > 0 {
				transfer = mulDiv(recovUsage(rrec.NetUsage, rrec.LatestConsumeSlot, nowSlot, s.windowSlots(rrec, tvm.ResourceBandwidth)), amount, all)
			}
		} else {
			if all := allFrozenEnergy(rrec); all > 0 {
				transfer = mulDiv(recovUsage(rrec.EnergyUsage, rrec.LatestConsumeEnergy, nowSlot, s.windowSlots(rrec, tvm.ResourceEnergy)), amount, all)
			}
		}
		_, _ = s.mutateAccount(receiver, false, func(r *accountRecord) error {
			if res == tvm.ResourceBandwidth {
				if r.AcquiredV2BW < amount {
					r.AcquiredV2BW = 0
				} else {
					r.AcquiredV2BW -= amount
					r.NetUsage = recovUsage(r.NetUsage, r.LatestConsumeSlot, nowSlot, s.windowSlots(r, tvm.ResourceBandwidth)) - transfer
					if r.NetUsage < 0 {
						r.NetUsage = 0
					}
					r.LatestConsumeSlot = nowSlot
				}
			} else {
				if r.AcquiredV2Energy < amount {
					r.AcquiredV2Energy = 0
				} else {
					r.AcquiredV2Energy -= amount
					r.EnergyUsage = recovUsage(r.EnergyUsage, r.LatestConsumeEnergy, nowSlot, s.windowSlots(r, tvm.ResourceEnergy)) - transfer
					if r.EnergyUsage < 0 {
						r.EnergyUsage = 0
					}
					r.LatestConsumeEnergy = nowSlot
				}
			}
			return nil
		})
		if transfer > 0 {
			_, _ = s.mutateAccount(owner, false, func(r *accountRecord) error {
				if res == tvm.ResourceBandwidth {
					r.NetUsage = recovUsage(r.NetUsage, r.LatestConsumeSlot, nowSlot, s.windowSlots(r, tvm.ResourceBandwidth)) + transfer
					r.LatestConsumeSlot = nowSlot
				} else {
					r.EnergyUsage = recovUsage(r.EnergyUsage, r.LatestConsumeEnergy, nowSlot, s.windowSlots(r, tvm.ResourceEnergy)) + transfer
					r.LatestConsumeEnergy = nowSlot
				}
				return nil
			})
		}
	}
	if _, err := s.mutateDelegation(owner, receiver, true, false, func(d *delegationRecord) error {
		if res == tvm.ResourceBandwidth {
			d.Bandwidth -= amount
		} else {
			d.Energy -= amount
		}
		return nil
	}); err != nil {
		return err
	}
	_, err := s.mutateAccount(owner, false, func(r *accountRecord) error {
		if res == tvm.ResourceBandwidth {
			r.DelegatedV2BW -= amount
			r.FrozenV2[0] += amount
		} else {
			r.DelegatedV2Energy -= amount
			r.FrozenV2[1] += amount
		}
		return nil
	})
	return err
}

// ---------- Unfreeze (V1, opcode 0xd6) ----------

func (s *StateDB) Unfreeze(owner, receiver TronAddr, res tvm.ResourceType) error {
	if res != tvm.ResourceBandwidth && res != tvm.ResourceEnergy {
		return fmt.Errorf("%w: %d", ErrInvalidResource, int(res))
	}
	now := s.nowMs()
	rec, ok := s.loadAccountRec(owner)
	if !ok {
		return fmt.Errorf("%w: %x", ErrAccountNotFound, owner[:])
	}
	oldVotes := append([]voteRecord(nil), rec.Votes...)
	if owner != receiver {
		// Reclaim a matured V1 delegation (whole amount for the resource).
		drec, ok := s.loadDelegationRec(owner, receiver, false)
		if !ok {
			return ErrDelegationNotFound
		}
		var amt, expire int64
		if res == tvm.ResourceBandwidth {
			amt, expire = drec.Bandwidth, drec.ExpireBandwidth
		} else {
			amt, expire = drec.Energy, drec.ExpireEnergy
		}
		if amt <= 0 {
			return fmt.Errorf("%w: no delegatedFrozenBalance(%d)", ErrNoFrozen, int(res))
		}
		if expire > now {
			return fmt.Errorf("%w: not time to unfreeze(%d)", ErrInvalidAmount, int(res))
		}
		// P2-2: check the payout before mutating the delegation, so an
		// overflowing balance cannot leave the delegation zeroed behind.
		if _, ok := add64(rec.Balance, amt); !ok {
			return ErrOverflow
		}
		if _, err := s.mutateDelegation(owner, receiver, false, false, func(d *delegationRecord) error {
			if res == tvm.ResourceBandwidth {
				d.Bandwidth = 0
				d.ExpireBandwidth = 0
			} else {
				d.Energy = 0
				d.ExpireEnergy = 0
			}
			return nil
		}); err != nil {
			return err
		}
		if rrec, rok := s.loadAccountRec(receiver); rok {
			_ = rrec
			_, _ = s.mutateAccount(receiver, false, func(r *accountRecord) error {
				if res == tvm.ResourceBandwidth {
					r.AcquiredV1BW -= amt
					if r.AcquiredV1BW < 0 {
						r.AcquiredV1BW = 0
					}
				} else {
					r.AcquiredV1Energy -= amt
					if r.AcquiredV1Energy < 0 {
						r.AcquiredV1Energy = 0
					}
				}
				return nil
			})
		}
		_, err := s.mutateAccount(owner, false, func(r *accountRecord) error {
			accrueRewardLocked(r)
			adjustVotesAfterUnfreezeLocked(r, res)
			if r.OldTronPower != -1 && len(r.Votes) == 0 {
				// java (optimizeVotePower): invalidate old power when
				// clearing votes at unfreeze; also when no votes the
				// expired branch invalidates once votes were cleared.
				r.OldTronPower = -1
			}
			if res == tvm.ResourceBandwidth {
				r.DelegatedV1BW -= amt
			} else {
				r.DelegatedV1Energy -= amt
			}
			nv, ok := add64(r.Balance, amt)
			if !ok {
				return ErrOverflow
			}
			r.Balance = nv
			return nil
		})
		if err != nil {
			return err
		}
		s.addTotalWeightDelta(res, -amt/TRXPrecision)
	} else {
		// Self V1 frozen, matured entries only.
		var amt int64
		if res == tvm.ResourceBandwidth {
			if len(rec.FrozenV1BW) == 0 {
				return fmt.Errorf("%w: no frozenBalance(BANDWIDTH)", ErrNoFrozen)
			}
			for _, f := range rec.FrozenV1BW {
				if f.ExpireTime <= now {
					nv, ok := add64(amt, f.Balance)
					if !ok {
						return ErrOverflow
					}
					amt = nv
				}
			}
			if amt <= 0 {
				return fmt.Errorf("%w: not time to unfreeze(BANDWIDTH)", ErrInvalidAmount)
			}
		} else {
			if rec.FrozenV1Energy.Balance <= 0 {
				return fmt.Errorf("%w: no frozenBalance(ENERGY)", ErrNoFrozen)
			}
			if rec.FrozenV1Energy.ExpireTime > now {
				return fmt.Errorf("%w: not time to unfreeze(ENERGY)", ErrInvalidAmount)
			}
			amt = rec.FrozenV1Energy.Balance
		}
		if _, ok := add64(rec.Balance, amt); !ok {
			return ErrOverflow
		}
		_, err := s.mutateAccount(owner, false, func(r *accountRecord) error {
			accrueRewardLocked(r)
			if res == tvm.ResourceBandwidth {
				kept := r.FrozenV1BW[:0]
				for _, f := range r.FrozenV1BW {
					if f.ExpireTime > now {
						kept = append(kept, f)
					}
				}
				r.FrozenV1BW = kept
			} else {
				r.FrozenV1Energy = frozenRecord{}
			}
			nv, ok := add64(r.Balance, amt)
			if !ok {
				return ErrOverflow
			}
			r.Balance = nv
			adjustVotesAfterUnfreezeLocked(r, res)
			if r.OldTronPower != -1 {
				r.OldTronPower = -1
			}
			return nil
		})
		if err != nil {
			return err
		}
		s.addTotalWeightDelta(res, -amt/TRXPrecision)
	}
	if after, ok := s.loadAccountRec(owner); ok {
		s.syncWitnessVoteCounts(oldVotes, after.Votes)
	}
	return nil
}

// FreezeExpireTime returns the V1 freeze expire time (ms) for target/resource.
func (s *StateDB) FreezeExpireTime(owner, target TronAddr, res tvm.ResourceType) int64 {
	rec, ok := s.loadAccountRec(target)
	if !ok {
		return 0
	}
	switch res {
	case tvm.ResourceBandwidth:
		if len(rec.FrozenV1BW) > 0 {
			return rec.FrozenV1BW[0].ExpireTime
		}
	case tvm.ResourceEnergy:
		if rec.FrozenV1Energy.Balance > 0 {
			return rec.FrozenV1Energy.ExpireTime
		}
	default:
		return 0
	}
	// Delegated V1 fallback (owner -> target).
	if drec, ok := s.loadDelegationRec(owner, target, false); ok {
		if res == tvm.ResourceBandwidth {
			return drec.ExpireBandwidth
		}
		return drec.ExpireEnergy
	}
	return 0
}

// FreezeV1 is an actuator helper: freeze V1 balance (not a TVM opcode under
// Stake 2.0; FREEZE is a no-op there). It appends an expiring frozen entry.
func (s *StateDB) FreezeV1(owner TronAddr, amount int64, res tvm.ResourceType, expireTimeMs int64) error {
	rec, ok := s.loadAccountRec(owner)
	if !ok {
		return fmt.Errorf("%w: %x", ErrAccountNotFound, owner[:])
	}
	if res != tvm.ResourceBandwidth && res != tvm.ResourceEnergy {
		return fmt.Errorf("%w: %d", ErrInvalidResource, int(res))
	}
	if amount <= 0 || amount > rec.Balance {
		return fmt.Errorf("%w: freeze %d vs balance %d", ErrInvalidAmount, amount, rec.Balance)
	}
	_, err := s.mutateAccount(owner, false, func(r *accountRecord) error {
		r.Balance -= amount
		if res == tvm.ResourceBandwidth {
			r.FrozenV1BW = append(r.FrozenV1BW, frozenRecord{Balance: amount, ExpireTime: expireTimeMs})
		} else {
			nv, ok := add64(r.FrozenV1Energy.Balance, amount)
			if !ok {
				return ErrOverflow
			}
			r.FrozenV1Energy.Balance = nv
			r.FrozenV1Energy.ExpireTime = expireTimeMs
		}
		return nil
	})
	if err != nil {
		return err
	}
	s.addTotalWeightDelta(res, amount/TRXPrecision)
	// V1 frozen counts toward TronPower via tronPower(); totals above are
	// the net/energy weights as in java FreezeBalanceProcessor (TRON_POWER
	// weight tracks V2 TP only in this model).
	return nil
}

// DelegateV1 is an actuator helper recording a V1 delegation with expiry.
func (s *StateDB) DelegateV1(owner, receiver TronAddr, amount int64, res tvm.ResourceType, expireTimeMs int64) error {
	if res != tvm.ResourceBandwidth && res != tvm.ResourceEnergy {
		return fmt.Errorf("%w: %d", ErrInvalidResource, int(res))
	}
	orec, ok := s.loadAccountRec(owner)
	if !ok {
		return fmt.Errorf("%w: %x", ErrAccountNotFound, owner[:])
	}
	if _, ok := s.loadAccountRec(receiver); !ok {
		return fmt.Errorf("%w: %x", ErrReceiverNotFound, receiver[:])
	}
	// Deduct from the matching V1 frozen pool.
	if res == tvm.ResourceBandwidth {
		var pool int64
		for _, f := range orec.FrozenV1BW {
			pool += f.Balance
		}
		if amount <= 0 || amount > pool {
			return fmt.Errorf("%w: delegateV1 %d vs pool %d", ErrInvalidAmount, amount, pool)
		}
	} else if amount <= 0 || amount > orec.FrozenV1Energy.Balance {
		return fmt.Errorf("%w: delegateV1 %d vs pool %d", ErrInvalidAmount, amount, orec.FrozenV1Energy.Balance)
	}
	if _, err := s.mutateDelegation(owner, receiver, false, true, func(d *delegationRecord) error {
		if res == tvm.ResourceBandwidth {
			d.Bandwidth += amount
			d.ExpireBandwidth = expireTimeMs
		} else {
			d.Energy += amount
			d.ExpireEnergy = expireTimeMs
		}
		return nil
	}); err != nil {
		return err
	}
	if _, err := s.mutateAccount(owner, false, func(r *accountRecord) error {
		if res == tvm.ResourceBandwidth {
			var left int64 = amount
			kept := r.FrozenV1BW[:0]
			for _, f := range r.FrozenV1BW {
				if left >= f.Balance {
					left -= f.Balance
					continue
				}
				if left > 0 {
					f.Balance -= left
					left = 0
				}
				kept = append(kept, f)
			}
			r.FrozenV1BW = kept
			r.DelegatedV1BW += amount
		} else {
			r.FrozenV1Energy.Balance -= amount
			r.DelegatedV1Energy += amount
		}
		return nil
	}); err != nil {
		return err
	}
	_, err := s.mutateAccount(receiver, false, func(r *accountRecord) error {
		if res == tvm.ResourceBandwidth {
			r.AcquiredV1BW += amount
		} else {
			r.AcquiredV1Energy += amount
		}
		return nil
	})
	return err
}

// ---------- Vote / Reward ----------

func (s *StateDB) VoteWitness(owner TronAddr, votes []tvm.Vote) error {
	if len(votes) > MaxVotes {
		return fmt.Errorf("%w: vote number %d > %d", ErrInvalidAmount, len(votes), MaxVotes)
	}
	rec, ok := s.loadAccountRec(owner)
	if !ok {
		return fmt.Errorf("%w: %x", ErrAccountNotFound, owner[:])
	}
	// Merge duplicates, drop zeros, validate witnesses and total power:
	// all on clones/reads first, mutations only after validation passes.
	merged := []voteRecord{}
	index := map[TronAddr]int{}
	for _, v := range votes {
		if v.Count < 0 {
			return fmt.Errorf("%w: negative vote count %d", ErrInvalidAmount, v.Count)
		}
		if v.Count == 0 {
			continue
		}
		if i, seen := index[v.Witness]; seen {
			nv, ok := add64(merged[i].Count, v.Count)
			if !ok {
				return ErrOverflow
			}
			merged[i].Count = nv
		} else {
			index[v.Witness] = len(merged)
			merged = append(merged, voteRecord{Witness: v.Witness, Count: v.Count})
		}
	}
	var total int64
	for _, v := range merged {
		if _, ok := s.loadWitnessRec(v.Witness); !ok {
			return fmt.Errorf("%w: %x", ErrWitnessNotFound, v.Witness[:])
		}
		nv, ok := add64(total, v.Count)
		if !ok {
			return ErrOverflow
		}
		total = nv
	}
	power := rec.allTronPower()
	need, ok := mul64(total, TRXPrecision)
	if !ok {
		return ErrOverflow
	}
	if need > power {
		return fmt.Errorf("%w: votes %d SUN > tronPower %d", ErrInsufficientPower, need, power)
	}
	oldVotes := append([]voteRecord(nil), rec.Votes...)
	_, err := s.mutateAccount(owner, false, func(r *accountRecord) error {
		accrueRewardLocked(r)
		initializeOldTronPower(r)
		r.Votes = append([]voteRecord(nil), merged...)
		return nil
	})
	if err != nil {
		return err
	}
	s.syncWitnessVoteCounts(oldVotes, merged)
	return nil
}

func mul64(a, b int64) (int64, bool) {
	bv := new(big.Int).Mul(big.NewInt(a), big.NewInt(b))
	if !bv.IsInt64() {
		return 0, false
	}
	return bv.Int64(), true
}

// WithdrawReward moves Allowance to Balance and returns the amount.
func (s *StateDB) WithdrawReward(owner TronAddr) (int64, error) {
	rec, ok := s.loadAccountRec(owner)
	if !ok {
		return 0, fmt.Errorf("%w: %x", ErrAccountNotFound, owner[:])
	}
	accrueRewardLocked(rec)
	amt := rec.Allowance
	if amt <= 0 {
		return 0, nil
	}
	if _, ok := add64(rec.Balance, amt); !ok {
		return 0, ErrOverflow
	}
	now := s.nowMs()
	_, err := s.mutateAccount(owner, false, func(r *accountRecord) error {
		r.Balance += amt
		r.Allowance = 0
		r.LatestWithdraw = now
		return nil
	})
	if err != nil {
		return 0, err
	}
	return amt, nil
}

// SetRewardBalance sets the allowance (Admin/actuator helper, journaled).
func (s *StateDB) SetRewardBalance(addr TronAddr, v int64) {
	_, _ = s.mutateAccount(addr, true, func(rec *accountRecord) error {
		rec.Deleted = false
		rec.Allowance = v
		return nil
	})
}

// RegisterWitness marks an address as a witness candidate (journaled).
func (s *StateDB) RegisterWitness(addr TronAddr, voteCount int64) {
	_, _ = s.mutateWitness(addr, true, func(r *witnessRecord) error {
		r.IsCandidate = true
		return nil
	})
	if voteCount != 0 {
		_, _ = s.mutateWitness(addr, true, func(r *witnessRecord) error {
			r.VoteCount = voteCount
			return nil
		})
	}
	_, _ = s.mutateAccount(addr, true, func(rec *accountRecord) error {
		rec.Deleted = false
		rec.IsWitness = true
		return nil
	})
}

// PutWitnessRecord stores a full witness record (journaled).
func (s *StateDB) PutWitnessRecord(w WitnessRecord) {
	_, _ = s.mutateWitness(w.Address, true, func(r *witnessRecord) error {
		r.IsCandidate = w.IsCandidate
		r.IsCommittee = w.IsCommittee
		r.VoteCount = w.VoteCount
		r.URL = append([]byte(nil), w.URL...)
		return nil
	})
}

// ---------- ResourceQuery ----------

func allFrozenBandwidth(a *accountRecord) int64 {
	var v1 int64
	for _, f := range a.FrozenV1BW {
		v1 += f.Balance
	}
	return v1 + a.AcquiredV1BW + a.FrozenV2[0] + a.AcquiredV2BW
}

func allFrozenEnergy(a *accountRecord) int64 {
	return a.FrozenV1Energy.Balance + a.AcquiredV1Energy + a.FrozenV2[1] + a.AcquiredV2Energy
}

// windowSlots implements AccountCapsule.getWindowSize (slots).
func (s *StateDB) windowSlots(rec *accountRecord, res tvm.ResourceType) int64 {
	var ws int64
	var opt bool
	if res == tvm.ResourceBandwidth {
		ws, opt = rec.NetWindowSize, rec.NetWindowOptimized
	} else {
		ws, opt = rec.EnergyWindowSize, rec.EnergyWindowOptimized
	}
	if ws == 0 {
		return windowSizeSlots
	}
	if opt {
		if ws < 1000 {
			return windowSizeSlots
		}
		return ws / 1000
	}
	return ws
}

// recovUsage linearly recovers usage over the window (integer form of
// java's increase/recover with usage=0): 0 after a full window, no decay
// when last is in the future (fork-import tolerance).
func recovUsage(usage, lastSlot, nowSlot, window int64) int64 {
	if usage == 0 || window <= 0 {
		return 0
	}
	if nowSlot <= lastSlot {
		return usage
	}
	delta := nowSlot - lastSlot
	if delta >= window {
		return 0
	}
	return mulDiv(usage, window-delta, window)
}

func mulDiv(a, b, den int64) int64 {
	if den == 0 {
		return 0
	}
	v := new(big.Int).Mul(big.NewInt(a), big.NewInt(b))
	v.Quo(v, big.NewInt(den))
	if !v.IsInt64() {
		if v.Sign() < 0 {
			return -9223372036854775808
		}
		return 9223372036854775807
	}
	return v.Int64()
}

// usageBalanceLocked returns (balanceInSUN, restoreSeconds) as in
// RepositoryImpl.getAccount*UsageBalanceAndRestoreSeconds.
func (s *StateDB) usageBalanceLocked(rec *accountRecord, res tvm.ResourceType) (int64, int64) {
	nowSlot := s.headSlot()
	var usage, last int64
	var totalWeight, totalLimit int64
	if res == tvm.ResourceBandwidth {
		usage, last = rec.NetUsage, rec.LatestConsumeSlot
		totalWeight = s.globals.TotalNetWeight
		totalLimit = s.paramOr(0, "totalNetLimit", "getTotalNetLimit", "TOTAL_NET_LIMIT")
	} else if res == tvm.ResourceEnergy {
		usage, last = rec.EnergyUsage, rec.LatestConsumeEnergy
		totalWeight = s.globals.TotalEnergyWeight
		totalLimit = s.paramOr(0, "totalEnergyCurrentLimit", "getTotalEnergyCurrentLimit", "TOTAL_ENERGY_CURRENT_LIMIT")
	} else {
		return 0, 0
	}
	window := s.windowSlots(rec, res)
	if window > 0 && nowSlot >= last+window && last != 0 {
		return 0, 0
	}
	recovered := recovUsage(usage, last, nowSlot, window)
	restoreSlots := int64(0)
	if window > 0 {
		restoreSlots = last + window - nowSlot
		if restoreSlots < 0 {
			restoreSlots = 0
		}
		if last == 0 && usage == 0 {
			restoreSlots = 0
		}
	}
	var balance int64
	if totalLimit > 0 {
		// usageToBalance: usage * totalWeight * PRECISION / totalLimit
		v := new(big.Int).Mul(big.NewInt(recovered), big.NewInt(totalWeight))
		v.Mul(v, big.NewInt(TRXPrecision))
		v.Quo(v, big.NewInt(totalLimit))
		if v.IsInt64() {
			balance = v.Int64()
		}
	} else {
		balance = recovered
	}
	return balance, restoreSlots * blockIntervalMs / 1000
}

func (s *StateDB) delegatableLocked(rec *accountRecord, res tvm.ResourceType) int64 {
	var frozenV2 int64
	switch res {
	case tvm.ResourceBandwidth:
		frozenV2 = rec.FrozenV2[0]
	case tvm.ResourceEnergy:
		frozenV2 = rec.FrozenV2[1]
	default:
		return 0
	}
	usageBalance, _ := s.usageBalanceLocked(rec, res)
	var v2Usage int64
	if res == tvm.ResourceBandwidth {
		var v1 int64
		for _, f := range rec.FrozenV1BW {
			v1 += f.Balance
		}
		v2Usage = usageBalance - v1 - rec.AcquiredV1BW - rec.AcquiredV2BW
	} else {
		v2Usage = usageBalance - rec.FrozenV1Energy.Balance - rec.AcquiredV1Energy - rec.AcquiredV2Energy
	}
	if v2Usage < 0 {
		v2Usage = 0
	}
	d := frozenV2 - v2Usage
	if d < 0 {
		return 0
	}
	return d
}

// RewardBalance returns the stored allowance (see file header note).
func (s *StateDB) RewardBalance(addr TronAddr) int64 {
	rec, ok := s.loadAccountRec(addr)
	if !ok {
		return 0
	}
	return rec.Allowance
}

// IsSRCandidate reports whether a witness record exists for addr.
func (s *StateDB) IsSRCandidate(addr TronAddr) bool {
	_, ok := s.loadWitnessRec(addr)
	return ok
}

// VoteCount returns voter's votes for witness.
func (s *StateDB) VoteCount(voter, witness TronAddr) int64 {
	rec, ok := s.loadAccountRec(voter)
	if !ok {
		return 0
	}
	var n int64
	for _, v := range rec.Votes {
		if v.Witness == witness {
			n += v.Count
		}
	}
	return n
}

// UsedVoteCount returns voter's total votes.
func (s *StateDB) UsedVoteCount(addr TronAddr) int64 {
	rec, ok := s.loadAccountRec(addr)
	if !ok {
		return 0
	}
	var n int64
	for _, v := range rec.Votes {
		n += v.Count
	}
	return n
}

// ReceivedVoteCount returns the witness record's vote count.
func (s *StateDB) ReceivedVoteCount(addr TronAddr) int64 {
	w, ok := s.loadWitnessRec(addr)
	if !ok {
		return 0
	}
	return w.VoteCount
}

// TotalVoteCount returns allTronPower/TRXPrecision.
func (s *StateDB) TotalVoteCount(addr TronAddr) int64 {
	rec, ok := s.loadAccountRec(addr)
	if !ok {
		return 0
	}
	v := rec.allTronPower() / TRXPrecision
	if v < 0 {
		return 0
	}
	return v
}

// AvailableUnfreezeV2Size returns free unfreeze slots (max 32).
func (s *StateDB) AvailableUnfreezeV2Size(addr TronAddr) int64 {
	rec, ok := s.loadAccountRec(addr)
	if !ok {
		return 0
	}
	n := int64(UnfreezeMaxTimes - s.unfreezingCount(rec, s.nowMs()))
	if n < 0 {
		return 0
	}
	return n
}

// UnfreezableBalanceV2 returns FrozenV2 for the raw type code (0/1/2).
func (s *StateDB) UnfreezableBalanceV2(addr TronAddr, typ int64) int64 {
	rec, ok := s.loadAccountRec(addr)
	if !ok {
		return 0
	}
	if typ < 0 || typ > 2 {
		return 0
	}
	return rec.FrozenV2[typ]
}

// ExpireUnfreezeBalanceV2 sums unfreeze entries expiring at or before timeMs.
func (s *StateDB) ExpireUnfreezeBalanceV2(addr TronAddr, timeMs int64) int64 {
	rec, ok := s.loadAccountRec(addr)
	if !ok {
		return 0
	}
	var n int64
	for _, u := range rec.UnfrozenV2 {
		if u.ExpireTime <= timeMs {
			n += u.Amount
		}
	}
	return n
}

// DelegatableResource returns the delegatable V2 amount for a raw type.
func (s *StateDB) DelegatableResource(addr TronAddr, typ int64) int64 {
	rec, ok := s.loadAccountRec(addr)
	if !ok {
		return 0
	}
	if typ == 0 {
		return s.delegatableLocked(rec, tvm.ResourceBandwidth)
	}
	if typ == 1 {
		return s.delegatableLocked(rec, tvm.ResourceEnergy)
	}
	return 0
}

// ResourceV2 returns the V2 delegated amount from->to for a raw type (BW/Energy).
func (s *StateDB) ResourceV2(from, to TronAddr, typ int64) int64 {
	if typ != 0 && typ != 1 {
		return 0
	}
	rec, ok := s.loadDelegationRec(from, to, true)
	if !ok {
		return 0
	}
	// java queryResourceV2: locked and unlocked together.
	if typ == 0 {
		return rec.Bandwidth + rec.LockedBandwidth
	}
	return rec.Energy + rec.LockedEnergy
}

// CheckUnDelegateResource implements FreezeV2Util.checkUndelegateResource
// with integer arithmetic: (clean, dirty, restoreTimeSeconds).
func (s *StateDB) CheckUnDelegateResource(addr TronAddr, amount, typ int64) (int64, int64, int64) {
	if amount <= 0 {
		return 0, 0, 0
	}
	rec, ok := s.loadAccountRec(addr)
	if !ok {
		return 0, 0, 0
	}
	var usageBalance, restore, limit int64
	if typ == 0 {
		usageBalance, restore = s.usageBalanceLocked(rec, tvm.ResourceBandwidth)
		limit = allFrozenBandwidth(rec)
	} else if typ == 1 {
		usageBalance, restore = s.usageBalanceLocked(rec, tvm.ResourceEnergy)
		limit = allFrozenEnergy(rec)
	} else {
		return 0, 0, 0
	}
	if amount > limit {
		amount = limit
	}
	if limit <= usageBalance {
		return 0, amount, restore
	}
	if limit == 0 {
		return 0, amount, restore
	}
	clean := mulDiv(amount, limit-usageBalance, limit)
	return clean, amount - clean, restore
}

// ResourceUsage returns (usedBalance, restoreSeconds) for a raw type.
func (s *StateDB) ResourceUsage(addr TronAddr, typ int64) (int64, int64) {
	rec, ok := s.loadAccountRec(addr)
	if !ok {
		return 0, 0
	}
	if typ == 0 {
		return s.usageBalanceLocked(rec, tvm.ResourceBandwidth)
	}
	if typ == 1 {
		return s.usageBalanceLocked(rec, tvm.ResourceEnergy)
	}
	return 0, 0
}

// TotalResource returns all frozen (V1+V2+acquired) for a raw type.
func (s *StateDB) TotalResource(addr TronAddr, typ int64) int64 {
	rec, ok := s.loadAccountRec(addr)
	if !ok {
		return 0
	}
	if typ == 0 {
		return allFrozenBandwidth(rec)
	}
	if typ == 1 {
		return allFrozenEnergy(rec)
	}
	return 0
}

// TotalDelegatedResource returns delegated-out totals (V1+V2).
func (s *StateDB) TotalDelegatedResource(addr TronAddr, typ int64) int64 {
	rec, ok := s.loadAccountRec(addr)
	if !ok {
		return 0
	}
	if typ == 0 {
		return rec.DelegatedV1BW + rec.DelegatedV2BW
	}
	if typ == 1 {
		return rec.DelegatedV1Energy + rec.DelegatedV2Energy
	}
	return 0
}

// TotalAcquiredResource returns acquired totals (V1+V2).
func (s *StateDB) TotalAcquiredResource(addr TronAddr, typ int64) int64 {
	rec, ok := s.loadAccountRec(addr)
	if !ok {
		return 0
	}
	if typ == 0 {
		return rec.AcquiredV1BW + rec.AcquiredV2BW
	}
	if typ == 1 {
		return rec.AcquiredV1Energy + rec.AcquiredV2Energy
	}
	return 0
}

// DelegationV2Of returns the V2 delegation totals, locked included.
func (s *StateDB) DelegationV2Of(from, to TronAddr) (bandwidth, energy int64, ok bool) {
	rec, found := s.loadDelegationRec(from, to, true)
	if !found {
		return 0, 0, false
	}
	return rec.Bandwidth + rec.LockedBandwidth, rec.Energy + rec.LockedEnergy, true
}

// DelegationV1Of returns the V1 delegation amounts (actuator helper).
func (s *StateDB) DelegationV1Of(from, to TronAddr) (bandwidth, energy int64, ok bool) {
	rec, found := s.loadDelegationRec(from, to, false)
	if !found {
		return 0, 0, false
	}
	return rec.Bandwidth, rec.Energy, true
}

// ---------- EnergyModel ----------

// EnergyFactor catches the contract's dynamic-energy state up to the current
// cycle (journaled) and returns 10000 + penalty factor. Integer form of
// ContractStateCapsule.catchUpToCycle.
func (s *StateDB) EnergyFactor(addr TronAddr) int64 {
	crec, ok := s.loadContractRec(addr)
	if !ok {
		return factorDecimal
	}
	current := s.currentCycle()
	if crec.UpdateCycle == current {
		return factorDecimal + crec.EnergyFactorPenalty
	}
	threshold := s.paramOr(0, "dynamicEnergyThreshold", "getDynamicEnergyThreshold", "DYNAMIC_ENERGY_THRESHOLD")
	increase := s.paramOr(0, "dynamicEnergyIncreaseFactor", "getDynamicEnergyIncreaseFactor", "DYNAMIC_ENERGY_INCREASE_FACTOR")
	maxFactor := s.paramOr(0, "dynamicEnergyMaxFactor", "getDynamicEnergyMaxFactor", "DYNAMIC_ENERGY_MAX_FACTOR")
	_, _ = s.mutateContract(addr, false, func(r *contractRecord) error {
		last := r.UpdateCycle
		factor := r.EnergyFactorPenalty
		if last > current || last == 0 {
			r.UpdateCycle = current
			r.EnergyFactorPenalty = 0
			r.EnergyUsage = 0
			return nil
		}
		if r.EnergyUsage > threshold && increase != 0 {
			last++
			// (factor+decimal)*(decimal+increase)/decimal - decimal
			v := mulDiv(factor+factorDecimal, factorDecimal+increase, factorDecimal) - factorDecimal
			if maxFactor > 0 && v > maxFactor {
				v = maxFactor
			}
			if v < 0 {
				v = 0
			}
			factor = v
		}
		cycles := current - last
		if cycles <= 0 {
			r.UpdateCycle = last
			r.EnergyFactorPenalty = factor
			r.EnergyUsage = 0
			return nil
		}
		// Decay: multiply by (40000-increase)/40000 per cycle, integer.
		num := int64(decreaseDivision)*factorDecimal - increase
		value := factor + factorDecimal
		if num <= 0 {
			value = factorDecimal
		} else {
			den := int64(decreaseDivision) * factorDecimal
			for i := int64(0); i < cycles && value > factorDecimal; i++ {
				value = mulDiv(value, num, den)
				if value < factorDecimal {
					value = factorDecimal
				}
			}
		}
		r.UpdateCycle = current
		r.EnergyFactorPenalty = value - factorDecimal
		if r.EnergyFactorPenalty < 0 {
			r.EnergyFactorPenalty = 0
		}
		r.EnergyUsage = 0
		return nil
	})
	after, ok := s.loadContractRec(addr)
	if !ok {
		return factorDecimal
	}
	return factorDecimal + after.EnergyFactorPenalty
}

// AddEnergyUsage adds dynamic-energy usage to a contract (journaled).
// A missing contract record is a no-op.
func (s *StateDB) AddEnergyUsage(addr TronAddr, n int64) {
	if _, ok := s.loadContractRec(addr); !ok {
		return
	}
	_, _ = s.mutateContract(addr, false, func(r *contractRecord) error {
		r.EnergyUsage += n
		return nil
	})
}

// ---------- SelfDestruct ----------

// CanSelfDestruct implements canSuicide2: no unexpired V1 freeze, no V1/V2
// delegated-out resources, and no unexpired V2 unfreeze entries.
func (s *StateDB) CanSelfDestruct(owner TronAddr) bool {
	rec, ok := s.loadAccountRec(owner)
	if !ok {
		return false
	}
	now := s.nowMs()
	for _, f := range rec.FrozenV1BW {
		if f.ExpireTime > now && f.Balance > 0 {
			return false
		}
	}
	if rec.FrozenV1Energy.Balance > 0 && rec.FrozenV1Energy.ExpireTime > now {
		return false
	}
	if rec.DelegatedV1BW != 0 || rec.DelegatedV1Energy != 0 {
		return false
	}
	if rec.DelegatedV2BW != 0 || rec.DelegatedV2Energy != 0 {
		return false
	}
	for _, u := range rec.UnfrozenV2 {
		if u.ExpireTime > now && u.Amount > 0 {
			return false
		}
	}
	return true
}

func (s *StateDB) markSelfDestructed(addr TronAddr) {
	old, had := s.selfDestructed[addr]
	s.pushUndo(func() {
		if had {
			s.selfDestructed[addr] = old
		} else {
			delete(s.selfDestructed, addr)
		}
	})
	s.selfDestructed[addr] = true
}

// IsSelfDestructed reports the per-tx self-destruct mark.
func (s *StateDB) IsSelfDestructed(addr TronAddr) bool { return s.selfDestructed[addr] }

// SelfDestruct implements Program.suicide/suicide2 (both
// branches merged). withdrawn is the expired V2 unfreeze balance
// paid to the beneficiary (or black hole).
func (s *StateDB) SelfDestruct(owner, beneficiary TronAddr) (int64, error) {
	orec, ok := s.loadAccountRec(owner)
	if !ok {
		return 0, fmt.Errorf("%w: %x", ErrAccountNotFound, owner[:])
	}
	created := s.createdInTx[owner]
	self := owner == beneficiary
	if self && !created {
		// suicide2: mark only, no transfer.
		s.markSelfDestructed(owner)
		return 0, nil
	}
	now := s.nowMs()
	// Effective inheritor.
	inh := beneficiary
	if self {
		inh = BlackHoleAddress
	}
	// Pre-validate overflow and beneficiary existence (creating it is part
	// of the transfer, journaled like any write).
	if _, ok := s.loadAccountRec(inh); !ok {
		s.ensureBareAccount(inh)
		// java createAccountIfNotExist creates with default permissions
		s.CreateAccount(inh)
	}
	inhRec, inhOK := s.loadAccountRec(inh)
	if !inhOK || inhRec == nil {
		// Beneficiary could not be loaded/created (e.g. fork fetch
		// failure, already recorded as the sticky error). Never panic:
		// report the failure to the caller.
		if s.err != nil {
			return 0, s.err
		}
		return 0, fmt.Errorf("%w: beneficiary %x unavailable", ErrAccountNotFound, inh[:])
	}
	var v1Frozen int64
	for _, f := range orec.FrozenV1BW {
		v1Frozen += f.Balance
	}
	v1Frozen += orec.FrozenV1Energy.Balance
	var expiredV2 int64
	for _, u := range orec.UnfrozenV2 {
		if u.ExpireTime <= now {
			expiredV2 += u.Amount
		}
	}
	// Overflow pre-checks against the (reward-adjusted) owner balance.
	rewardAmt := orec.Allowance
	if rewardAmt < 0 {
		rewardAmt = 0
	}
	ownerBalance := orec.Balance + rewardAmt
	inhBalance := inhRec.Balance
	if self && owner == BlackHoleAddress {
		inhBalance = 0 // burned in place: balance zeroed below, nothing added
	}
	type tokMove struct {
		id  int64
		amt int64
	}
	var moves []tokMove
	for _, id := range sortedTokenIDs(orec.TokenBalances) {
		amt := orec.TokenBalances[id]
		if amt == 0 {
			continue
		}
		moves = append(moves, tokMove{id, amt})
		if !self {
			if _, ok := add64(inhRec.TokenBalances[id], amt); !ok {
				return 0, fmt.Errorf("%w: token %d overflow", ErrOverflow, id)
			}
		}
	}
	if !(self && owner == BlackHoleAddress) {
		total, ok1 := add64(ownerBalance, v1Frozen)
		total, ok2 := add64(total, expiredV2)
		_, ok3 := add64(inhBalance, total)
		if !ok1 || !ok2 || !ok3 {
			return 0, ErrOverflow
		}
	}
	// 1. Withdraw reward, clear votes.
	oldVotes := append([]voteRecord(nil), orec.Votes...)
	_, _ = s.mutateAccount(owner, false, func(r *accountRecord) error {
		accrueRewardLocked(r)
		if r.Allowance > 0 {
			r.Balance += r.Allowance
			r.Allowance = 0
			r.LatestWithdraw = now
		}
		r.Votes = nil
		return nil
	})
	// 2. Transfer TRX balance + tokens + V1 frozen + expired V2 to inheritor.
	cur, _ := s.loadAccountRec(owner)
	bal := cur.Balance
	_, _ = s.mutateAccount(owner, false, func(r *accountRecord) error {
		r.Balance = 0
		return nil
	})
	if inh != owner {
		_, _ = s.mutateAccount(inh, true, func(r *accountRecord) error {
			r.Balance += bal + v1Frozen + expiredV2
			return nil
		})
		for _, mv := range moves {
			s.AddTokenBalance(inh, mv.id, mv.amt)
		}
	}
	// Owner tokens are burned/moved: clear them.
	_, _ = s.mutateAccount(owner, false, func(r *accountRecord) error {
		r.TokenBalances = nil
		return nil
	})
	// 3. Transfer FrozenV2 to inheritor, clear V1 frozen & owner V2 state.
	if inh != owner {
		_, _ = s.mutateAccount(inh, false, func(r *accountRecord) error {
			src, _ := s.loadAccountRec(owner)
			if src != nil {
				for i := 0; i < 3; i++ {
					r.FrozenV2[i] += src.FrozenV2[i]
				}
			}
			return nil
		})
	}
	// V1 total weights: subtract owner's V1 frozen weights (transferred as
	// liquid balance to the inheritor, as in java).
	{
		var bwSum, enSum int64
		for _, f := range orec.FrozenV1BW {
			bwSum += f.Balance
		}
		enSum = orec.FrozenV1Energy.Balance
		s.addTotalWeightDelta(tvm.ResourceBandwidth, -bwSum/TRXPrecision)
		s.addTotalWeightDelta(tvm.ResourceEnergy, -enSum/TRXPrecision)
	}
	_, _ = s.mutateAccount(owner, false, func(r *accountRecord) error {
		r.FrozenV1BW = nil
		r.FrozenV1Energy = frozenRecord{}
		r.FrozenV2 = [3]int64{}
		r.UnfrozenV2 = nil
		r.NetUsage = 0
		r.NetWindowSize = 0
		r.EnergyUsage = 0
		r.EnergyWindowSize = 0
		return nil
	})
	if len(oldVotes) > 0 {
		s.syncWitnessVoteCounts(oldVotes, nil)
	}
	// 4. Mark and (only if created in this tx) delete.
	s.markSelfDestructed(owner)
	if created {
		s.deleteAccountInternal(owner)
	}
	return expiredV2, nil
}

func (s *StateDB) deleteAccountInternal(addr TronAddr) {
	// Account tombstone (journaled via mutate).
	_, _ = s.mutateAccount(addr, true, func(rec *accountRecord) error {
		*rec = accountRecord{Deleted: true}
		return nil
	})
	_, _ = s.mutateContract(addr, true, func(rec *contractRecord) error {
		*rec = contractRecord{Deleted: true}
		return nil
	})
	// Storage rows and transient slots.
	for _, k := range sortedSlots(s.storage, addr) {
		old, present := s.storage[k]
		s.pushUndo(func() {
			if present {
				s.storage[k] = old
			} else {
				delete(s.storage, k)
			}
		})
		s.storage[k] = storageEntry{deleted: true}
	}
	for k := range s.transient {
		if k.addr != addr {
			continue
		}
		old, present := s.transient[k]
		s.pushUndo(func() {
			if present {
				s.transient[k] = old
			} else {
				delete(s.transient, k)
			}
		})
		delete(s.transient, k)
	}

	// NOTE: storage rows that exist only in the backend (not yet
	// materialised in the overlay) are shadowed after deletion by the
	// account tombstone check in GetState (missing account -> no row),
	// and re-creation in a later tx materialises fresh local rows only
	// after the account is recreated (CreatedLocally=true then).
}

// DeleteAccount removes an account, its contract, storage and transient
// slots (Admin helper, journaled). Delegations/votes are not cleaned up:
// callers (actuators) must cancel them first, mirroring java invariants.
func (s *StateDB) DeleteAccount(addr TronAddr) {
	s.deleteAccountInternal(addr)
}

// UnfreezeV2Entry is a pending Stake 2.0 unfreeze entry.
type UnfreezeV2Entry struct {
	Type       int32
	Amount     int64
	ExpireTime int64
}

// UnfrozenV2Of returns a copy of pending unfreeze entries.
func (s *StateDB) UnfrozenV2Of(addr TronAddr) []UnfreezeV2Entry {
	rec, ok := s.loadAccountRec(addr)
	if !ok {
		return nil
	}
	out := make([]UnfreezeV2Entry, len(rec.UnfrozenV2))
	for i, u := range rec.UnfrozenV2 {
		out[i] = UnfreezeV2Entry{u.Type, u.Amount, u.ExpireTime}
	}
	return out
}

var _ = slices.Clone[[]voteRecord]
