package tvm

// maxVotes is java MAX_VOTE_NUMBER.
const maxVotes = 30

func opCallTokenValue(f *frame) ([]byte, error) { f.push(f.tokenValue); return nil, nil }
func opCallTokenID(f *frame) ([]byte, error)    { f.push(f.tokenID); return nil, nil }

// opTokenBalance: [address, tokenID(top)] -> [balance].
func opTokenBalance(f *frame) ([]byte, error) {
	word := f.pop()
	id, ok := signedInt64(&word)
	if !ok {
		return nil, transferErr(ErrTokenID, "%s", word.Dec())
	}
	if id <= minTokenID {
		return nil, ErrTokenID
	}
	f.pushInt(f.evm.state.GetTokenBalance(f.popAddr(), id))
	return nil, nil
}

func opIsContract(f *frame) ([]byte, error) {
	f.pushBool(f.evm.state.IsContract(f.popAddr()))
	return nil, nil
}

// opSelfDestruct is java suicide / suicide2; the state does the bookkeeping.
func opSelfDestruct(f *frame) ([]byte, error) {
	if f.static {
		return nil, ErrStaticWrite
	}
	if !f.evm.state.CanSelfDestruct(f.address) {
		return nil, ErrRevert
	}
	beneficiary := f.popAddr()
	f.evm.nonce++
	withdrawn, err := f.evm.state.SelfDestruct(f.address, beneficiary)
	if err != nil {
		return nil, transferErr(ErrTransfer, "selfdestruct: %v", err)
	}
	if withdrawn > 0 {
		f.evm.nonce++
	}
	f.stopped = true
	return nil, nil
}

// staking wraps a state-changing system opcode: it consumes a nonce, journals
// the hook and reports whether it succeeded.
func (f *frame) staking(hook func(StateDB) error) bool {
	f.evm.nonce++
	return f.journaled(hook)
}

// journaled runs a state hook, rolling its writes back if it fails.
func (f *frame) journaled(hook func(StateDB) error) bool {
	snap := f.evm.state.Snapshot()
	if err := hook(f.evm.state); err != nil {
		f.evm.state.RevertToSnapshot(snap)
		return false
	}
	return true
}

// amountHook runs a staking hook that takes a signed 64-bit amount.
func (f *frame) amountHook(amount word, hook func(StateDB, int64) error) {
	f.pushBool(f.staking(func(s StateDB) error {
		v, ok := signedInt64(&amount)
		if !ok {
			return ErrValueRange
		}
		return hook(s, v)
	}))
}

// resourceV1 is java parseResourceCode (low 32 bits).
func resourceV1(w word) ResourceType {
	switch int32(w[0]) {
	case 0:
		return ResourceBandwidth
	case 1:
		return ResourceEnergy
	}
	return ResourceUnrecognized
}

// resourceV2 is java parseResourceCodeV2 (signed byte range).
func resourceV2(w word) ResourceType {
	if v, ok := signedInt64(&w); ok && v >= 0 && v <= 2 {
		return ResourceType(v)
	}
	return ResourceUnrecognized
}

// opFreeze: [receiver, amount, resource(top)] -> [0]. Stake 1.0 freezing is
// disabled once Stake 2.0 is active.
func opFreeze(f *frame) ([]byte, error) {
	if f.static {
		return nil, ErrStaticWrite
	}
	f.pop()
	f.pop()
	f.back(0).Clear()
	return nil, nil
}

// opUnfreeze: [receiver, resource(top)] -> [ok].
func opUnfreeze(f *frame) ([]byte, error) {
	if f.static {
		return nil, ErrStaticWrite
	}
	res, receiver := resourceV1(f.pop()), f.popAddr()
	f.pushBool(f.staking(func(s StateDB) error { return s.Unfreeze(f.address, receiver, res) }))
	return nil, nil
}

// opFreezeExpireTime: [target, resource(top)] -> [seconds].
func opFreezeExpireTime(f *frame) ([]byte, error) {
	res, target := resourceV1(f.pop()), f.popAddr()
	f.pushInt(f.evm.state.FreezeExpireTime(f.address, target, res) / 1000)
	return nil, nil
}

// opFreezeBalanceV2: [amount, resource(top)] -> [ok].
func opFreezeBalanceV2(f *frame) ([]byte, error) {
	if f.static {
		return nil, ErrStaticWrite
	}
	res, amount := resourceV2(f.pop()), f.pop()
	f.amountHook(amount, func(s StateDB, v int64) error { return s.FreezeBalanceV2(f.address, v, res) })
	return nil, nil
}

// opUnfreezeBalanceV2: [amount, resource(top)] -> [ok].
func opUnfreezeBalanceV2(f *frame) ([]byte, error) {
	if f.static {
		return nil, ErrStaticWrite
	}
	res, amount := resourceV2(f.pop()), f.pop()
	f.amountHook(amount, func(s StateDB, v int64) error {
		withdrawn, err := s.UnfreezeBalanceV2(f.address, v, res)
		if err == nil && withdrawn > 0 {
			f.evm.nonce++
		}
		return err
	})
	return nil, nil
}

// opCancelAllUnfreezeV2: [] -> [ok].
func opCancelAllUnfreezeV2(f *frame) ([]byte, error) {
	if f.static {
		return nil, ErrStaticWrite
	}
	f.pushBool(f.staking(func(s StateDB) error {
		withdrawn, err := s.CancelAllUnfreezeV2(f.address)
		if err == nil && withdrawn > 0 {
			f.evm.nonce++
		}
		return err
	}))
	return nil, nil
}

// amountResult runs a hook whose result is an amount, 0 on failure.
func (f *frame) amountResult(hook func(StateDB) (int64, error)) {
	var amount int64
	if f.staking(func(s StateDB) (err error) {
		amount, err = hook(s)
		return err
	}) {
		f.pushInt(amount)
	} else {
		f.pushInt(0)
	}
}

func opWithdrawExpireUnfreeze(f *frame) ([]byte, error) {
	if f.static {
		return nil, ErrStaticWrite
	}
	f.amountResult(func(s StateDB) (int64, error) { return s.WithdrawExpireUnfreeze(f.address) })
	return nil, nil
}

func opWithdrawReward(f *frame) ([]byte, error) {
	if f.static {
		return nil, ErrStaticWrite
	}
	f.amountResult(func(s StateDB) (int64, error) { return s.WithdrawReward(f.address) })
	return nil, nil
}

// opDelegateResource: [receiver, amount, resource(top)] -> [ok].
func opDelegateResource(f *frame) ([]byte, error) {
	if f.static {
		return nil, ErrStaticWrite
	}
	res, amount, receiver := resourceV2(f.pop()), f.pop(), f.popAddr()
	f.amountHook(amount, func(s StateDB, v int64) error {
		return s.DelegateResource(f.address, receiver, v, res)
	})
	return nil, nil
}

// opUnDelegateResource: [receiver, amount, resource(top)] -> [ok].
func opUnDelegateResource(f *frame) ([]byte, error) {
	if f.static {
		return nil, ErrStaticWrite
	}
	res, amount, receiver := resourceV2(f.pop()), f.pop(), f.popAddr()
	f.amountHook(amount, func(s StateDB, v int64) error {
		return s.UnDelegateResource(f.address, receiver, v, res)
	})
	return nil, nil
}

// opVoteWitness: [witnessOff, witnessLen, amountOff, amountLen(top)] -> [ok].
// Each offset points at a Solidity array (length word, then elements).
func opVoteWitness(f *frame) ([]byte, error) {
	if f.static {
		return nil, ErrStaticWrite
	}
	amountLen, amountOff := f.popInt(), f.popInt()
	witnessLen, witnessOff := f.popInt(), f.popInt()
	f.evm.nonce++
	element := func(off, i uint64) (w word) {
		w.SetBytes(f.memory[off+i*32 : off+i*32+32])
		return w
	}
	if w, a := element(witnessOff, 0), element(amountOff, 0); w != *int64Word(int64(witnessLen)) || a != *int64Word(int64(amountLen)) {
		return nil, ErrVoteArray
	}
	if witnessLen != amountLen || witnessLen > maxVotes {
		f.pushBool(false)
		return nil, nil
	}
	f.pushBool(f.journaled(func(s StateDB) error {
		votes := make([]Vote, witnessLen)
		for i := range witnessLen {
			witness, amount := element(witnessOff, i+1), element(amountOff, i+1)
			count, ok := signedInt64(&amount)
			if !ok {
				return ErrValueRange
			}
			votes[i] = Vote{Witness: wordAddr(&witness), Count: count}
		}
		return s.VoteWitness(f.address, votes)
	}))
	return nil, nil
}
