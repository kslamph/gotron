package tvm

import "testing"

const token = 1_000_001

func tokenEnv(t *testing.T) *env {
	e := newEnv(t)
	e.state.assets[token] = true
	e.state.deploy(contract, nil)
	e.state.tokens[tokenKey{contract, token}] = 500
	return e
}

// callToken calls callee transferring value of token id.
func callToken(id, value n) []byte {
	return asm(n(0), n(0), n(0), n(0), id, value, callee, GAS, CALLTOKEN)
}

func TestCallToken(t *testing.T) {
	e := tokenEnv(t)
	e.state.deploy(callee, asm(
		CALLTOKENVALUE, n(0), SSTORE,
		CALLTOKENID, n(1), SSTORE,
		CALLVALUE, n(2), SSTORE,
		n(token), ADDRESS, SWAP1, TOKENBALANCE, n(3), SSTORE,
	))
	// TOKENBALANCE takes [address, tokenID(top)].
	eq(t, "flag", e.word(callToken(token, 40)), num(1))
	for key, want := range map[uint64]uint64{0: 40, 1: token, 2: 0, 3: 40} {
		v, _ := e.state.GetState(callee, num(key))
		eq(t, "slot", v, num(want))
	}
	eq(t, "sender tokens", e.state.GetTokenBalance(contract, token), 460)
	eq(t, "callee tokens", e.state.GetTokenBalance(callee, token), 40)

	eq(t, "insufficient", e.word(callToken(token, 10_000)), Hash{})
}

func TestCallTokenInvalidID(t *testing.T) {
	for _, id := range []n{0, 5, minTokenID} {
		res := tokenEnv(t).run(callToken(id, 1))
		wantErr(t, res.Err, ErrTokenID)
		if res.EnergyUsed > 100_000 {
			t.Errorf("id %d burned %d", id, res.EnergyUsed)
		}
	}
}

func TestTopLevelTokenTransfer(t *testing.T) {
	e := tokenEnv(t)
	e.state.tokens[tokenKey{owner, token}] = 9
	e.state.deploy(contract, asm(CALLTOKENID, CALLTOKENVALUE, ADD, returnTop))
	res := e.call(Message{TokenID: token, TokenValue: 9})
	eq(t, "error", res.Err, nil)
	eq(t, "id+value", Hash(res.ReturnData), num(token+9))
	eq(t, "owner tokens", e.state.GetTokenBalance(owner, token), 0)
}

func TestTokenBalanceAndIsContract(t *testing.T) {
	e := tokenEnv(t)
	eq(t, "balance", e.word(contract, n(token), TOKENBALANCE), num(500))
	res := e.run(asm(contract, n(1), TOKENBALANCE))
	wantErr(t, res.Err, ErrTokenID)
	eq(t, "bad id burns", res.EnergyUsed, testEnergy)

	eq(t, "contract", e.word(contract, ISCONTRACT), num(1))
	eq(t, "eoa", e.word(owner, ISCONTRACT), Hash{})

	// True inside the constructor, before any code exists.
	res = newEnv(t).evm().Create(Message{Caller: owner, EnergyLimit: testEnergy,
		Input: asm(ADDRESS, ISCONTRACT, returnTop)})
	// The returned word becomes the code; its 32 bytes are stored as is.
	eq(t, "in constructor", Hash(res.ReturnData), num(1))
}

func TestStakingOpcodes(t *testing.T) {
	for _, tc := range []struct {
		name string
		code []byte
		want uint64
		hook string
	}{
		{"freeze is a no-op", asm(other, n(1), n(1), FREEZE), 0, ""},
		{"unfreeze", asm(other, n(1), UNFREEZE), 1, "unfreeze"},
		{"expire time", asm(other, n(1), FREEZEEXPIRETIME), 5, ""},
		{"freeze v2", asm(n(7), n(1), FREEZEBALANCEV2), 1, "freezeV2"},
		{"unfreeze v2", asm(n(7), n(1), UNFREEZEBALANCEV2), 1, "unfreezeV2"},
		{"cancel all", asm(CANCELALLUNFREEZEV2), 1, "cancelAll"},
		{"withdraw expire", asm(WITHDRAWEXPIREUNFREEZE), 11, "withdrawExpire"},
		{"delegate", asm(other, n(7), n(0), DELEGATERESOURCE), 1, "delegate"},
		{"undelegate", asm(other, n(7), n(0), UNDELEGATERESOURCE), 1, "undelegate"},
		{"withdraw reward", asm(WITHDRAWREWARD), 22, "reward"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			eq(t, "result", e.word(tc.code), num(tc.want))
			var hook string
			if len(e.state.calls) > 0 {
				hook = e.state.calls[0]
			}
			eq(t, "hook", hook, tc.hook)

			if tc.hook != "" {
				e.state.calls, e.state.hookErr = nil, ErrValueRange
				eq(t, "failed result", e.word(tc.code), Hash{})
				eq(t, "rolled back", len(e.state.calls), 0)
			}
		})
	}
}

func TestStakingNonce(t *testing.T) {
	e := newEnv(t)
	e.state.withdrawn = 3
	// UNFREEZEBALANCEV2 takes a second nonce when it also withdraws.
	got := e.word(n(7), n(1), UNFREEZEBALANCEV2, POP, create0)
	eq(t, "address", got, fullHashWord(CreateAddress(txID, 2)))
}

func TestVoteWitness(t *testing.T) {
	e := newEnv(t)
	witness := addrHashWord(other)
	// witnesses at 0x00: [1, other]; amounts at 0x40: [1, 9].
	setup := asm(n(1), n(0), MSTORE, witness, n(32), MSTORE, n(1), n(64), MSTORE, n(9), n(96), MSTORE)
	eq(t, "ok", e.word(setup, n(0), n(1), n(64), n(1), VOTEWITNESS), num(1))
	eq(t, "votes", len(e.state.votes), 1)
	eq(t, "vote", e.state.votes[0], Vote{Witness: other, Count: 9})

	res := e.run(asm(setup, n(0), n(2), n(64), n(1), VOTEWITNESS))
	wantErr(t, res.Err, ErrVoteArray)
}

func TestSelfDestruct(t *testing.T) {
	e := newEnv(t)
	e.state.deploy(contract, nil)
	e.state.edit(contract, func(a *mockAccount) { a.balance = 50 })
	res := e.run(asm(other, SELFDESTRUCT))
	eq(t, "error", res.Err, nil)
	eq(t, "beneficiary", e.state.beneficiary, other)
	eq(t, "balance", e.state.GetBalance(other), 50)
	eq(t, "energy", res.EnergyUsed, 3+5000+25000)

	e.state.noDestruct = true
	wantErr(t, e.run(asm(other, SELFDESTRUCT)).Err, ErrRevert)
}
