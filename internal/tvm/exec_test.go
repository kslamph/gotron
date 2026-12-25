package tvm

import "testing"

func TestFailureClasses(t *testing.T) {
	for _, tc := range []struct {
		name string
		code []byte
		err  error
		used uint64
	}{
		{"revert", asm(n(0), n(0), REVERT), ErrRevert, 4},
		{"invalid", asm(0xfe), ErrInvalidOpcode, testEnergy},
		{"undefined", asm(0x0c), ErrInvalidOpcode, testEnergy},
		{"underflow", asm(ADD), ErrStackUnderflow, testEnergy},
		{"bad jump", asm(n(1), JUMP), ErrInvalidJump, testEnergy},
		{"memory limit", asm(n(1), n(memoryLimit), MSTORE8), ErrMemoryOverflow, testEnergy},
		{"success", asm(n(1), n(0), MSTORE, STOP), nil, 3 + 2 + 1 + 3},
		{"sstore new", asm(n(1), n(0), SSTORE), nil, 3 + 2 + 20000},
		{"sstore zero twice", asm(n(0), n(0), SSTORE, n(1), n(0), SSTORE), nil, 2 + 2 + 5000 + 3 + 2 + 5000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res := newEnv(t).run(tc.code)
			wantErr(t, res.Err, tc.err)
			eq(t, "energy", res.EnergyUsed, tc.used)
		})
	}
}

func TestInfiniteLoopRunsOutOfEnergy(t *testing.T) {
	res := newEnv(t).run(asm(JUMPDEST, n(0), JUMP))
	wantErr(t, res.Err, ErrOutOfEnergy)
}

// forwarded is the energy offered to sub-calls, so a burnt child leaves the
// parent enough to carry on.
const forwarded = 100_000

// callOp calls callee with no data, leaving the success flag.
func callOp(value n) []byte {
	return asm(n(0), n(0), n(0), n(0), value, callee, n(forwarded), CALL)
}

func TestNestedFailureEnergy(t *testing.T) {
	for _, tc := range []struct {
		name  string
		child []byte
		burns bool
	}{
		{"revert", asm(n(0), n(0), REVERT), false},
		{"invalid", asm(0xfe), true},
		// A TransferException in a child (CALL to itself with value) still
		// forfeits the forwarded energy at the parent.
		{"transfer error", asm(n(0), n(0), n(0), n(0), n(1), callee, GAS, CALL), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			e.state.deploy(callee, tc.child)
			e.state.edit(callee, func(a *mockAccount) { a.balance = 5 })
			res := e.run(append(callOp(0), returnTop...))
			eq(t, "error", res.Err, nil)
			eq(t, "flag", Hash(res.ReturnData), Hash{})
			if burnt := res.EnergyUsed > forwarded; burnt != tc.burns {
				t.Errorf("energy used %d", res.EnergyUsed)
			}
		})
	}
}

func TestSelfCallWithValueKeepsEnergyAtTopLevel(t *testing.T) {
	e := newEnv(t)
	e.state.deploy(contract, asm(n(0), n(0), n(0), n(0), n(1), contract, GAS, CALL))
	e.state.edit(contract, func(a *mockAccount) { a.balance = 5 })
	res := e.call(Message{})
	wantErr(t, res.Err, ErrTransfer)
	if res.EnergyUsed > 20_000 {
		t.Errorf("TransferException burned %d", res.EnergyUsed)
	}
}

func TestCallValueAndReturnData(t *testing.T) {
	e := newEnv(t)
	e.state.deploy(callee, asm(CALLVALUE, returnTop))
	e.state.deploy(contract, nil)
	e.state.edit(contract, func(a *mockAccount) { a.balance = 100 })
	got := e.word(callOp(7), POP, RETURNDATASIZE, n(0), n(0), RETURNDATACOPY, n(0), MLOAD)
	eq(t, "callvalue", got, num(7))
	eq(t, "callee balance", e.state.GetBalance(callee), 7)

	// Sending more than the balance just pushes 0 and refunds.
	eq(t, "insufficient", e.word(callOp(1000)), Hash{})

	// Value sent to a new address creates the account and costs 9000+25000.
	res := e.run(asm(n(0), n(0), n(0), n(0), n(1), other, n(0), CALL, STOP))
	eq(t, "created", e.state.Exist(other), true)
	// Six pushes, CALL 40+9000+25000, less the unused 2300 stipend.
	eq(t, "energy", res.EnergyUsed, 5*2+2*3+40+9000+25000-2300)
}

func TestStaticCallForbidsWrites(t *testing.T) {
	e := newEnv(t)
	e.state.deploy(callee, asm(n(1), n(0), SSTORE))
	eq(t, "flag", e.word(n(0), n(0), n(0), n(0), callee, n(forwarded), STATICCALL), Hash{})
}

func TestDelegateCallContext(t *testing.T) {
	e := newEnv(t)
	e.state.deploy(callee, asm(CALLER, n(1), SSTORE, ADDRESS, n(2), SSTORE))
	e.run(asm(n(0), n(0), n(0), n(0), callee, GAS, DELEGATECALL))
	v, _ := e.state.GetState(contract, num(1))
	eq(t, "caller", v, addrHashWord(owner))
	v, _ = e.state.GetState(contract, num(2))
	eq(t, "address", v, addrHashWord(contract))
}

func TestEnvironmentWords(t *testing.T) {
	e := newEnv(t)
	eq(t, "address", e.word(ADDRESS), addrHashWord(contract))
	eq(t, "origin", e.word(ORIGIN), addrHashWord(owner))
	eq(t, "coinbase keeps 0x41", e.word(COINBASE), fullHashWord(testAddr(0xcb)))
	eq(t, "timestamp", e.word(TIMESTAMP), num(1_700_000_000))
	eq(t, "chainid", e.word(CHAINID), num(728126428))
	eq(t, "basefee", e.word(BASEFEE), num(210))
	eq(t, "gasprice", e.word(GASPRICE), Hash{})
	eq(t, "gaslimit", e.word(GASLIMIT), Hash{})
	eq(t, "blockhash", e.word(n(999), BLOCKHASH), num(999&0xff))
	eq(t, "future blockhash", e.word(n(1000), BLOCKHASH), Hash{})
	eq(t, "extcodehash missing", e.word(other, EXTCODEHASH), Hash{})
	eq(t, "extcodehash eoa", e.word(owner, EXTCODEHASH), Keccak256())
}

func TestDynamicEnergy(t *testing.T) {
	e := newEnv(t)
	e.state.factor = 2 * factorDecimal
	res := e.run(asm(n(1), n(2), ADD, STOP))
	eq(t, "energy", res.EnergyUsed, 18)
	eq(t, "penalty", res.EnergyPenalty, 9)
	eq(t, "usage", e.state.usage[contract], 9)

	// CALL is penalised on its own cost, not on the forwarded energy.
	res = e.run(asm(callOp(0), STOP))
	eq(t, "call energy", res.EnergyUsed, 2*(5*2+2*3+40))
}

// Opcodes after a CALL must not inherit its forwarded energy or penalty.
func TestDynamicEnergyUsageAfterCall(t *testing.T) {
	// Five PUSH0 (10), two pushes (6), CALL 40, POP 2, PUSH1 3, POP 2.
	const base = 10 + 6 + 40 + 2 + 3 + 2
	for _, factor := range []int64{1, 2} {
		e := newEnv(t)
		e.state.factor = factor * factorDecimal
		res := e.run(asm(callOp(0), POP, n(1), POP, STOP))
		eq(t, "usage", e.state.usage[contract], base)
		eq(t, "energy", res.EnergyUsed, uint64(factor)*base)
		eq(t, "penalty", res.EnergyPenalty, uint64(factor-1)*base)
	}
}
