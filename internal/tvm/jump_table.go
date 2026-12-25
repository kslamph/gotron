package tvm

import "github.com/holiman/uint256"

type operation struct {
	// execute returns the frame's output for RETURN and REVERT.
	execute func(*frame) ([]byte, error)
	// energy is the constant part; dynamic adds to it and reports the memory
	// size the operation needs.
	energy  uint64
	dynamic func(*frame) (energy, memSize uint64, err error)

	pops, pushes int
	jumps        bool // execute sets pc itself
	isCall       bool // dynamic applies the energy penalty itself
	osaka        bool
}

var jumpTable [256]operation

func init() { jumpTable = newJumpTable() }

// Energy tiers from java EnergyCost.
const (
	zeroTier    = 0
	specialTier = 1
	baseTier    = 2
	veryLowTier = 3
	lowTier     = 5
	midTier     = 8
	highTier    = 10
	extTier     = 20
)

func newJumpTable() (t [256]operation) {
	set := func(op int, pops, pushes int, energy uint64, exec func(*frame) ([]byte, error)) *operation {
		t[op] = operation{execute: exec, energy: energy, pops: pops, pushes: pushes}
		return &t[op]
	}
	// Pure stack operations: the result replaces the last operand.
	unary := func(op int, energy uint64, fn func(x *uint256.Int)) {
		set(op, 1, 1, energy, func(f *frame) ([]byte, error) {
			fn(f.back(0))
			return nil, nil
		})
	}
	binary := func(op int, energy uint64, fn func(x, y *uint256.Int)) {
		set(op, 2, 1, energy, func(f *frame) ([]byte, error) {
			x := f.pop()
			fn(&x, f.back(0))
			return nil, nil
		})
	}
	boolean := func(y *uint256.Int, b bool) {
		if b {
			y.SetOne()
		} else {
			y.Clear()
		}
	}

	set(STOP, 0, 0, zeroTier, opStop)
	binary(ADD, veryLowTier, func(x, y *uint256.Int) { y.Add(x, y) })
	binary(MUL, lowTier, func(x, y *uint256.Int) { y.Mul(x, y) })
	binary(SUB, veryLowTier, func(x, y *uint256.Int) { y.Sub(x, y) })
	binary(DIV, lowTier, func(x, y *uint256.Int) { y.Div(x, y) })
	binary(SDIV, lowTier, func(x, y *uint256.Int) { y.SDiv(x, y) })
	binary(MOD, lowTier, func(x, y *uint256.Int) { y.Mod(x, y) })
	binary(SMOD, lowTier, func(x, y *uint256.Int) { y.SMod(x, y) })
	set(ADDMOD, 3, 1, midTier, func(f *frame) ([]byte, error) {
		x, y := f.pop(), f.pop()
		f.back(0).AddMod(&x, &y, f.back(0))
		return nil, nil
	})
	set(MULMOD, 3, 1, midTier, func(f *frame) ([]byte, error) {
		x, y := f.pop(), f.pop()
		f.back(0).MulMod(&x, &y, f.back(0))
		return nil, nil
	})
	binary(EXP, 10, func(x, y *uint256.Int) { y.Exp(x, y) })
	t[EXP].dynamic = energyExp
	binary(SIGNEXTEND, lowTier, func(x, y *uint256.Int) { y.ExtendSign(y, x) })

	binary(LT, veryLowTier, func(x, y *uint256.Int) { boolean(y, x.Lt(y)) })
	binary(GT, veryLowTier, func(x, y *uint256.Int) { boolean(y, x.Gt(y)) })
	binary(SLT, veryLowTier, func(x, y *uint256.Int) { boolean(y, x.Slt(y)) })
	binary(SGT, veryLowTier, func(x, y *uint256.Int) { boolean(y, x.Sgt(y)) })
	binary(EQ, veryLowTier, func(x, y *uint256.Int) { boolean(y, x.Eq(y)) })
	unary(ISZERO, veryLowTier, func(x *uint256.Int) { boolean(x, x.IsZero()) })
	binary(AND, veryLowTier, func(x, y *uint256.Int) { y.And(x, y) })
	binary(OR, veryLowTier, func(x, y *uint256.Int) { y.Or(x, y) })
	binary(XOR, veryLowTier, func(x, y *uint256.Int) { y.Xor(x, y) })
	unary(NOT, veryLowTier, func(x *uint256.Int) { x.Not(x) })
	binary(BYTE, veryLowTier, func(x, y *uint256.Int) { y.Byte(x) })
	binary(SHL, veryLowTier, func(x, y *uint256.Int) {
		if x.LtUint64(256) {
			y.Lsh(y, uint(x.Uint64()))
		} else {
			y.Clear()
		}
	})
	binary(SHR, veryLowTier, func(x, y *uint256.Int) {
		if x.LtUint64(256) {
			y.Rsh(y, uint(x.Uint64()))
		} else {
			y.Clear()
		}
	})
	binary(SAR, veryLowTier, func(x, y *uint256.Int) {
		n := uint(256)
		if x.LtUint64(256) {
			n = uint(x.Uint64())
		}
		y.SRsh(y, n)
	})
	unary(CLZ, lowTier, func(x *uint256.Int) { x.SetUint64(uint64(256 - x.BitLen())) })
	t[CLZ].osaka = true

	set(SHA3, 2, 1, 30, opSha3).dynamic = energySha3

	set(ADDRESS, 0, 1, baseTier, opAddress)
	set(BALANCE, 1, 1, 20, opBalance)
	set(ORIGIN, 0, 1, baseTier, opOrigin)
	set(CALLER, 0, 1, baseTier, opCaller)
	set(CALLVALUE, 0, 1, baseTier, opCallValue)
	set(CALLDATALOAD, 1, 1, veryLowTier, opCallDataLoad)
	set(CALLDATASIZE, 0, 1, baseTier, opCallDataSize)
	set(CALLDATACOPY, 3, 0, 0, opCallDataCopy).dynamic = energyCopy(0, 2)
	set(CODESIZE, 0, 1, baseTier, opCodeSize)
	set(CODECOPY, 3, 0, 0, opCodeCopy).dynamic = energyCopy(0, 2)
	set(GASPRICE, 0, 1, baseTier, opGasPrice)
	set(EXTCODESIZE, 1, 1, 20, opExtCodeSize)
	set(EXTCODECOPY, 4, 0, 20, opExtCodeCopy).dynamic = energyCopy(1, 3)
	set(RETURNDATASIZE, 0, 1, baseTier, opReturnDataSize)
	set(RETURNDATACOPY, 3, 0, 0, opReturnDataCopy).dynamic = energyCopy(0, 2)
	set(EXTCODEHASH, 1, 1, 400, opExtCodeHash)

	set(BLOCKHASH, 1, 1, extTier, opBlockHash)
	set(COINBASE, 0, 1, baseTier, opCoinbase)
	set(TIMESTAMP, 0, 1, baseTier, opTimestamp)
	set(NUMBER, 0, 1, baseTier, opNumber)
	set(DIFFICULTY, 0, 1, baseTier, opPushZero)
	set(GASLIMIT, 0, 1, baseTier, opPushZero)
	set(CHAINID, 0, 1, baseTier, opChainID)
	set(SELFBALANCE, 0, 1, lowTier, opSelfBalance)
	set(BASEFEE, 0, 1, baseTier, opBaseFee)
	set(BLOBHASH, 1, 1, veryLowTier, opBlobHash)
	set(BLOBBASEFEE, 0, 1, baseTier, opPushZero)

	set(POP, 1, 0, baseTier, opPop)
	// MLOAD/MSTORE include java's "higher CPU limit" adjustment of +1.
	set(MLOAD, 1, 1, specialTier, opMload).dynamic = energyMemory(32)
	set(MSTORE, 2, 0, specialTier, opMstore).dynamic = energyMemory(32)
	set(MSTORE8, 2, 0, specialTier, opMstore8).dynamic = energyMemory(1)
	set(SLOAD, 1, 1, 50, opSload)
	set(SSTORE, 2, 0, 0, opSstore).dynamic = energySstore
	set(JUMP, 1, 0, midTier, opJump).jumps = true
	set(JUMPI, 2, 0, highTier, opJumpi).jumps = true
	set(PC, 0, 1, baseTier, opPc)
	set(MSIZE, 0, 1, baseTier, opMsize)
	set(GAS, 0, 1, baseTier, opGas)
	set(JUMPDEST, 0, 0, specialTier, opNoop)
	set(TLOAD, 1, 1, 100, opTload)
	set(TSTORE, 2, 0, 100, opTstore)
	set(MCOPY, 3, 0, veryLowTier, opMcopy).dynamic = energyMcopy

	set(PUSH0, 0, 1, baseTier, opPushZero)
	for i := range 32 {
		set(PUSH1+i, 0, 1, veryLowTier, makePush(i+1))
	}
	for i := range 16 {
		set(DUP1+i, i+1, i+2, veryLowTier, makeDup(i))
		set(SWAP1+i, i+2, i+2, veryLowTier, makeSwap(i+1))
	}
	for i := range 5 {
		set(LOG0+i, i+2, 0, 375+375*uint64(i), makeLog(i)).dynamic = energyLog
	}

	set(CALLTOKENVALUE, 0, 1, baseTier, opCallTokenValue)
	set(CALLTOKENID, 0, 1, baseTier, opCallTokenID)
	set(TOKENBALANCE, 2, 1, 20, opTokenBalance)
	set(ISCONTRACT, 1, 1, 20, opIsContract)
	set(FREEZE, 3, 1, 20000, opFreeze).dynamic = energyFreeze
	set(UNFREEZE, 2, 1, 20000, opUnfreeze)
	set(FREEZEEXPIRETIME, 2, 1, 50, opFreezeExpireTime)
	set(VOTEWITNESS, 4, 1, 30000, opVoteWitness).dynamic = energyVoteWitness
	set(WITHDRAWREWARD, 0, 1, 20000, opWithdrawReward)
	set(FREEZEBALANCEV2, 2, 1, 10000, opFreezeBalanceV2)
	set(UNFREEZEBALANCEV2, 2, 1, 10000, opUnfreezeBalanceV2)
	set(CANCELALLUNFREEZEV2, 0, 1, 10000, opCancelAllUnfreezeV2)
	set(WITHDRAWEXPIREUNFREEZE, 0, 1, 10000, opWithdrawExpireUnfreeze)
	set(DELEGATERESOURCE, 3, 1, 10000, opDelegateResource)
	set(UNDELEGATERESOURCE, 3, 1, 10000, opUnDelegateResource)

	set(CREATE, 3, 1, 32000, opCreate).dynamic = energyCreate
	set(CREATE2, 4, 1, 32000, opCreate2).dynamic = energyCreate2
	call := func(op, pops int, exec func(*frame) ([]byte, error)) {
		o := set(op, pops, 1, 40, exec)
		o.dynamic, o.isCall = energyCall, true
	}
	call(CALL, 7, opCall)
	call(CALLCODE, 7, opCall)
	call(DELEGATECALL, 6, opCall)
	call(STATICCALL, 6, opCall)
	call(CALLTOKEN, 8, opCall)
	set(RETURN, 2, 0, 0, opReturn).dynamic = energyMemoryRange
	set(REVERT, 2, 0, 0, opRevert).dynamic = energyMemoryRange
	set(SELFDESTRUCT, 1, 0, 0, opSelfDestruct).dynamic = energySelfDestruct
	return t
}
