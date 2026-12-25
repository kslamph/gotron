package tvm

import (
	"errors"

	"github.com/holiman/uint256"
)

const (
	stackLimit = 1024
	// memoryLimit is java EnergyCost.MEM_LIMIT.
	memoryLimit = 3 << 20
	// factorDecimal is the fixed-point base of dynamic energy factors.
	factorDecimal = 10_000
)

// frame is one call or create context (java Program).
type frame struct {
	evm   *EVM
	code  []byte
	input []byte

	address TronAddr // storage/balance context
	caller  TronAddr
	value   uint256.Int
	// tokenValue and tokenID back CALLTOKENVALUE and CALLTOKENID.
	tokenValue uint256.Int
	tokenID    uint256.Int
	static     bool
	depth      int

	pc         uint64
	op         byte
	gas        uint64 // energy left
	stack      []uint256.Int
	memory     []byte
	returnData []byte
	jumpdests  []bool

	stopped bool

	// Set by the CALL-family energy functions for the matching action.
	callEnergy  uint64
	callPenalty uint64
	factor      int64
}

func (f *frame) push(v uint256.Int) { f.stack = append(f.stack, v) }

func (f *frame) pushUint(v uint64) { f.push(*uint256.NewInt(v)) }

func (f *frame) pushInt(v int64) { f.push(*int64Word(v)) }

func (f *frame) pushBool(b bool) {
	var v uint256.Int
	if b {
		v.SetOne()
	}
	f.push(v)
}

func (f *frame) pop() uint256.Int {
	v := f.stack[len(f.stack)-1]
	f.stack = f.stack[:len(f.stack)-1]
	return v
}

// back returns the n-th word from the top, 0 being the top.
func (f *frame) back(n int) *uint256.Int { return &f.stack[len(f.stack)-1-n] }

func (f *frame) popAddr() TronAddr {
	v := f.pop()
	return wordAddr(&v)
}

// popInt pops an offset or length that an energy function already bounded.
func (f *frame) popInt() uint64 {
	v := f.pop()
	return v.Uint64()
}

// popRange pops offset and size and returns that memory window.
func (f *frame) popRange() []byte {
	off, size := f.pop(), f.pop()
	if size.IsZero() {
		return nil
	}
	o := off.Uint64()
	return f.memory[o : o+size.Uint64()]
}

// run executes the frame. The returned data is the RETURN or REVERT payload.
// The caller owns state rollback and applies keepsEnergy.
func (f *frame) run() ([]byte, error) {
	if len(f.code) == 0 {
		return nil, nil
	}
	dynamic := f.evm.cfg.DynamicEnergy
	f.factor = factorDecimal
	if dynamic {
		f.factor = f.evm.state.EnergyFactor(f.address)
	}
	f.stack = make([]uint256.Int, 0, 32)

	var usage uint64
	var ret []byte
	for !f.stopped && f.pc < uint64(len(f.code)) {
		f.op = f.code[f.pc]
		op := &jumpTable[f.op]
		if op.execute == nil || (op.osaka && !f.evm.cfg.Osaka) {
			return nil, ErrInvalidOpcode
		}
		if len(f.stack) < op.pops {
			return nil, ErrStackUnderflow
		}
		if len(f.stack)-op.pops+op.pushes > stackLimit {
			return nil, ErrStackOverflow
		}

		cost := op.energy
		var memSize uint64
		// Only the CALL family sets these; they must not leak to later ops.
		f.callEnergy, f.callPenalty = 0, 0
		if op.dynamic != nil {
			extra, size, err := op.dynamic(f)
			if err != nil {
				return nil, err
			}
			cost, memSize = cost+extra, size
		}

		if dynamic {
			// Forwarded call energy and its penalty are not this contract's usage.
			usage += cost - f.callEnergy - f.callPenalty
			penalty := f.callPenalty
			if f.factor > factorDecimal && !op.isCall {
				if p := cost * uint64(f.factor) / factorDecimal; p > cost {
					penalty = p - cost
					cost = p
				}
			}
			if cost > f.gas {
				return nil, ErrOutOfEnergy
			}
			f.evm.penalty += penalty
		}
		if cost > f.gas {
			return nil, ErrOutOfEnergy
		}
		f.gas -= cost
		if memSize > uint64(len(f.memory)) {
			f.memory = append(f.memory, make([]byte, (memSize+31)/32*32-uint64(len(f.memory)))...)
		}

		out, err := op.execute(f)
		if err != nil {
			if errors.Is(err, ErrRevert) {
				ret = out
				f.addUsage(dynamic, usage)
			}
			return ret, err
		}
		if out != nil {
			ret = out
		}
		if !op.jumps {
			f.pc++
		}
		if serr := f.evm.state.Error(); serr != nil {
			return nil, serr
		}
	}
	f.addUsage(dynamic, usage)
	return ret, nil
}

func (f *frame) addUsage(dynamic bool, usage uint64) {
	if dynamic {
		f.evm.state.AddEnergyUsage(f.address, int64(usage))
	}
}

// saveCode charges the code deposit and stores a constructor's return value.
func (f *frame) saveCode(code []byte) error {
	if len(code) > 0 && code[0] == 0xef {
		return ErrInvalidCode
	}
	cost := uint64(len(code)) * createDataEnergy
	if cost > f.gas {
		return ErrOutOfEnergy
	}
	f.gas -= cost
	f.evm.state.SetCode(f.address, code)
	return nil
}

func (f *frame) validJump(dest *uint256.Int) bool {
	if !dest.IsUint64() || dest.Uint64() >= uint64(len(f.code)) {
		return false
	}
	if f.jumpdests == nil {
		f.jumpdests = make([]bool, len(f.code))
		for i := 0; i < len(f.code); i++ {
			switch op := f.code[i]; {
			case op == JUMPDEST:
				f.jumpdests[i] = true
			case op >= PUSH1 && op <= PUSH32:
				i += int(op-PUSH1) + 1
			}
		}
	}
	return f.jumpdests[dest.Uint64()]
}
