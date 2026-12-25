package tvm

import "github.com/holiman/uint256"

// memNeeded returns the memory size required to touch [off, off+size).
func memNeeded(off, size *uint256.Int) (uint64, error) {
	if size.IsZero() {
		return 0, nil
	}
	if !off.IsUint64() || !size.IsUint64() || off.Uint64() > memoryLimit ||
		size.Uint64() > memoryLimit || off.Uint64()+size.Uint64() > memoryLimit {
		return 0, ErrMemoryOverflow
	}
	return off.Uint64() + size.Uint64(), nil
}

// expansion is the energy to grow memory from its current size to size.
func (f *frame) expansion(size uint64) uint64 {
	words, old := (size+31)/32, uint64(len(f.memory))/32
	if words <= old {
		return 0
	}
	return 3*words + words*words/512 - (3*old + old*old/512)
}

func wordCount(n uint64) uint64 { return (n + 31) / 32 }

// memEnergy charges expansion for one [off, off+size) window.
func (f *frame) memEnergy(off, size *uint256.Int) (uint64, uint64, error) {
	n, err := memNeeded(off, size)
	if err != nil {
		return 0, 0, err
	}
	return f.expansion(n), n, nil
}

func energyMemory(width uint64) func(*frame) (uint64, uint64, error) {
	return func(f *frame) (uint64, uint64, error) {
		return f.memEnergy(f.back(0), uint256.NewInt(width))
	}
}

// energyMemoryRange serves opcodes with (offset, size) on top.
func energyMemoryRange(f *frame) (uint64, uint64, error) {
	return f.memEnergy(f.back(0), f.back(1))
}

// energyCopy serves the *COPY opcodes; the arguments are stack positions.
func energyCopy(off, size int) func(*frame) (uint64, uint64, error) {
	return func(f *frame) (uint64, uint64, error) {
		e, n, err := f.memEnergy(f.back(off), f.back(size))
		if err != nil {
			return 0, 0, err
		}
		return e + 3*wordCount(f.back(size).Uint64()), n, nil
	}
}

func energyMcopy(f *frame) (uint64, uint64, error) {
	far := f.back(0)
	if f.back(1).Gt(far) {
		far = f.back(1)
	}
	e, n, err := f.memEnergy(far, f.back(2))
	if err != nil {
		return 0, 0, err
	}
	return e + 3*wordCount(f.back(2).Uint64()), n, nil
}

func energyExp(f *frame) (uint64, uint64, error) {
	return 10 * uint64(f.back(1).ByteLen()), 0, nil
}

func energySha3(f *frame) (uint64, uint64, error) {
	e, n, err := f.memEnergy(f.back(0), f.back(1))
	if err != nil {
		return 0, 0, err
	}
	return e + 6*wordCount(f.back(1).Uint64()), n, nil
}

func energySstore(f *frame) (uint64, uint64, error) {
	if f.static {
		return 0, 0, ErrStaticWrite
	}
	_, exists := f.evm.state.GetState(f.address, Hash(f.back(0).Bytes32()))
	zero := f.back(1).IsZero()
	switch {
	case !exists && !zero:
		return 20000, 0, nil
	default:
		// Both the clear (old row, zero value) and reset cases cost 5000.
		return 5000, 0, nil
	}
}

func energyLog(f *frame) (uint64, uint64, error) {
	size := f.back(1)
	if !size.IsUint64() || size.Uint64() > f.gas/8 {
		return 0, 0, ErrOutOfEnergy
	}
	e, n, err := f.memEnergy(f.back(0), size)
	return e + 8*size.Uint64(), n, err
}

// newAccountEnergy is charged when an operation would create an account.
const newAccountEnergy = 25000

func (f *frame) dead(w *uint256.Int) bool { return !f.evm.state.Exist(wordAddr(w)) }

func energySelfDestruct(f *frame) (uint64, uint64, error) {
	var e uint64
	if f.evm.cfg.SelfDestructRestriction {
		e = 5000
	}
	if f.dead(f.back(0)) {
		e += newAccountEnergy
	}
	return e, 0, nil
}

func energyFreeze(f *frame) (uint64, uint64, error) {
	if f.dead(f.back(2)) {
		return newAccountEnergy, 0, nil
	}
	return 0, 0, nil
}

func energyVoteWitness(f *frame) (uint64, uint64, error) {
	// Stack: amountLen, amountOff, witnessLen, witnessOff.
	var size uint64
	for _, i := range []int{0, 2} {
		n := f.back(i)
		if !n.IsUint64() || n.Uint64() > memoryLimit/32 {
			return 0, 0, ErrMemoryOverflow
		}
		m, err := memNeeded(f.back(i+1), uint256.NewInt(n.Uint64()*32+32))
		if err != nil {
			return 0, 0, err
		}
		size = max(size, m)
	}
	return f.expansion(size), size, nil
}

func energyCreate(f *frame) (uint64, uint64, error) {
	return f.memEnergy(f.back(1), f.back(2))
}

func energyCreate2(f *frame) (uint64, uint64, error) {
	e, n, err := f.memEnergy(f.back(1), f.back(2))
	if err != nil {
		return 0, 0, err
	}
	return e + 6*wordCount(f.back(2).Uint64()), n, nil
}

// energyCall prices the CALL family and reserves the forwarded energy.
func energyCall(f *frame) (uint64, uint64, error) {
	cost := uint64(0)
	// Position of inOffset; value-bearing calls have it one or two further down.
	in := 2
	switch f.op {
	case CALL, CALLTOKEN, CALLCODE:
		in = 3
		if f.op == CALLTOKEN {
			in = 4
		}
		if !f.back(2).IsZero() {
			cost += 9000
			if f.op != CALLCODE && f.dead(f.back(1)) {
				cost += newAccountEnergy
			}
		}
	}
	inSize, err := memNeeded(f.back(in), f.back(in+1))
	if err != nil {
		return 0, 0, err
	}
	outSize, err := memNeeded(f.back(in+2), f.back(in+3))
	if err != nil {
		return 0, 0, err
	}
	size := max(inSize, outSize)
	cost += f.expansion(size)

	// The base energy (40) is added by the interpreter but must be penalised
	// and reserved here with the rest.
	base := jumpTable[f.op].energy
	total := base + cost
	if f.evm.cfg.DynamicEnergy && f.factor > factorDecimal {
		if p := total * uint64(f.factor) / factorDecimal; p > total {
			f.callPenalty = p - total
			total = p
		}
	}
	if total > f.gas {
		return 0, 0, ErrOutOfEnergy
	}
	available := f.gas - total
	if f.evm.cfg.CompatibleEVM && f.evm.state.ContractVersion(f.address) == 1 {
		available -= available / 64
	}
	f.callEnergy = available
	if req := f.back(0); req.LtUint64(available) {
		f.callEnergy = req.Uint64()
	}
	return total - base + f.callEnergy, size, nil
}
