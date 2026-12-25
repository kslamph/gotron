package tvm

import (
	"errors"
	"math"

	"github.com/holiman/uint256"
)

const callStipend = 2300

// message is a CALL-family request after the stack has been popped.
type message struct {
	energy          uint64
	codeWord        uint256.Int
	value, tokenID  uint256.Int
	input           []byte
	outOff, outSize uint256.Int
}

func opCall(f *frame) ([]byte, error) {
	m := message{energy: f.callEnergy}
	f.pop() // requested energy, already applied by energyCall
	m.codeWord = f.pop()
	if f.op == CALL || f.op == CALLCODE || f.op == CALLTOKEN {
		m.value = f.pop()
	}
	if !m.value.IsZero() {
		if f.static && f.op != CALLCODE {
			return nil, ErrStaticWrite
		}
		m.energy += callStipend
	}
	if f.op == CALLTOKEN {
		m.tokenID = f.pop()
	}
	m.input = append([]byte(nil), f.popRange()...)
	m.outOff, m.outSize = f.pop(), f.pop()

	f.returnData = nil
	if p := f.evm.precompile(&m.codeWord); p != nil {
		return nil, f.callPrecompile(&m, p)
	}
	return nil, f.callContract(&m)
}

// reject pushes 0 and returns the forwarded energy.
func (f *frame) reject(energy uint64) {
	f.gas += energy
	f.pushBool(false)
}

// checkTokenID is java Program.checkTokenId.
func (f *frame) checkTokenID(m *message) (int64, error) {
	id, ok := signedInt64(&m.tokenID)
	if !ok || (id <= minTokenID && id != 0) || (id == 0 && f.op == CALLTOKEN) {
		f.gas += m.energy
		return 0, transferErr(ErrTokenID, "%s", m.tokenID.Dec())
	}
	return id, nil
}

// sharesContext reports whether the callee runs as the caller.
func (f *frame) sharesContext() bool { return f.op == CALLCODE || f.op == DELEGATECALL }

func (f *frame) balanceFor(tokenID int64) int64 {
	if f.op == CALLTOKEN {
		return f.evm.state.GetTokenBalance(f.address, tokenID)
	}
	return f.evm.state.GetBalance(f.address)
}

func (f *frame) move(to TronAddr, tokenID, amount int64) error {
	if f.op == CALLTOKEN {
		return f.evm.transferToken(f.address, to, tokenID, amount)
	}
	return f.evm.transfer(f.address, to, amount)
}

// fatal reports errors that abort the whole transaction.
func (f *frame) fatal(err error) bool {
	return errors.Is(err, ErrOutOfTime) || f.evm.state.Error() != nil
}

func (f *frame) writeOutput(m *message, out []byte) {
	if !m.outSize.IsZero() {
		off := m.outOff.Uint64()
		copy(f.memory[off:off+m.outSize.Uint64()], out)
	}
}

func (f *frame) callContract(m *message) error {
	if f.depth == maxDepth {
		f.reject(m.energy)
		return nil
	}
	state := f.evm.state
	codeAddr := wordAddr(&m.codeWord)
	context := codeAddr
	if f.sharesContext() {
		context = f.address
	}
	if !m.value.IsUint64() || m.value.Uint64() > math.MaxInt64 {
		f.gas += m.energy
		return transferErr(ErrValueRange, "call endowment")
	}
	endowment := int64(m.value.Uint64())
	tokenID, err := f.checkTokenID(m)
	if err != nil {
		return err
	}
	if f.balanceFor(tokenID) < endowment {
		f.reject(m.energy)
		return nil
	}

	var code []byte
	if state.Exist(codeAddr) {
		code = state.GetCode(codeAddr)
	}
	snap := state.Snapshot()
	// A CALL to oneself with value fails here: java compares the sender and
	// context arrays by reference, so only CALLCODE/DELEGATECALL skip this.
	if !f.sharesContext() && endowment > 0 {
		if !state.Exist(context) {
			state.CreateAccount(context)
		}
		if err := f.move(context, tokenID, endowment); err != nil {
			f.gas += m.energy
			return &TransferError{err}
		}
	}
	f.evm.nonce++
	if len(code) == 0 {
		f.gas += m.energy
		f.pushBool(true)
		return nil
	}

	child := &frame{
		evm: f.evm, code: code, input: m.input,
		address: context, caller: f.address,
		static: f.static || f.op == STATICCALL,
		depth:  f.depth + 1,
		gas:    m.energy,
	}
	switch f.op {
	case DELEGATECALL:
		child.caller, child.value = f.caller, f.value
	case CALLTOKEN:
		child.tokenValue, child.tokenID = m.value, m.tokenID
	default:
		child.value = m.value
	}

	ret, err := child.run()
	if err != nil {
		if f.fatal(err) {
			return err
		}
		state.RevertToSnapshot(snap)
		f.pushBool(false)
		if !errors.Is(err, ErrRevert) {
			// The forwarded energy is forfeited, TransferError included.
			return nil
		}
	} else {
		f.pushBool(true)
	}
	f.writeOutput(m, ret)
	f.returnData = ret
	f.gas += child.gas
	return nil
}

func (f *frame) callPrecompile(m *message, p *precompile) error {
	if f.depth == maxDepth {
		f.reject(m.energy)
		return nil
	}
	state := f.evm.state
	snap := state.Snapshot()
	context := f.address
	if !f.sharesContext() {
		context = wordAddr(&m.codeWord)
	}
	if !m.value.IsUint64() || m.value.Uint64() > math.MaxInt64 {
		return ErrValueRange
	}
	endowment := int64(m.value.Uint64())
	tokenID, err := f.checkTokenID(m)
	if err != nil {
		return err
	}
	if f.balanceFor(tokenID) < endowment {
		f.reject(m.energy)
		return nil
	}
	// Unlike callContract, a missing recipient account is not created.
	if !f.sharesContext() && endowment > 0 {
		if err := f.move(context, tokenID, endowment); err != nil {
			return err
		}
	}

	cost := p.energy(f.evm, m.input)
	if cost > m.energy {
		state.RevertToSnapshot(snap)
		f.pushBool(false)
		return nil
	}
	caller := f.address
	if f.op == DELEGATECALL {
		caller = f.caller
	}
	out, ok, err := p.run(f.evm, caller, m.input)
	if err != nil {
		return err
	}
	if ok {
		f.gas += m.energy - cost
		f.pushBool(true)
		f.returnData = out
	} else {
		state.RevertToSnapshot(snap)
		f.pushBool(false)
	}
	if !f.evm.cfg.SelfDestructRestriction {
		// Pre-restriction java writes the whole output, ignoring outSize.
		if len(out) > 0 {
			end, err := memNeeded(&m.outOff, uint256.NewInt(uint64(len(out))))
			if err != nil {
				return err
			}
			if end > uint64(len(f.memory)) {
				f.memory = append(f.memory, make([]byte, wordCount(end)*32-uint64(len(f.memory)))...)
			}
			copy(f.memory[end-uint64(len(out)):], out)
		}
		return nil
	}
	f.writeOutput(m, out)
	return nil
}

func opCreate(f *frame) ([]byte, error) {
	if f.static {
		return nil, ErrStaticWrite
	}
	value, off, size := f.pop(), f.pop(), f.pop()
	f.returnData = nil
	if f.depth == maxDepth {
		f.pushBool(false)
		return nil, nil
	}
	code := f.slice(&off, &size)
	return nil, f.create(&value, code, CreateAddress(f.evm.tx.TxID, f.evm.nonce), false)
}

func opCreate2(f *frame) ([]byte, error) {
	if f.static {
		return nil, ErrStaticWrite
	}
	value, off, size, salt := f.pop(), f.pop(), f.pop(), f.pop()
	if f.evm.cfg.Osaka {
		f.returnData = nil
	}
	if f.depth == maxDepth {
		if !f.evm.cfg.Osaka && !f.evm.cfg.CompatibleEVM {
			return nil, ErrOutOfTime
		}
		f.pushBool(false)
		return nil, nil
	}
	code := f.slice(&off, &size)
	return nil, f.create(&value, code, Create2Address(f.address, Hash(salt.Bytes32()), code), true)
}

// slice copies a memory window that an energy function already expanded.
func (f *frame) slice(off, size *uint256.Int) []byte {
	if size.IsZero() {
		return nil
	}
	o := off.Uint64()
	return append([]byte(nil), f.memory[o:o+size.Uint64()]...)
}

func (f *frame) create(value *uint256.Int, code []byte, addr TronAddr, isCreate2 bool) error {
	state := f.evm.state
	if !value.IsUint64() || value.Uint64() > math.MaxInt64 {
		return ErrValueRange
	}
	endowment := int64(value.Uint64())
	if state.GetBalance(f.address) < endowment {
		f.pushBool(false)
		return nil
	}
	taken := state.Exist(addr) && state.IsContract(addr)

	snap := state.Snapshot()
	if !taken {
		meta := ContractMeta{Origin: f.address}
		if isCreate2 {
			id := f.evm.tx.TxID
			meta.TrxHash = &id
		}
		if f.evm.cfg.CompatibleEVM {
			meta.Version = state.ContractVersion(f.address)
		}
		state.CreateContract(addr, meta)
	}
	if endowment > 0 {
		if err := f.evm.transfer(f.address, addr, endowment); err != nil {
			return err
		}
	}
	energy := f.gas
	if f.evm.cfg.CompatibleEVM && state.ContractVersion(f.address) == 1 {
		energy -= energy / 64
	}
	f.gas -= energy
	f.evm.nonce++

	child := &frame{
		evm: f.evm, code: code,
		address: addr, caller: f.address, value: *value,
		depth: f.depth + 1, gas: energy,
	}
	var ret []byte
	err := ErrAddressTaken
	if !taken {
		ret, err = child.run()
		if err == nil {
			err = child.saveCode(ret)
		}
	}
	if err != nil {
		if f.fatal(err) {
			return err
		}
		state.RevertToSnapshot(snap)
		f.pushBool(false)
		if errors.Is(err, ErrRevert) {
			f.returnData = ret
			f.gas += child.gas
		}
		return nil
	}
	f.push(fullAddrWord(addr))
	f.gas += child.gas
	return nil
}
