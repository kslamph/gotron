package tvm

import (
	"math"

	"github.com/holiman/uint256"
)

func opStop(f *frame) ([]byte, error) { f.stopped = true; return nil, nil }

func opNoop(*frame) ([]byte, error) { return nil, nil }

func opReturn(f *frame) ([]byte, error) {
	f.stopped = true
	return append([]byte(nil), f.popRange()...), nil
}

func opRevert(f *frame) ([]byte, error) {
	return append([]byte(nil), f.popRange()...), ErrRevert
}

func opSha3(f *frame) ([]byte, error) {
	h := Keccak256(f.popRange())
	var w uint256.Int
	w.SetBytes(h[:])
	f.push(w)
	return nil, nil
}

func opAddress(f *frame) ([]byte, error) { f.push(addrWord(f.address)); return nil, nil }
func opCaller(f *frame) ([]byte, error)  { f.push(addrWord(f.caller)); return nil, nil }
func opOrigin(f *frame) ([]byte, error)  { f.push(addrWord(f.evm.origin)); return nil, nil }

func opBalance(f *frame) ([]byte, error) {
	f.pushInt(f.evm.state.GetBalance(f.popAddr()))
	return nil, nil
}

func opSelfBalance(f *frame) ([]byte, error) {
	f.pushInt(f.evm.state.GetBalance(f.address))
	return nil, nil
}

func opCallValue(f *frame) ([]byte, error) { f.push(f.value); return nil, nil }

// copyPadded fills dst from src[off:], zero-filling past the end.
func copyPadded(dst, src []byte, off *uint256.Int) {
	clear(dst)
	if off.IsUint64() && off.Uint64() < uint64(len(src)) {
		copy(dst, src[off.Uint64():])
	}
}

// copyToMemory implements the (memOffset, dataOffset, length) copy opcodes.
func (f *frame) copyToMemory(src []byte) {
	mem, off, size := f.pop(), f.pop(), f.pop()
	if size.IsZero() {
		return
	}
	m := mem.Uint64()
	copyPadded(f.memory[m:m+size.Uint64()], src, &off)
}

func opCallDataLoad(f *frame) ([]byte, error) {
	var word [32]byte
	copyPadded(word[:], f.input, f.back(0))
	f.back(0).SetBytes(word[:])
	return nil, nil
}

func opCallDataSize(f *frame) ([]byte, error) { f.pushUint(uint64(len(f.input))); return nil, nil }
func opCallDataCopy(f *frame) ([]byte, error) { f.copyToMemory(f.input); return nil, nil }
func opCodeSize(f *frame) ([]byte, error)     { f.pushUint(uint64(len(f.code))); return nil, nil }
func opCodeCopy(f *frame) ([]byte, error)     { f.copyToMemory(f.code); return nil, nil }

func opGasPrice(f *frame) ([]byte, error) {
	var price int64
	if f.evm.cfg.CompatibleEVM && f.evm.state.ContractVersion(f.address) == 1 {
		price = f.evm.chain.EnergyFee()
	}
	f.pushInt(price)
	return nil, nil
}

func opExtCodeSize(f *frame) ([]byte, error) {
	f.pushUint(uint64(len(f.evm.state.GetCode(f.popAddr()))))
	return nil, nil
}

func opExtCodeCopy(f *frame) ([]byte, error) {
	f.copyToMemory(f.evm.state.GetCode(f.popAddr()))
	return nil, nil
}

func opExtCodeHash(f *frame) ([]byte, error) {
	addr := f.popAddr()
	var w uint256.Int
	if f.evm.state.Exist(addr) {
		h := Keccak256()
		if f.evm.state.IsContract(addr) {
			h = f.evm.state.GetCodeHash(addr)
		}
		w.SetBytes(h[:])
	}
	f.push(w)
	return nil, nil
}

func opReturnDataSize(f *frame) ([]byte, error) {
	f.pushUint(uint64(len(f.returnData)))
	return nil, nil
}

func opReturnDataCopy(f *frame) ([]byte, error) {
	off, size := f.back(1), f.back(2)
	n := uint64(len(f.returnData))
	if !off.IsUint64() || !size.IsUint64() || off.Uint64() > n || size.Uint64() > n-off.Uint64() {
		return nil, ErrReturnData
	}
	f.copyToMemory(f.returnData)
	return nil, nil
}

func opBlockHash(f *frame) ([]byte, error) {
	arg := f.pop()
	n := uint64(math.MaxInt32)
	if arg.LtUint64(math.MaxInt32) {
		n = arg.Uint64()
	}
	var w uint256.Int
	if cur := f.evm.chain.BlockNumber(); n < cur && n >= max(cur, 256)-256 {
		h := f.evm.chain.BlockHash(n)
		w.SetBytes(h[:])
	}
	f.push(w)
	return nil, nil
}

func opCoinbase(f *frame) ([]byte, error) {
	f.push(fullAddrWord(f.evm.chain.Coinbase()))
	return nil, nil
}

func opTimestamp(f *frame) ([]byte, error) {
	f.pushInt(f.evm.chain.BlockTimestamp() / 1000)
	return nil, nil
}

func opNumber(f *frame) ([]byte, error)   { f.pushUint(f.evm.chain.BlockNumber()); return nil, nil }
func opChainID(f *frame) ([]byte, error)  { f.pushUint(f.evm.chain.ChainID()); return nil, nil }
func opBaseFee(f *frame) ([]byte, error)  { f.pushInt(f.evm.chain.EnergyFee()); return nil, nil }
func opPushZero(f *frame) ([]byte, error) { f.pushUint(0); return nil, nil }
func opBlobHash(f *frame) ([]byte, error) { f.back(0).Clear(); return nil, nil }
func opPop(f *frame) ([]byte, error)      { f.pop(); return nil, nil }

func opMload(f *frame) ([]byte, error) {
	off := f.back(0).Uint64()
	f.back(0).SetBytes(f.memory[off : off+32])
	return nil, nil
}

func opMstore(f *frame) ([]byte, error) {
	off, v := f.pop(), f.pop()
	b := v.Bytes32()
	copy(f.memory[off.Uint64():], b[:])
	return nil, nil
}

func opMstore8(f *frame) ([]byte, error) {
	off, v := f.pop(), f.pop()
	f.memory[off.Uint64()] = byte(v[0])
	return nil, nil
}

func opMcopy(f *frame) ([]byte, error) {
	dst, src, size := f.pop(), f.pop(), f.pop()
	if !size.IsZero() {
		n := size.Uint64()
		copy(f.memory[dst.Uint64():dst.Uint64()+n], f.memory[src.Uint64():src.Uint64()+n])
	}
	return nil, nil
}

func opSload(f *frame) ([]byte, error) {
	v, _ := f.evm.state.GetState(f.address, Hash(f.back(0).Bytes32()))
	f.back(0).SetBytes(v[:])
	return nil, nil
}

func opSstore(f *frame) ([]byte, error) {
	k, v := f.pop(), f.pop()
	f.evm.state.SetState(f.address, Hash(k.Bytes32()), Hash(v.Bytes32()))
	return nil, nil
}

func opTload(f *frame) ([]byte, error) {
	v := f.evm.state.GetTransientState(f.address, Hash(f.back(0).Bytes32()))
	f.back(0).SetBytes(v[:])
	return nil, nil
}

func opTstore(f *frame) ([]byte, error) {
	if f.static {
		return nil, ErrStaticWrite
	}
	k, v := f.pop(), f.pop()
	f.evm.state.SetTransientState(f.address, Hash(k.Bytes32()), Hash(v.Bytes32()))
	return nil, nil
}

func (f *frame) jump(dest *uint256.Int) error {
	if !f.validJump(dest) {
		return ErrInvalidJump
	}
	f.pc = dest.Uint64()
	return nil
}

func opJump(f *frame) ([]byte, error) {
	dest := f.pop()
	return nil, f.jump(&dest)
}

func opJumpi(f *frame) ([]byte, error) {
	dest, cond := f.pop(), f.pop()
	if cond.IsZero() {
		f.pc++
		return nil, nil
	}
	return nil, f.jump(&dest)
}

func opPc(f *frame) ([]byte, error)    { f.pushUint(f.pc); return nil, nil }
func opMsize(f *frame) ([]byte, error) { f.pushUint(uint64(len(f.memory))); return nil, nil }
func opGas(f *frame) ([]byte, error)   { f.pushUint(f.gas); return nil, nil }

func makePush(n int) func(*frame) ([]byte, error) {
	return func(f *frame) ([]byte, error) {
		var buf [32]byte
		start := f.pc + 1
		if start < uint64(len(f.code)) {
			copy(buf[32-n:], f.code[start:])
		}
		var w uint256.Int
		w.SetBytes(buf[32-n:])
		f.push(w)
		f.pc += uint64(n)
		return nil, nil
	}
}

func makeDup(i int) func(*frame) ([]byte, error) {
	return func(f *frame) ([]byte, error) {
		f.push(*f.back(i))
		return nil, nil
	}
}

func makeSwap(i int) func(*frame) ([]byte, error) {
	return func(f *frame) ([]byte, error) {
		a, b := f.back(0), f.back(i)
		*a, *b = *b, *a
		return nil, nil
	}
}

func makeLog(topics int) func(*frame) ([]byte, error) {
	return func(f *frame) ([]byte, error) {
		if f.static {
			return nil, ErrStaticWrite
		}
		log := Log{Address: f.address, Data: append([]byte(nil), f.popRange()...)}
		for range topics {
			v := f.pop()
			log.Topics = append(log.Topics, Hash(v.Bytes32()))
		}
		f.evm.state.AddLog(log)
		return nil, nil
	}
}
