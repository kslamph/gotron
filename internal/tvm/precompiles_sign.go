package tvm

import "encoding/binary"

const (
	energyPerSign = 1500
	sigLength     = 65
	maxBatchSigns = 16
	maxMultiSigns = 5
)

// signEnergy is java (words - 5) / itemWords * 1500.
func signEnergy(itemWords int) func(*EVM, []byte) uint64 {
	return func(_ *EVM, in []byte) uint64 {
		return uint64(max(0, (len(in)/32-5)/itemWords)) * energyPerSign
	}
}

// validABI is java isValidAbiEncoding, applied under Osaka.
func validABI(in []byte, itemWords int) bool {
	tail := len(in) - 5*32
	return len(in)%32 == 0 && tail > 0 && tail%(itemWords*32) == 0
}

// abiWords reads calldata as words, reporting out-of-range access through ok
// where java would throw.
type abiWords struct {
	data []byte
	ok   bool
}

func (a *abiWords) word(i int) []byte {
	if i < 0 || i >= len(a.data)/32 {
		a.ok = false
		return make([]byte, 32)
	}
	return a.data[i*32 : i*32+32]
}

func (a *abiWords) int(i int) int { return intSafe(a.word(i)) }

// count reads an array length, rejecting lengths the input cannot hold.
func (a *abiWords) count(i int) int {
	n := a.int(i)
	if n > len(a.data)/32 {
		a.ok = false
		return 0
	}
	return n
}

// signatures decodes a bytes[] at word offset off. Under the selfdestruct
// restriction every element is read as 65 bytes, ignoring its length word.
func (a *abiWords) signatures(off int, fixedLen bool) [][]byte {
	if off > len(a.data)/32-1 {
		return nil
	}
	sigs := make([][]byte, a.count(off))
	for i := range sigs {
		rel := a.int(off+i+1) / 32
		n := sigLength
		if !fixedLen {
			n = min(a.int(off+rel+1), len(a.data))
		}
		start := (rel + off + 2) * 32
		if start > len(a.data) {
			a.ok = false
			return nil
		}
		if end := start + n; end <= len(a.data) {
			// Sub-slice: copying would let many large elements cost
			// quadratic memory.
			sigs[i] = a.data[start:end]
		} else {
			sigs[i] = padded(a.data, uint64(start), uint64(n))
		}
	}
	return sigs
}

// recoverSig is java recoverAddrBySign.
func recoverSig(sig, hash []byte) (TronAddr, bool) {
	if len(sig) < sigLength {
		return TronAddr{}, false
	}
	v := sig[64]
	if v < 27 {
		v += 27
	}
	return recoverAddr(hash, sig[:32], sig[32:64], v)
}

var falseWord = make([]byte, 32)

func word32(v uint64) []byte {
	out := make([]byte, 32)
	binary.BigEndian.PutUint64(out[24:], v)
	return out
}

func boolWord(b bool) []byte {
	if b {
		return word32(1)
	}
	return word32(0)
}

// batchValidateSign is precompile 0x09:
// (bytes32 hash, bytes[] signatures, bytes32[] addresses) -> bytes32 where
// byte i is 1 if signature i recovers address i. Malformed input yields zero.
func batchValidateSign(evm *EVM, _ TronAddr, in []byte) ([]byte, bool, error) {
	if evm.cfg.Osaka && !validABI(in, 6) {
		return nil, false, nil
	}
	a := &abiWords{data: in, ok: true}
	hash := a.word(0)
	sigOff, addrOff := a.int(1)/32, a.int(2)/32
	restricted := evm.cfg.SelfDestructRestriction
	if restricted && (a.int(sigOff) > maxBatchSigns || a.int(addrOff) > maxBatchSigns) {
		return falseWord, true, nil
	}
	sigs := a.signatures(sigOff, restricted)
	addrs := make([][]byte, a.count(addrOff))
	for i := range addrs {
		addrs[i] = a.word(addrOff + i + 1)
	}
	if !a.ok || len(sigs) == 0 || len(sigs) > maxBatchSigns || len(sigs) != len(addrs) {
		return word32(0), true, nil
	}
	out := make([]byte, 32)
	for i, sig := range sigs {
		if got, ok := recoverSig(sig, hash); ok && got.EVM() == EVMAddr(addrs[i][12:]) {
			out[i] = 1
		}
	}
	return out, true, nil
}

// validateMultiSign is precompile 0x0a:
// (address account, uint256 permissionId, bytes32 data, bytes[] signatures)
// -> bool. The signed hash is sha256(address21 || int32(permissionId) || data).
func validateMultiSign(evm *EVM, _ TronAddr, in []byte) ([]byte, bool, error) {
	if evm.cfg.Osaka && !validABI(in, 5) {
		return nil, false, nil
	}
	a := &abiWords{data: in, ok: true}
	addr := EVMAddr(a.word(0)[12:]).Tron()
	id := int32(a.int(1))
	data, sigOff := a.word(2), a.int(3)/32
	restricted := evm.cfg.SelfDestructRestriction
	if restricted {
		if n := a.int(sigOff); a.ok && n > maxMultiSigns {
			return word32(0), true, nil
		}
	}
	sigs := a.signatures(sigOff, restricted)
	if !a.ok {
		return nil, false, ErrPrecompile
	}
	if len(sigs) == 0 || len(sigs) > maxMultiSigns {
		return word32(0), true, nil
	}
	perm, found := evm.state.GetPermission(addr, id)
	if !found {
		return word32(0), true, nil
	}
	msg := append(binary.BigEndian.AppendUint32(append([]byte{}, addr[:]...), uint32(id)), data...)
	hash := sha256Sum(msg)

	var total int64
	seen := map[TronAddr]map[string]bool{}
	for _, sig := range sigs {
		signer, ok := recoverSig(sig, hash[:])
		if !ok {
			return word32(0), true, nil
		}
		if prior := seen[signer]; prior != nil {
			if prior[string(sig)] {
				continue
			}
			// A second, different signature by one key is a java CPU timeout.
			return nil, false, ErrOutOfTime
		}
		var weight int64
		for _, k := range perm.Keys {
			if k.Address == signer {
				weight = k.Weight
				break
			}
		}
		if weight == 0 {
			return word32(0), true, nil
		}
		total += weight
		seen[signer] = map[string]bool{string(sig): true}
	}
	return boolWord(total >= perm.Threshold), true, nil
}
