package tvm

import "math"

// args splits calldata into n words, or returns false on any other length.
func args(in []byte, n int) ([]word, bool) {
	if len(in) != n*32 {
		return make([]word, n), false
	}
	w := make([]word, n)
	for i := range w {
		w[i].SetBytes(in[i*32 : i*32+32])
	}
	return w, true
}

// longSafe is java DataWord.longValueSafe.
func longSafe(w word) int64 {
	if w.LtUint64(math.MaxInt64) {
		return int64(w.Uint64())
	}
	return math.MaxInt64
}

func words(v ...int64) []byte {
	var out []byte
	for _, x := range v {
		out = append(out, word32(uint64(x))...)
	}
	return out
}

// query builds a state-query precompile: arity input words in, result words
// out, and results zero words if the length is wrong.
func query(cost uint64, arity, results int, fn func(evm *EVM, w []word) []int64) *precompile {
	return &precompile{fixed(cost), func(evm *EVM, _ TronAddr, in []byte) ([]byte, bool, error) {
		w, ok := args(in, arity)
		if !ok {
			return make([]byte, results*32), true, nil
		}
		return words(fn(evm, w)...), true, nil
	}}
}

func one(v int64) []int64 { return []int64{v} }

// resourceQuery is a (address, type) -> value query.
func resourceQuery(fn func(StateDB, TronAddr, int64) int64) *precompile {
	return query(50, 2, 1, func(evm *EVM, w []word) []int64 {
		return one(fn(evm.state, wordAddr(&w[0]), longSafe(w[1])))
	})
}

func zk(cost uint64, method func(ZkSnarkVerifier, []byte) ([]byte, bool)) *precompile {
	return &precompile{fixed(cost), func(evm *EVM, _ TronAddr, in []byte) ([]byte, bool, error) {
		if evm.cfg.ZkSnark == nil {
			return nil, false, nil
		}
		out, ok := method(evm.cfg.ZkSnark, in)
		return out, ok, nil
	}}
}

func init() {
	for addr, p := range map[uint64]*precompile{
		0x1000001: zk(150000, ZkSnarkVerifier.VerifyMintProof),
		0x1000002: zk(200000, ZkSnarkVerifier.VerifyTransferProof),
		0x1000003: zk(150000, ZkSnarkVerifier.VerifyBurnProof),
		0x1000004: zk(500, ZkSnarkVerifier.MerkleHash),

		// RewardBalance ignores its input and reports the caller's reward.
		0x1000005: {fixed(500), func(evm *EVM, caller TronAddr, _ []byte) ([]byte, bool, error) {
			return words(evm.state.RewardBalance(caller)), true, nil
		}},
		0x1000006: query(20, 1, 1, func(evm *EVM, w []word) []int64 {
			if evm.state.IsSRCandidate(wordAddr(&w[0])) {
				return one(1)
			}
			return one(0)
		}),
		0x1000007: query(500, 2, 1, func(evm *EVM, w []word) []int64 {
			return one(evm.state.VoteCount(wordAddr(&w[0]), wordAddr(&w[1])))
		}),
		0x1000008: query(20, 1, 1, func(evm *EVM, w []word) []int64 {
			return one(evm.state.UsedVoteCount(wordAddr(&w[0])))
		}),
		0x1000009: query(20, 1, 1, func(evm *EVM, w []word) []int64 {
			return one(evm.state.ReceivedVoteCount(wordAddr(&w[0])))
		}),
		0x100000a: query(20, 1, 1, func(evm *EVM, w []word) []int64 {
			return one(evm.state.TotalVoteCount(wordAddr(&w[0])))
		}),
		0x100000b: query(50, 1, 1, func(evm *EVM, w []word) []int64 {
			return one(evm.chain.ChainParameter(longSafe(w[0])))
		}),
		0x100000c: query(50, 1, 1, func(evm *EVM, w []word) []int64 {
			return one(evm.state.AvailableUnfreezeV2Size(wordAddr(&w[0])))
		}),
		0x100000d: resourceQuery(StateDB.UnfreezableBalanceV2),
		0x100000e: query(50, 2, 1, func(evm *EVM, w []word) []int64 {
			// The argument is in seconds, the state in milliseconds.
			t := longSafe(w[1])
			if t >= math.MaxInt64/1000 {
				t = math.MaxInt64
			} else {
				t *= 1000
			}
			return one(evm.state.ExpireUnfreezeBalanceV2(wordAddr(&w[0]), t))
		}),
		0x100000f: resourceQuery(StateDB.DelegatableResource),
		0x1000010: query(50, 3, 1, func(evm *EVM, w []word) []int64 {
			target, from, typ := wordAddr(&w[0]), wordAddr(&w[1]), longSafe(w[2])
			if from == target {
				return one(evm.state.UnfreezableBalanceV2(from, typ))
			}
			return one(evm.state.ResourceV2(from, target, typ))
		}),
		0x1000011: query(50, 3, 3, func(evm *EVM, w []word) []int64 {
			clean, dirty, at := evm.state.CheckUnDelegateResource(wordAddr(&w[0]), longSafe(w[1]), longSafe(w[2]))
			return []int64{clean, dirty, at}
		}),
		0x1000012: query(50, 2, 2, func(evm *EVM, w []word) []int64 {
			used, at := evm.state.ResourceUsage(wordAddr(&w[0]), longSafe(w[1]))
			return []int64{used, at}
		}),
		0x1000013: resourceQuery(StateDB.TotalResource),
		0x1000014: resourceQuery(StateDB.TotalDelegatedResource),
		0x1000015: resourceQuery(StateDB.TotalAcquiredResource),
	} {
		precompiles[addr] = p
	}
}
