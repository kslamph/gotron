package state

// MemBackend is a pure in-memory base: every load misses and the StateDB
// overlay is the store. Used for devnet (datadir == "") and unit tests.
type MemBackend struct{ closed bool }

// NewMemBackend returns an empty in-memory backend.
func NewMemBackend() *MemBackend { return &MemBackend{} }

func (b *MemBackend) loadAccount(TronAddr) (accountRecord, bool, error) {
	if b.closed {
		return accountRecord{}, false, ErrClosed
	}
	return accountRecord{}, false, nil
}
func (b *MemBackend) loadContract(TronAddr) (contractRecord, bool, error) {
	if b.closed {
		return contractRecord{}, false, ErrClosed
	}
	return contractRecord{}, false, nil
}
func (b *MemBackend) loadStorage(TronAddr, Hash) (Hash, bool, error) {
	if b.closed {
		return Hash{}, false, ErrClosed
	}
	return Hash{}, false, nil
}
func (b *MemBackend) loadAsset(int64) (AssetIssue, bool, error) {
	if b.closed {
		return AssetIssue{}, false, ErrClosed
	}
	return AssetIssue{}, false, nil
}
func (b *MemBackend) loadAccountID(string) (TronAddr, bool, error) {
	if b.closed {
		return TronAddr{}, false, ErrClosed
	}
	return TronAddr{}, false, nil
}
func (b *MemBackend) loadDelegation(TronAddr, TronAddr, bool) (delegationRecord, bool, error) {
	if b.closed {
		return delegationRecord{}, false, ErrClosed
	}
	return delegationRecord{}, false, nil
}
func (b *MemBackend) loadWitness(TronAddr) (witnessRecord, bool, error) {
	if b.closed {
		return witnessRecord{}, false, ErrClosed
	}
	return witnessRecord{}, false, nil
}
func (b *MemBackend) loadChainParams() (map[string]int64, error) {
	if b.closed {
		return nil, ErrClosed
	}
	return map[string]int64{}, nil
}
func (b *MemBackend) loadGlobals() (globalsRecord, bool, error) {
	return globalsRecord{}, false, nil
}
func (b *MemBackend) persist(*commitPayload, uint64) error {
	if b.closed {
		return ErrClosed
	}
	return nil
}
func (b *MemBackend) close() error { b.closed = true; return nil }
