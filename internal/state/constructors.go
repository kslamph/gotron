package state

// NewMem returns a StateDB over a fresh MemBackend.
func NewMem(opts Options) *StateDB {
	s, _ := NewStateDB(NewMemBackend(), opts)
	return s
}

// NewMemDB is an alias for NewMem.
func NewMemDB(opts Options) *StateDB { return NewMem(opts) }
