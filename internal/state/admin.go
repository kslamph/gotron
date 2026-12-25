package state

// AdminSetCode replaces the runtime code at addr (anvil_setCode). Empty code
// removes the contract record and makes the account a normal one; its storage
// rows are kept, as anvil keeps them. A backend failure leaves the state
// unchanged and is reported by Error.
func (s *StateDB) AdminSetCode(addr TronAddr, code []byte) {
	// Load both records before any write.
	contract := s.IsContract(addr)
	s.Exist(addr)
	if s.err != nil {
		return
	}
	if len(code) == 0 {
		if !contract {
			return
		}
		// The tombstone keeps a fork from fetching the record again.
		_, _ = s.mutateContract(addr, false, func(r *contractRecord) error {
			r.Deleted = true
			return nil
		})
		_, _ = s.mutateAccount(addr, false, func(r *accountRecord) error {
			r.Type = 0
			return nil
		})
		return
	}
	if !contract {
		// A new contract's storage is local: there is none upstream to read.
		// One removed by empty code keeps where its storage lives.
		rec := s.contracts[addr]
		local := rec == nil || rec.CreatedLocally
		s.createContractMode(addr, ContractMetaExt{}, local, false)
	}
	s.SetCode(addr, code)
}
