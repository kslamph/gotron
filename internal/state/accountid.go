package state

import "strings"

// The account-id index is java-tron's AccountIdIndexStore: ids are unique
// ignoring case, and an account keeps the spelling it was given.

func accountIDKey(id []byte) string { return strings.ToLower(string(id)) }

// SetAccountID gives the account its id and indexes it (journaled). The caller
// enforces the format, one id per account and uniqueness.
func (s *StateDB) SetAccountID(addr TronAddr, id []byte) error {
	if _, err := s.mutateAccount(addr, false, func(r *accountRecord) error {
		r.AccountID = append([]byte(nil), id...)
		return nil
	}); err != nil {
		return err
	}
	key := accountIDKey(id)
	old, present := s.accountIDs[key]
	s.pushUndo(func() {
		if present {
			s.accountIDs[key] = old
		} else {
			delete(s.accountIDs, key)
		}
	})
	s.accountIDs[key] = addr
	return nil
}

// AccountByID returns the address holding id, ignoring case. A fork only
// knows the ids set on it: upstream ids are not indexed.
func (s *StateDB) AccountByID(id []byte) (TronAddr, bool) {
	key := accountIDKey(id)
	addr, ok := s.accountIDs[key]
	if !ok {
		if s.closed {
			s.setErr(ErrClosed)
			return TronAddr{}, false
		}
		var err error
		if addr, ok, err = s.backend.loadAccountID(key); err != nil {
			s.setErr(err)
			return TronAddr{}, false
		}
	}
	if !ok {
		return TronAddr{}, false
	}
	rec, found := s.loadAccountRec(addr)
	if !found || accountIDKey(rec.AccountID) != key {
		return TronAddr{}, false
	}
	return addr, true
}

// SetWitnessURL changes the URL of an existing witness, keeping its votes and
// flags (journaled). It does nothing for an unknown witness.
func (s *StateDB) SetWitnessURL(addr TronAddr, url []byte) error {
	_, err := s.mutateWitness(addr, false, func(r *witnessRecord) error {
		r.URL = append([]byte(nil), url...)
		return nil
	})
	return err
}
