package state

import (
	"bytes"
	"fmt"
	"slices"

	"github.com/kslamph/gotron/internal/tvm"
)

// ---------- overlay load/mutate helpers ----------

// loadAccountRec returns a clone of the overlay/backend account, materialising
// it into the overlay on a backend hit. Deleted/absent returns (nil,false).
func (s *StateDB) loadAccountRec(addr TronAddr) (*accountRecord, bool) {
	if rec, ok := s.accounts[addr]; ok {
		if rec.Deleted {
			return nil, false
		}
		return rec.clone(), true
	}
	if s.closed {
		s.setErr(ErrClosed)
		return nil, false
	}
	rec, found, err := s.backend.loadAccount(addr)
	if err != nil {
		s.setErr(err)
		return nil, false
	}
	if !found {
		return nil, false
	}
	c := rec.clone()
	if c.Deleted {
		return nil, false
	}
	s.accounts[addr] = c
	return c.clone(), true
}

// mutateAccount applies fn to a working copy of the account. If the account
// is absent and create is false, fn is not called and ok=false. If fn returns
// an error the working copy is discarded (no journal entry). On success the
// previous overlay state is journaled (only while a snapshot is open).
func (s *StateDB) mutateAccount(addr TronAddr, create bool, fn func(*accountRecord) error) (bool, error) {
	old, present := s.accounts[addr]
	var work *accountRecord
	switch {
	case present && old.Deleted:
		if !create {
			return false, nil
		}
		work = &accountRecord{}
	case present:
		work = old.clone()
	default:
		if s.closed {
			s.setErr(ErrClosed)
			return false, ErrClosed
		}
		rec, found, err := s.backend.loadAccount(addr)
		if err != nil {
			s.setErr(err)
			return false, err
		}
		if found && !rec.Deleted {
			old = rec.clone()
			present = true
			work = old.clone()
		} else if create {
			work = &accountRecord{}
		} else {
			return false, nil
		}
	}
	if err := fn(work); err != nil {
		return false, err
	}
	oldCopy := old
	hadPresent := present
	s.pushUndo(func() {
		if hadPresent {
			s.accounts[addr] = oldCopy
		} else {
			delete(s.accounts, addr)
		}
	})
	s.accounts[addr] = work
	return true, nil
}

func (s *StateDB) loadContractRec(addr TronAddr) (*contractRecord, bool) {
	if rec, ok := s.contracts[addr]; ok {
		if rec.Deleted {
			return nil, false
		}
		return rec.clone(), true
	}
	if s.closed {
		s.setErr(ErrClosed)
		return nil, false
	}
	rec, found, err := s.backend.loadContract(addr)
	if err != nil {
		s.setErr(err)
		return nil, false
	}
	if !found || rec.Deleted {
		return nil, false
	}
	c := rec.clone()
	s.contracts[addr] = c
	return c.clone(), true
}

func (s *StateDB) mutateContract(addr TronAddr, create bool, fn func(*contractRecord) error) (bool, error) {
	old, present := s.contracts[addr]
	var work *contractRecord
	switch {
	case present && old.Deleted:
		if !create {
			return false, nil
		}
		work = &contractRecord{}
	case present:
		work = old.clone()
	default:
		if s.closed {
			s.setErr(ErrClosed)
			return false, ErrClosed
		}
		rec, found, err := s.backend.loadContract(addr)
		if err != nil {
			s.setErr(err)
			return false, err
		}
		if found && !rec.Deleted {
			old = rec.clone()
			present = true
			work = old.clone()
		} else if create {
			work = &contractRecord{}
		} else {
			return false, nil
		}
	}
	if err := fn(work); err != nil {
		return false, err
	}
	oldCopy := old
	hadPresent := present
	s.pushUndo(func() {
		if hadPresent {
			s.contracts[addr] = oldCopy
		} else {
			delete(s.contracts, addr)
		}
	})
	s.contracts[addr] = work
	return true, nil
}

func (s *StateDB) loadAssetRec(id int64) (AssetIssue, bool) {
	if e, ok := s.assets[id]; ok {
		if e.deleted {
			return AssetIssue{}, false
		}
		return e.issue.clone(), true
	}
	if s.closed {
		s.setErr(ErrClosed)
		return AssetIssue{}, false
	}
	rec, found, err := s.backend.loadAsset(id)
	if err != nil {
		s.setErr(err)
		return AssetIssue{}, false
	}
	if !found {
		return AssetIssue{}, false
	}
	e := &assetEntry{issue: rec.clone()}
	s.assets[id] = e
	return e.issue.clone(), true
}

func (s *StateDB) mutateAsset(id int64, fn func(*AssetIssue)) {
	old, present := s.assets[id]
	var work *assetEntry
	if present {
		e := *old
		e.issue = old.issue.clone()
		work = &e
	} else {
		work = &assetEntry{}
	}
	fn(&work.issue)
	work.deleted = false
	oldCopy := old
	hadPresent := present
	s.pushUndo(func() {
		if hadPresent {
			s.assets[id] = oldCopy
		} else {
			delete(s.assets, id)
		}
	})
	s.assets[id] = work
}

func (s *StateDB) loadDelegationRec(from, to TronAddr, v2 bool) (delegationRecord, bool) {
	m := s.delegV2
	if !v2 {
		m = s.delegV1
	}
	if rec, ok := m[delKey{from, to}]; ok {
		return rec, true
	}
	if s.closed {
		s.setErr(ErrClosed)
		return delegationRecord{}, false
	}
	rec, found, err := s.backend.loadDelegation(from, to, v2)
	if err != nil {
		s.setErr(err)
		return delegationRecord{}, false
	}
	if !found {
		return delegationRecord{}, false
	}
	m[delKey{from, to}] = rec
	return rec, true
}

// mutateDelegation edits a V2 (or V1) delegation record, creating it with
// fn-determined contents when absent and create is true.
func (s *StateDB) mutateDelegation(from, to TronAddr, v2 bool, create bool, fn func(*delegationRecord) error) (bool, error) {
	m := s.delegV2
	if !v2 {
		m = s.delegV1
	}
	key := delKey{from, to}
	old, present := m[key]
	var work delegationRecord
	if present {
		work = old
	} else {
		if s.closed {
			s.setErr(ErrClosed)
			return false, ErrClosed
		}
		rec, found, err := s.backend.loadDelegation(from, to, v2)
		if err != nil {
			s.setErr(err)
			return false, err
		}
		if found {
			old = rec
			present = true
			work = rec
		} else if create {
			work = delegationRecord{From: from, To: to}
		} else {
			return false, nil
		}
	}
	if err := fn(&work); err != nil {
		return false, err
	}
	work.From = from
	work.To = to
	oldCopy := old
	hadPresent := present
	s.pushUndo(func() {
		if hadPresent {
			m[key] = oldCopy
		} else {
			delete(m, key)
		}
	})
	m[key] = work
	return true, nil
}

func (s *StateDB) loadWitnessRec(addr TronAddr) (witnessRecord, bool) {
	if w, ok := s.witnesses[addr]; ok {
		c := *w
		c.URL = append([]byte(nil), w.URL...)
		return c, true
	}
	if s.closed {
		s.setErr(ErrClosed)
		return witnessRecord{}, false
	}
	rec, found, err := s.backend.loadWitness(addr)
	if err != nil {
		s.setErr(err)
		return witnessRecord{}, false
	}
	if !found {
		return witnessRecord{}, false
	}
	c := rec
	c.URL = append([]byte(nil), rec.URL...)
	s.witnesses[addr] = &c
	return c, true
}

func (s *StateDB) mutateWitness(addr TronAddr, create bool, fn func(*witnessRecord) error) (bool, error) {
	old, present := s.witnesses[addr]
	var work witnessRecord
	if present {
		work = *old
		work.URL = append([]byte(nil), old.URL...)
	} else {
		if s.closed {
			s.setErr(ErrClosed)
			return false, ErrClosed
		}
		rec, found, err := s.backend.loadWitness(addr)
		if err != nil {
			s.setErr(err)
			return false, err
		}
		if found {
			work = rec
			work.URL = append([]byte(nil), rec.URL...)
			present = true
			oc := rec
			oc.URL = append([]byte(nil), rec.URL...)
			old = &oc
		} else if create {
			work = witnessRecord{}
		} else {
			return false, nil
		}
	}
	if err := fn(&work); err != nil {
		return false, err
	}
	oldCopy := old
	hadPresent := present
	s.pushUndo(func() {
		if hadPresent {
			s.witnesses[addr] = oldCopy
		} else {
			delete(s.witnesses, addr)
		}
	})
	w := work
	s.witnesses[addr] = &w
	return true, nil
}

// ---------- default permissions ----------

var defaultActiveOperations = bytes.Repeat([]byte{0xff}, 32)

func defaultPermissions(addr TronAddr) (owner, active *permissionRecord) {
	key := permKeyRecord{Address: addr, Weight: 1}
	owner = &permissionRecord{
		Type: 0, ID: 0, Name: "owner", Threshold: 1, ParentID: 0,
		Keys: []permKeyRecord{key},
	}
	active = &permissionRecord{
		Type: 2, ID: 2, Name: "active", Threshold: 1, ParentID: 0,
		Operations: append([]byte(nil), defaultActiveOperations...),
		Keys:       []permKeyRecord{key},
	}
	return owner, active
}

func setDefaultPermissions(rec *accountRecord, addr TronAddr) {
	o, a := defaultPermissions(addr)
	rec.OwnerPermission = o
	rec.ActivePermissions = []permissionRecord{*a}
}

// ---------- AccountState ----------

// Exist reports whether the account record exists (even at zero balance).
func (s *StateDB) Exist(addr TronAddr) bool {
	_, ok := s.loadAccountRec(addr)
	return ok
}

// CreateAccount creates a normal account with default owner/active
// permissions. If the account already exists it is kept; default
// permissions are filled in when missing.
func (s *StateDB) CreateAccount(addr TronAddr) {
	_, _ = s.mutateAccount(addr, true, func(rec *accountRecord) error {
		rec.Deleted = false
		if rec.OwnerPermission == nil {
			setDefaultPermissions(rec, addr)
		}
		return nil
	})
}

// createBareAccount ensures an account record exists without permissions.
// Used by balance/token writes to absent accounts (mirrors java addBalance
// on a lazily created capsule). It does not overwrite an existing account.
func (s *StateDB) ensureBareAccount(addr TronAddr) {
	if _, ok := s.loadAccountRec(addr); ok {
		return
	}
	_, _ = s.mutateAccount(addr, true, func(rec *accountRecord) error {
		rec.Deleted = false
		return nil
	})
}

// GetBalance returns the TRX balance in SUN (0 for absent accounts).
func (s *StateDB) GetBalance(addr TronAddr) int64 {
	rec, ok := s.loadAccountRec(addr)
	if !ok {
		return 0
	}
	return rec.Balance
}

// AddBalance applies a signed SUN delta. The TVM checks sufficiency first;
// overflow is recorded as a sticky error.
func (s *StateDB) AddBalance(addr TronAddr, delta int64) {
	s.ensureBareAccount(addr)
	_, err := s.mutateAccount(addr, true, func(rec *accountRecord) error {
		v, ok := add64(rec.Balance, delta)
		if !ok {
			s.setErr(fmt.Errorf("%w: balance %d %+d", ErrOverflow, rec.Balance, delta))
			return nil
		}
		rec.Balance = v
		return nil
	})
	if err != nil {
		s.setErr(err)
	}
}

// SetBalance sets the absolute TRX balance (Admin helper, journaled).
func (s *StateDB) SetBalance(addr TronAddr, v int64) {
	_, _ = s.mutateAccount(addr, true, func(rec *accountRecord) error {
		rec.Deleted = false
		rec.Balance = v
		return nil
	})
}

// GetPermission returns permission id 0 (owner), 1 (witness) or >=2 (active).
func (s *StateDB) GetPermission(addr TronAddr, id int32) (tvm.Permission, bool) {
	rec, ok := s.loadAccountRec(addr)
	if !ok {
		return tvm.Permission{}, false
	}
	var p *permissionRecord
	switch {
	case id == 0:
		p = rec.OwnerPermission
	case id == 1:
		p = rec.WitnessPermission
	default:
		for i := range rec.ActivePermissions {
			if rec.ActivePermissions[i].ID == id {
				p = &rec.ActivePermissions[i]
				break
			}
		}
	}
	if p == nil {
		return tvm.Permission{}, false
	}
	out := tvm.Permission{Threshold: p.Threshold}
	for _, k := range p.Keys {
		out.Keys = append(out.Keys, tvm.PermissionKey{Address: k.Address, Weight: k.Weight})
	}
	return out, true
}

// PermissionExt is a full permission for SetPermissions/GetPermissions.
type PermissionExt struct {
	Type       int32
	ID         int32
	Name       string
	Threshold  int64
	ParentID   int32
	Operations []byte
	Keys       []PermissionKeyExt
}

// PermissionKeyExt is one weighted key in PermissionExt.
type PermissionKeyExt struct {
	Address TronAddr
	Weight  int64
}

func (p PermissionExt) toRecord() permissionRecord {
	r := permissionRecord{
		Type: p.Type, ID: p.ID, Name: p.Name, Threshold: p.Threshold,
		ParentID: p.ParentID, Operations: append([]byte(nil), p.Operations...),
	}
	for _, k := range p.Keys {
		r.Keys = append(r.Keys, permKeyRecord{Address: k.Address, Weight: k.Weight})
	}
	return r
}

func (p *permissionRecord) toExt() PermissionExt {
	e := PermissionExt{
		Type: p.Type, ID: p.ID, Name: p.Name, Threshold: p.Threshold,
		ParentID: p.ParentID, Operations: append([]byte(nil), p.Operations...),
	}
	for _, k := range p.Keys {
		e.Keys = append(e.Keys, PermissionKeyExt{Address: k.Address, Weight: k.Weight})
	}
	return e
}

// Permissions is the full permission set of an account.
type Permissions struct {
	Owner   *PermissionExt
	Witness *PermissionExt
	Active  []PermissionExt
}

// SetPermissions replaces owner/witness/active permissions (journaled).
// IDs are normalised: owner 0, witness 1, active 2,3,...
func (s *StateDB) SetPermissions(addr TronAddr, perms Permissions) {
	_, _ = s.mutateAccount(addr, true, func(rec *accountRecord) error {
		rec.Deleted = false
		if perms.Owner != nil {
			r := perms.Owner.toRecord()
			r.Type = 0
			r.ID = 0
			rec.OwnerPermission = &r
		} else {
			rec.OwnerPermission = nil
		}
		if perms.Witness != nil {
			r := perms.Witness.toRecord()
			r.Type = 1
			r.ID = 1
			rec.WitnessPermission = &r
		} else {
			rec.WitnessPermission = nil
		}
		rec.ActivePermissions = nil
		for i, a := range perms.Active {
			r := a.toRecord()
			r.Type = 2
			r.ID = int32(i + 2)
			rec.ActivePermissions = append(rec.ActivePermissions, r)
		}
		return nil
	})
}

// GetPermissions returns the full permission set.
func (s *StateDB) GetPermissions(addr TronAddr) (Permissions, bool) {
	rec, ok := s.loadAccountRec(addr)
	if !ok {
		return Permissions{}, false
	}
	var out Permissions
	if rec.OwnerPermission != nil {
		e := rec.OwnerPermission.toExt()
		out.Owner = &e
	}
	if rec.WitnessPermission != nil {
		e := rec.WitnessPermission.toExt()
		out.Witness = &e
	}
	for i := range rec.ActivePermissions {
		out.Active = append(out.Active, rec.ActivePermissions[i].toExt())
	}
	return out, true
}

// ---------- ContractState (except self-destruct) ----------

// IsContract reports whether a contract record exists — true immediately
// after CreateContract, even before SetCode.
func (s *StateDB) IsContract(addr TronAddr) bool {
	_, ok := s.loadContractRec(addr)
	return ok
}

// ContractMetaExt extends tvm.ContractMeta with the remaining smart-contract
// fields for actuators.
type ContractMetaExt struct {
	tvm.ContractMeta
	Name                       string
	ConsumeUserResourcePercent int64
	OriginEnergyLimit          int64
	CallValue                  int64
	CreationCode               []byte
	PercentSet                 bool
	OriginEnergyLimitSet       bool
}

// CreateContract implements tvm.ContractState: creates/converts the account
// to a contract account, stores defaults (consume percent 100 unless
// PercentSet), clears acquired delegated resources on conversion, and marks
// createdInCurrentTx (journaled).
func (s *StateDB) CreateContract(addr TronAddr, meta tvm.ContractMeta) {
	s.createContractExt(addr, ContractMetaExt{ContractMeta: meta})
}

// CreateContractExt is CreateContract with full metadata.
func (s *StateDB) CreateContractExt(addr TronAddr, meta ContractMetaExt) {
	s.createContractExt(addr, meta)
}

func (s *StateDB) createContractExt(addr TronAddr, meta ContractMetaExt) {
	s.createContractMode(addr, meta, true, true)
}

// createContractMode is createContractExt with explicit locality/creation
// marks: TVM-facing creation passes (local=true, markCreated=true);
// proto/bulk import of a remote contract passes (false,false) so its
// storage stays remote-backed and a later SelfDestruct does not delete a
// pre-existing account.
func (s *StateDB) createContractMode(addr TronAddr, meta ContractMetaExt, local, markCreated bool) {
	// Convert/create account first (journaled separately).
	_, _ = s.mutateAccount(addr, true, func(rec *accountRecord) error {
		rec.Deleted = false
		wasContract := rec.Type == 2
		rec.Type = 2
		if !wasContract {
			// java clearDelegatedResource on conversion
			rec.AcquiredV1BW = 0
			rec.AcquiredV1Energy = 0
			rec.AcquiredV2BW = 0
			rec.AcquiredV2Energy = 0
		}
		return nil
	})
	_, _ = s.mutateContract(addr, true, func(rec *contractRecord) error {
		rec.Deleted = false
		rec.Origin = meta.Origin
		rec.HasOrigin = meta.Origin != (TronAddr{})
		if meta.TrxHash != nil {
			rec.TrxHash = *meta.TrxHash
			rec.HasTrxHash = true
		} else {
			rec.TrxHash = Hash{}
			rec.HasTrxHash = false
		}
		rec.Version = meta.Version
		if meta.PercentSet {
			rec.ConsumeUserResourcePercent = meta.ConsumeUserResourcePercent
		} else {
			rec.ConsumeUserResourcePercent = 100
		}
		if meta.OriginEnergyLimitSet {
			rec.OriginEnergyLimit = meta.OriginEnergyLimit
		}
		if meta.Name != "" {
			rec.Name = meta.Name
		}
		rec.CallValue = meta.CallValue
		if len(meta.CreationCode) > 0 {
			rec.CreationCode = append([]byte(nil), meta.CreationCode...)
		}
		return nil
	})
	_, _ = s.mutateContract(addr, true, func(rec *contractRecord) error {
		rec.CreatedLocally = local
		return nil
	})
	if markCreated {
		s.markCreatedInTx(addr, true)
	}
}

func (s *StateDB) markCreatedInTx(addr TronAddr, v bool) {
	old, had := s.createdInTx[addr]
	s.pushUndo(func() {
		if had {
			s.createdInTx[addr] = old
		} else {
			delete(s.createdInTx, addr)
		}
	})
	if v {
		s.createdInTx[addr] = true
	} else {
		delete(s.createdInTx, addr)
	}
}

func (s *StateDB) setCreatedLocally(addr TronAddr, v bool) {
	_, _ = s.mutateContract(addr, true, func(rec *contractRecord) error {
		rec.CreatedLocally = v
		return nil
	})
}

// CreatedInCurrentTx reports the journaled created-in-tx mark.
func (s *StateDB) CreatedInCurrentTx(addr TronAddr) bool { return s.createdInTx[addr] }

// ContractVersion returns the contract version (0 if none).
func (s *StateDB) ContractVersion(addr TronAddr) int {
	rec, ok := s.loadContractRec(addr)
	if !ok {
		return 0
	}
	return rec.Version
}

// GetCode returns a copy of the runtime code (nil if none).
func (s *StateDB) GetCode(addr TronAddr) []byte {
	rec, ok := s.loadContractRec(addr)
	if !ok {
		return nil
	}
	return append([]byte(nil), rec.Code...)
}

// SetCode stores runtime code, creating the contract record if needed.
func (s *StateDB) SetCode(addr TronAddr, code []byte) {
	if !s.IsContract(addr) {
		// Ensure account+contract exist without clobbering an existing
		// contract record (checked again above).
		s.createContractExt(addr, ContractMetaExt{})
	}
	_, _ = s.mutateContract(addr, true, func(rec *contractRecord) error {
		rec.Deleted = false
		rec.Code = append([]byte(nil), code...)
		rec.CodeHash = tvm.Keccak256(code)
		rec.HasCodeHash = true
		return nil
	})
	_, _ = s.mutateAccount(addr, true, func(rec *accountRecord) error {
		rec.Type = 2
		rec.Deleted = false
		return nil
	})
}

// GetCodeHash returns keccak256(code) for an existing contract account;
// for code-less records it falls back to a stored hash, else keccak("").
func (s *StateDB) GetCodeHash(addr TronAddr) Hash {
	rec, ok := s.loadContractRec(addr)
	if !ok {
		return tvm.Keccak256(nil)
	}
	if len(rec.Code) > 0 {
		return tvm.Keccak256(rec.Code)
	}
	if rec.HasCodeHash {
		return rec.CodeHash
	}
	return tvm.Keccak256(nil)
}

// ContractRecordOf returns the full contract metadata (actuator helper).
func (s *StateDB) ContractRecordOf(addr TronAddr) (ContractMetaExt, bool) {
	rec, ok := s.loadContractRec(addr)
	if !ok {
		return ContractMetaExt{}, false
	}
	var th *Hash
	if rec.HasTrxHash {
		h := rec.TrxHash
		th = &h
	}
	return ContractMetaExt{
		ContractMeta:               tvm.ContractMeta{Origin: rec.Origin, TrxHash: th, Version: rec.Version},
		Name:                       rec.Name,
		ConsumeUserResourcePercent: rec.ConsumeUserResourcePercent,
		OriginEnergyLimit:          rec.OriginEnergyLimit,
		CallValue:                  rec.CallValue,
		CreationCode:               append([]byte(nil), rec.CreationCode...),
		PercentSet:                 true,
		OriginEnergyLimitSet:       true,
	}, true
}

// ClearABI empties a contract's ABI (java ClearABIContractActuator).
func (s *StateDB) ClearABI(addr TronAddr) error {
	found, err := s.mutateContract(addr, false, func(r *contractRecord) error {
		r.ABIRaw = nil
		r.ABICleared = true
		return nil
	})
	if err == nil && !found {
		return fmt.Errorf("state: clear ABI: contract %x not found", addr[:])
	}
	return err
}

// ABICleared reports whether ClearABI ran on the contract, so that ABIs
// recorded elsewhere (the deployment transaction) must not be reported.
func (s *StateDB) ABICleared(addr TronAddr) bool {
	rec, ok := s.loadContractRec(addr)
	return ok && rec.ABICleared
}

// ContractABIRaw returns the raw ABI JSON captured from a remote contract.
func (s *StateDB) ContractABIRaw(addr TronAddr) []byte {
	rec, ok := s.loadContractRec(addr)
	if !ok {
		return nil
	}
	return append([]byte(nil), rec.ABIRaw...)
}

// ---------- storage ----------

func (s *StateDB) storageEntryLoaded(addr TronAddr, slot Hash) (storageEntry, bool) {
	if e, ok := s.storage[slotKey{addr, slot}]; ok {
		return e, true
	}
	return storageEntry{}, false
}

// GetState returns (value, exists). exists is false only when the slot has
// no row. A slot written with zero earlier retains exists=true in the
// overlay. A missing account returns (zero,false) without a remote read; a
// locally created contract returns (zero,false) without a remote read; a
// non-contract account has no storage rows. On a backend error the sticky
// error is set and (zero,false) returned — zero is never silently
// substituted for a failed remote read without Error() reporting it.
//
// Fork limitation: eth_getStorageAt cannot distinguish an unset slot from a
// zero row, so a remotely fetched zero word is reported exists=false (the
// common first-touch mapping case); a non-zero word proves a row exists.
func (s *StateDB) GetState(addr TronAddr, slot Hash) (Hash, bool) {
	if e, ok := s.storageEntryLoaded(addr, slot); ok {
		if e.deleted || !e.exists {
			return Hash{}, false
		}
		return e.val, true
	}
	acc, ok := s.loadAccountRec(addr)
	if !ok {
		return Hash{}, false
	}
	_ = acc
	crec, cok := s.loadContractRec(addr)
	if !cok {
		// Existing non-contract account: no storage rows.
		return Hash{}, false
	}
	if crec.CreatedLocally {
		if _, isFork := s.backend.(*ForkBackend); isFork {
			// Locally created contract on a fork: storage starts at
			// zero, never consult the remote upstream. (On Mem/Pebble
			// backends fall through: persisted rows from earlier
			// commits of this locally created contract must load.)
			entry := storageEntry{val: Hash{}, exists: false}
			s.storage[slotKey{addr, slot}] = entry
			return Hash{}, false
		}
	}
	if s.closed {
		s.setErr(ErrClosed)
		return Hash{}, false
	}
	val, rowExists, err := s.backend.loadStorage(addr, slot)
	if err != nil {
		s.setErr(err)
		return Hash{}, false
	}
	entry := storageEntry{val: val, exists: rowExists}
	// Normalise a zero word with no row to exists=false (already).
	s.storage[slotKey{addr, slot}] = entry
	if !rowExists {
		return Hash{}, false
	}
	return val, true
}

// SetState writes a storage slot; the row exists afterwards even for zero.
func (s *StateDB) SetState(addr TronAddr, slot Hash, val Hash) {
	if _, ok := s.loadAccountRec(addr); !ok {
		// Storage for a not-yet-created account: create a bare account
		// so subsequent GetState does not report a missing account.
		// (TVM only sets state on contract accounts, which exist.)
		if s.err == nil {
			s.ensureBareAccount(addr)
		}
	}
	key := slotKey{addr, slot}
	old, present := s.storage[key]
	s.pushUndo(func() {
		if present {
			s.storage[key] = old
		} else {
			delete(s.storage, key)
		}
	})
	s.storage[key] = storageEntry{val: val, exists: true}
}

// GetTransientState returns the EIP-1153 transient value (0 if unset).
func (s *StateDB) GetTransientState(addr TronAddr, slot Hash) Hash {
	return s.transient[slotKey{addr, slot}]
}

// SetTransientState writes transient storage (journaled).
func (s *StateDB) SetTransientState(addr TronAddr, slot Hash, val Hash) {
	key := slotKey{addr, slot}
	old, present := s.transient[key]
	s.pushUndo(func() {
		if present {
			s.transient[key] = old
		} else {
			delete(s.transient, key)
		}
	})
	s.transient[key] = val
}

// ---------- logs ----------

// AddLog appends a log (journaled).
func (s *StateDB) AddLog(l tvm.Log) {
	n := len(s.logs)
	s.pushUndo(func() { s.logs = s.logs[:n] })
	cp := tvm.Log{Address: l.Address, Topics: append([]Hash(nil), l.Topics...), Data: append([]byte(nil), l.Data...)}
	s.logs = append(s.logs, cp)
}

// Logs returns a copy of the current transaction's logs.
func (s *StateDB) Logs() []tvm.Log {
	out := make([]tvm.Log, len(s.logs))
	for i, l := range s.logs {
		out[i] = tvm.Log{Address: l.Address, Topics: append([]Hash(nil), l.Topics...), Data: append([]byte(nil), l.Data...)}
	}
	return out
}

// ---------- TokenState ----------

// TokenExists reports whether the asset issue record exists (overlay or backend).
func (s *StateDB) TokenExists(id int64) bool {
	_, ok := s.loadAssetRec(id)
	return ok
}

// GetTokenBalance returns the TRC-10 balance (0 for absent account/asset holder).
func (s *StateDB) GetTokenBalance(addr TronAddr, id int64) int64 {
	rec, ok := s.loadAccountRec(addr)
	if !ok {
		return 0
	}
	return rec.TokenBalances[id]
}

// AddTokenBalance applies a signed TRC-10 delta. Entries reaching zero are
// removed from the holder map. Overflow records a sticky error.
func (s *StateDB) AddTokenBalance(addr TronAddr, id int64, delta int64) {
	s.ensureBareAccount(addr)
	_, err := s.mutateAccount(addr, true, func(rec *accountRecord) error {
		if rec.TokenBalances == nil {
			rec.TokenBalances = map[int64]int64{}
		}
		v, ok := add64(rec.TokenBalances[id], delta)
		if !ok {
			s.setErr(fmt.Errorf("%w: token %d balance overflow", ErrOverflow, id))
			return nil
		}
		if v == 0 {
			delete(rec.TokenBalances, id)
		} else {
			rec.TokenBalances[id] = v
		}
		return nil
	})
	if err != nil {
		s.setErr(err)
	}
}

// PutAssetIssue stores an asset issue record (journaled).
func (s *StateDB) PutAssetIssue(rec AssetIssue) {
	s.mutateAsset(rec.ID, func(a *AssetIssue) { *a = rec.clone() })
}

// GetAssetIssue returns the asset issue record.
func (s *StateDB) GetAssetIssue(id int64) (AssetIssue, bool) {
	return s.loadAssetRec(id)
}

// TokenBalancesOf returns a copy of all TRC-10 balances of an account.
func (s *StateDB) TokenBalancesOf(addr TronAddr) map[int64]int64 {
	rec, ok := s.loadAccountRec(addr)
	if !ok {
		return nil
	}
	out := make(map[int64]int64, len(rec.TokenBalances))
	for k, v := range rec.TokenBalances {
		out[k] = v
	}
	return out
}

// sorted helpers for deterministic iteration elsewhere
func sortedSlots(m map[slotKey]storageEntry, addr TronAddr) []slotKey {
	var out []slotKey
	for k := range m {
		if k.addr == addr {
			out = append(out, k)
		}
	}
	slices.SortFunc(out, func(a, b slotKey) int { return bytes.Compare(a.slot[:], b.slot[:]) })
	return out
}
