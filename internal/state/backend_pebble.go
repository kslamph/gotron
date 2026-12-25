package state

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"strconv"

	"github.com/cockroachdb/pebble"
)

// PebbleBackend is a persistent KV base (devnet with datadir != "").
// CommitBlock persists the whole overlay in one pebble Batch (Sync apply):
// accounts/contracts are gob-encoded records, storage slots are
// exists-flag+word rows, delegations/witnesses are gob records, plus chain
// parameters, globals and the committed height.
type PebbleBackend struct {
	db     *pebble.DB
	dir    string
	closed bool
}

// NewPebbleBackend opens (creating if needed) the pebble DB at dir.
func NewPebbleBackend(dir string) (*PebbleBackend, error) {
	db, err := pebble.Open(dir, &pebble.Options{FormatMajorVersion: pebble.FormatNewest})
	if err != nil {
		return nil, fmt.Errorf("state: open pebble %q (is another node using it?): %w", dir, err)
	}
	return &PebbleBackend{db: db, dir: dir}, nil
}

// OpenPebbleBackend is an alias for NewPebbleBackend.
func OpenPebbleBackend(dir string) (*PebbleBackend, error) { return NewPebbleBackend(dir) }

// NewPebble returns a StateDB over a PebbleBackend at dir.
func NewPebble(dir string, opts Options) (*StateDB, error) {
	b, err := NewPebbleBackend(dir)
	if err != nil {
		return nil, err
	}
	s, err := NewStateDB(b, opts)
	if err != nil {
		_ = b.close()
		return nil, err
	}
	return s, nil
}

// NewPebbleDB is an alias for NewPebble.
func NewPebbleDB(dir string, opts Options) (*StateDB, error) { return NewPebble(dir, opts) }

// Dir returns the DB directory.
func (b *PebbleBackend) Dir() string { return b.dir }

// Close closes the pebble DB (idempotent via the backend contract).
func (b *PebbleBackend) Close() error { return b.close() }

func acctKey(a TronAddr) []byte {
	k := make([]byte, 0, 22)
	k = append(k, "a/"...)
	k = append(k, a[:]...)
	return k
}
func contractKey(a TronAddr) []byte {
	k := make([]byte, 0, 22)
	k = append(k, "c/"...)
	k = append(k, a[:]...)
	return k
}
func storageKey(a TronAddr, slot Hash) []byte {
	k := make([]byte, 0, 55)
	k = append(k, "s/"...)
	k = append(k, a[:]...)
	k = append(k, slot[:]...)
	return k
}
func assetKey(id int64) []byte { return []byte("t/" + strconv.FormatInt(id, 10)) }
func delegKey(prefix string, from, to TronAddr) []byte {
	k := make([]byte, 0, 45)
	k = append(k, prefix...)
	k = append(k, from[:]...)
	k = append(k, to[:]...)
	return k
}
func accountIDRowKey(key string) []byte { return []byte("i/" + key) }

func witnessKey(a TronAddr) []byte {
	k := make([]byte, 0, 23)
	k = append(k, "w/"...)
	k = append(k, a[:]...)
	return k
}

var (
	keyParams  = []byte("parms")
	keyGlobals = []byte("globals")
	keyHeight  = []byte("height")
)

func gobEncode(v any) ([]byte, error) {
	var buf bytes.Buffer
	err := gob.NewEncoder(&buf).Encode(v)
	return buf.Bytes(), err
}

func gobDecode(data []byte, v any) error {
	return gob.NewDecoder(bytes.NewReader(data)).Decode(v)
}

func (b *PebbleBackend) get(key []byte) ([]byte, bool, error) {
	if b.closed {
		return nil, false, ErrClosed
	}
	val, closer, err := b.db.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	out := append([]byte(nil), val...)
	_ = closer.Close()
	return out, true, nil
}

func (b *PebbleBackend) loadAccount(addr TronAddr) (accountRecord, bool, error) {
	data, ok, err := b.get(acctKey(addr))
	if !ok || err != nil {
		return accountRecord{}, ok, err
	}
	var rec accountRecord
	if err := gobDecode(data, &rec); err != nil {
		return accountRecord{}, false, fmt.Errorf("state: decode account %x: %w", addr[:], err)
	}
	return rec, true, nil
}

func (b *PebbleBackend) loadContract(addr TronAddr) (contractRecord, bool, error) {
	data, ok, err := b.get(contractKey(addr))
	if !ok || err != nil {
		return contractRecord{}, ok, err
	}
	var rec contractRecord
	if err := gobDecode(data, &rec); err != nil {
		return contractRecord{}, false, fmt.Errorf("state: decode contract %x: %w", addr[:], err)
	}
	return rec, true, nil
}

func (b *PebbleBackend) loadStorage(addr TronAddr, slot Hash) (Hash, bool, error) {
	data, ok, err := b.get(storageKey(addr, slot))
	if !ok || err != nil {
		return Hash{}, false, err
	}
	if len(data) == 33 && data[0] == 1 {
		var h Hash
		copy(h[:], data[1:])
		return h, true, nil
	}
	if len(data) == 33 && data[0] == 0 {
		return Hash{}, false, nil
	}
	return Hash{}, false, fmt.Errorf("state: corrupt storage row for %x/%x", addr[:], slot[:])
}

func (b *PebbleBackend) loadAsset(id int64) (AssetIssue, bool, error) {
	data, ok, err := b.get(assetKey(id))
	if !ok || err != nil {
		return AssetIssue{}, ok, err
	}
	var rec AssetIssue
	if err := gobDecode(data, &rec); err != nil {
		return AssetIssue{}, false, fmt.Errorf("state: decode asset %d: %w", id, err)
	}
	return rec, true, nil
}

func (b *PebbleBackend) loadAccountID(key string) (TronAddr, bool, error) {
	data, ok, err := b.get(accountIDRowKey(key))
	if !ok || err != nil {
		return TronAddr{}, false, err
	}
	var addr TronAddr
	if len(data) != len(addr) {
		return TronAddr{}, false, fmt.Errorf("state: corrupt account id row %q", key)
	}
	copy(addr[:], data)
	return addr, true, nil
}

func (b *PebbleBackend) loadDelegation(from, to TronAddr, v2 bool) (delegationRecord, bool, error) {
	prefix := "d1/"
	if v2 {
		prefix = "d2/"
	}
	data, ok, err := b.get(delegKey(prefix, from, to))
	if !ok || err != nil {
		return delegationRecord{}, ok, err
	}
	var rec delegationRecord
	if err := gobDecode(data, &rec); err != nil {
		return delegationRecord{}, false, fmt.Errorf("state: decode delegation: %w", err)
	}
	return rec, true, nil
}

func (b *PebbleBackend) loadWitness(addr TronAddr) (witnessRecord, bool, error) {
	data, ok, err := b.get(witnessKey(addr))
	if !ok || err != nil {
		return witnessRecord{}, ok, err
	}
	var rec witnessRecord
	if err := gobDecode(data, &rec); err != nil {
		return witnessRecord{}, false, fmt.Errorf("state: decode witness %x: %w", addr[:], err)
	}
	return rec, true, nil
}

func (b *PebbleBackend) loadChainParams() (map[string]int64, error) {
	data, ok, err := b.get(keyParams)
	if err != nil {
		return nil, err
	}
	if !ok {
		return map[string]int64{}, nil
	}
	var m map[string]int64
	if err := gobDecode(data, &m); err != nil {
		return nil, fmt.Errorf("state: decode chain params: %w", err)
	}
	if m == nil {
		m = map[string]int64{}
	}
	return m, nil
}

func (b *PebbleBackend) loadGlobals() (globalsRecord, bool, error) {
	data, ok, err := b.get(keyGlobals)
	if !ok || err != nil {
		return globalsRecord{}, ok, err
	}
	var g globalsRecord
	if err := gobDecode(data, &g); err != nil {
		return globalsRecord{}, false, fmt.Errorf("state: decode globals: %w", err)
	}
	return g, true, nil
}

func (b *PebbleBackend) persist(p *commitPayload, height uint64) error {
	if b.closed {
		return ErrClosed
	}
	batch := b.db.NewBatch()
	defer batch.Close()
	set := func(key, val []byte) error {
		if err := batch.Set(key, val, nil); err != nil {
			return fmt.Errorf("state: pebble set %q: %w", key, err)
		}
		return nil
	}
	del := func(key []byte) error {
		if err := batch.Delete(key, nil); err != nil {
			return fmt.Errorf("state: pebble delete %q: %w", key, err)
		}
		return nil
	}
	for addr, rec := range p.accounts {
		if rec.Deleted {
			if err := del(acctKey(addr)); err != nil {
				return err
			}
			continue
		}
		data, err := gobEncode(rec)
		if err != nil {
			return err
		}
		if err := set(acctKey(addr), data); err != nil {
			return err
		}
	}
	for addr, rec := range p.contracts {
		if rec.Deleted {
			if err := del(contractKey(addr)); err != nil {
				return err
			}
			continue
		}
		data, err := gobEncode(rec)
		if err != nil {
			return err
		}
		if err := set(contractKey(addr), data); err != nil {
			return err
		}
	}
	for k, e := range p.storage {
		key := storageKey(k.addr, k.slot)
		if e.deleted || !e.exists {
			if err := del(key); err != nil {
				return err
			}
			continue
		}
		row := make([]byte, 33)
		row[0] = 1
		copy(row[1:], e.val[:])
		if err := set(key, row); err != nil {
			return err
		}
	}
	for id, e := range p.assets {
		if e.deleted {
			if err := del(assetKey(id)); err != nil {
				return err
			}
			continue
		}
		data, err := gobEncode(&e.issue)
		if err != nil {
			return err
		}
		if err := set(assetKey(id), data); err != nil {
			return err
		}
	}
	for key, addr := range p.accountIDs {
		if err := set(accountIDRowKey(key), addr[:]); err != nil {
			return err
		}
	}
	for k, rec := range p.delegV1 {
		data, err := gobEncode(&rec)
		if err != nil {
			return err
		}
		if err := set(delegKey("d1/", k.from, k.to), data); err != nil {
			return err
		}
	}
	for k, rec := range p.delegV2 {
		data, err := gobEncode(&rec)
		if err != nil {
			return err
		}
		if err := set(delegKey("d2/", k.from, k.to), data); err != nil {
			return err
		}
	}
	for addr, rec := range p.witnesses {
		data, err := gobEncode(rec)
		if err != nil {
			return err
		}
		if err := set(witnessKey(addr), data); err != nil {
			return err
		}
	}
	if p.paramsLoad {
		data, err := gobEncode(p.params)
		if err != nil {
			return err
		}
		if err := set(keyParams, data); err != nil {
			return err
		}
	}
	{
		data, err := gobEncode(&p.globals)
		if err != nil {
			return err
		}
		if err := set(keyGlobals, data); err != nil {
			return err
		}
		var hb [8]byte
		binary.BigEndian.PutUint64(hb[:], height)
		if err := set(keyHeight, hb[:]); err != nil {
			return err
		}
	}
	for _, r := range p.records {
		if err := set([]byte(recordPrefix+r.Key), r.Value); err != nil {
			return err
		}
	}
	// Deleted accounts: sweep any storage rows that were never
	// materialised into the overlay, so a later re-creation at the same
	// address cannot resurrect them from the base store.
	for addr, rec := range p.accounts {
		if !rec.Deleted {
			continue
		}
		pfx := storageKey(addr, Hash{})[:2+21] // "s/" + address21
		iter, err := b.db.NewIter(&pebble.IterOptions{LowerBound: pfx})
		if err != nil {
			return err
		}
		var stale [][]byte
		for iter.First(); iter.Valid(); iter.Next() {
			k := iter.Key()
			if len(k) < len(pfx) || !bytes.Equal(k[:len(pfx)], pfx) {
				break
			}
			stale = append(stale, append([]byte(nil), k...))
		}
		iterErr := iter.Error()
		_ = iter.Close()
		if iterErr != nil {
			return iterErr
		}
		for _, k := range stale {
			if err := del(k); err != nil {
				return err
			}
		}
	}
	if err := b.db.Apply(batch, pebble.Sync); err != nil {
		return fmt.Errorf("state: pebble commit: %w", err)
	}
	return nil
}

func (b *PebbleBackend) close() error {
	if b.closed {
		return nil
	}
	b.closed = true
	return b.db.Close()
}
