package state

import (
	"testing"

	"github.com/kslamph/gotron/internal/tvm"
)

func addr(b byte) TronAddr {
	var a tvm.EVMAddr
	for i := range a {
		a[i] = b
	}
	return a.Tron()
}

func hashWord(v byte) Hash {
	var h Hash
	h[31] = v
	return h
}

func TestBasicAccountsAndSnapshot(t *testing.T) {
	s := NewMem(Options{BlockTimestampMs: 1_700_000_000_000})
	a := addr(0xaa)
	if s.Exist(a) {
		t.Fatal("account should not exist")
	}
	s.CreateAccount(a)
	if !s.Exist(a) {
		t.Fatal("account should exist after CreateAccount")
	}
	perm, ok := s.GetPermission(a, 0)
	if !ok || perm.Threshold != 1 || len(perm.Keys) != 1 || perm.Keys[0].Address != a || perm.Keys[0].Weight != 1 {
		t.Fatalf("owner perm = %+v ok=%v", perm, ok)
	}
	if _, ok := s.GetPermission(a, 2); !ok {
		t.Fatal("default active permission missing")
	}
	s.AddBalance(a, 500)
	snap := s.Snapshot()
	s.AddBalance(a, -200)
	if got := s.GetBalance(a); got != 300 {
		t.Fatalf("balance = %d want 300", got)
	}
	s.RevertToSnapshot(snap)
	if got := s.GetBalance(a); got != 500 {
		t.Fatalf("balance after revert = %d want 500", got)
	}
	// nested snapshots
	s1 := s.Snapshot()
	s.AddBalance(a, 1)
	s2 := s.Snapshot()
	s.AddBalance(a, 10)
	s.RevertToSnapshot(s2)
	if got := s.GetBalance(a); got != 501 {
		t.Fatalf("nested balance = %d want 501", got)
	}
	s.RevertToSnapshot(s1)
	if got := s.GetBalance(a); got != 500 {
		t.Fatalf("outer balance = %d want 500", got)
	}
}

func TestStorageExistenceAndTransient(t *testing.T) {
	s := NewMem(Options{BlockTimestampMs: 1_700_000_000_000})
	a := addr(0xbb)
	s.CreateAccount(a)
	s.CreateContract(a, tvm.ContractMeta{Origin: a})
	if !s.IsContract(a) {
		t.Fatal("IsContract false right after CreateContract")
	}
	slot := hashWord(7)
	if _, exists := s.GetState(a, slot); exists {
		t.Fatal("slot should not exist initially")
	}
	snap := s.Snapshot()
	s.SetState(a, slot, Hash{}) // zero write keeps the row
	if v, exists := s.GetState(a, slot); !exists || v != (Hash{}) {
		t.Fatalf("zero slot = %v exists=%v", v, exists)
	}
	s.SetTransientState(a, slot, hashWord(9))
	if got := s.GetTransientState(a, slot); got != hashWord(9) {
		t.Fatalf("transient = %v", got)
	}
	s.RevertToSnapshot(snap)
	if _, exists := s.GetState(a, slot); exists {
		t.Fatal("slot should not exist after revert")
	}
	if got := s.GetTransientState(a, slot); got != (Hash{}) {
		t.Fatalf("transient after revert = %v", got)
	}
	// missing account
	missing := addr(0xcc)
	if _, exists := s.GetState(missing, slot); exists {
		t.Fatal("missing account slot must not exist")
	}
}

func TestLogsJournaledAndTxLifecycle(t *testing.T) {
	s := NewMem(Options{})
	a := addr(0xdd)
	s.CreateAccount(a)
	s.BeginTx(Hash{1}, 123_000)
	snap := s.Snapshot()
	s.AddLog(tvm.Log{Address: a, Topics: []Hash{hashWord(1)}, Data: []byte{1}})
	if len(s.Logs()) != 1 {
		t.Fatalf("logs = %d", len(s.Logs()))
	}
	s.RevertToSnapshot(snap)
	if len(s.Logs()) != 0 {
		t.Fatalf("logs after revert = %d", len(s.Logs()))
	}
	s.AddLog(tvm.Log{Address: a})
	s.SetTransientState(a, hashWord(1), hashWord(2))
	s.EndTx()
	if len(s.Logs()) != 1 {
		t.Fatalf("logs retained after EndTx = %d", len(s.Logs()))
	}
	if s.GetTransientState(a, hashWord(1)) != (Hash{}) {
		t.Fatal("transient must be cleared at EndTx")
	}
	s.BeginTx(Hash{2}, 124_000)
	if len(s.Logs()) != 0 {
		t.Fatalf("logs cleared at BeginTx = %d", len(s.Logs()))
	}
}
