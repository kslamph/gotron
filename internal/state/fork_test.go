package state

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/kslamph/gotron/internal/forkfetch"
	"github.com/kslamph/gotron/internal/tvm"
)

// --- mock upstreams implementing forkfetch interfaces in-process ---

const (
	mockGenesisTs = int64(1_600_000_000_000)
	mockHeadNum   = uint64(1000)
)

var mockGenesisID = forkfetch.Hash{28: 0xcd, 29: 0x86, 30: 0x90, 31: 0xdc}

func mockHeadTS() int64 { return mockGenesisTs + int64(mockHeadNum)*3000 }

type mockNative struct {
	mu           sync.Mutex
	accounts     map[forkfetch.Address]*forkfetch.Account
	contracts    map[forkfetch.Address]*forkfetch.Contract
	assets       map[string]*forkfetch.AssetIssue
	params       forkfetch.ChainParameters
	accountErr   error
	contractErr  error
	accountCalls int
}

func (m *mockNative) Account(_ context.Context, a forkfetch.Address) (*forkfetch.Account, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.accountCalls++
	if m.accountErr != nil {
		return nil, m.accountErr
	}
	acc, ok := m.accounts[a]
	if !ok {
		return nil, forkfetch.ErrNotFound
	}
	return acc, nil
}

func (m *mockNative) Contract(_ context.Context, a forkfetch.Address) (*forkfetch.Contract, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.contractErr != nil {
		return nil, m.contractErr
	}
	c, ok := m.contracts[a]
	if !ok {
		return nil, forkfetch.ErrNotFound
	}
	return c, nil
}

func (m *mockNative) AssetIssue(_ context.Context, id string) (*forkfetch.AssetIssue, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.assets[id]
	if !ok {
		return nil, forkfetch.ErrNotFound
	}
	return a, nil
}

func (m *mockNative) ChainParameters(_ context.Context) (forkfetch.ChainParameters, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(forkfetch.ChainParameters, len(m.params))
	for k, v := range m.params {
		out[k] = v
	}
	return out, nil
}

func (m *mockNative) NowBlock(_ context.Context) (*forkfetch.BlockHeader, error) {
	return &forkfetch.BlockHeader{Number: mockHeadNum, ID: forkfetch.Hash{31: 7}, Timestamp: mockHeadTS()}, nil
}

func (m *mockNative) BlockByNum(_ context.Context, n uint64) (*forkfetch.BlockHeader, error) {
	if n == 0 {
		return &forkfetch.BlockHeader{Number: 0, ID: mockGenesisID, Timestamp: mockGenesisTs}, nil
	}
	if n == mockHeadNum {
		return &forkfetch.BlockHeader{Number: mockHeadNum, ID: forkfetch.Hash{31: 7}, Timestamp: mockHeadTS()}, nil
	}
	return nil, forkfetch.ErrNotFound
}

type mockStorage struct {
	mu    sync.Mutex
	slots map[string]forkfetch.Hash
	calls int
	err   error
}

func slotKeyOf(a TronAddr, s Hash) string {
	return fmt.Sprintf("%x/%x", a[:], s[:])
}

func (m *mockStorage) StorageAt(_ context.Context, a forkfetch.Address, s forkfetch.Hash) (forkfetch.Hash, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	if m.err != nil {
		return forkfetch.Hash{}, m.err
	}
	return m.slots[slotKeyOf(TronAddr(a), Hash(s))], nil
}

func (m *mockStorage) BlockHash(_ context.Context, n uint64) (forkfetch.Hash, error) {
	if n == 0 {
		return mockGenesisID, nil
	}
	return forkfetch.Hash{31: 7}, nil
}

func (m *mockStorage) callCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

func (m *mockStorage) setErr(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.err = err
}

func faAddr(a TronAddr) forkfetch.Address { return forkfetch.Address(a) }

func newMockFetcher(t *testing.T, native *mockNative, storage *mockStorage) *forkfetch.Fetcher {
	t.Helper()
	f, err := forkfetch.New(context.Background(), forkfetch.Config{Native: native, Storage: storage})
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func baseMock() (*mockNative, *mockStorage) {
	owner, contract := addr(0xaa), addr(0xcc)
	native := &mockNative{
		accounts: map[forkfetch.Address]*forkfetch.Account{
			faAddr(owner): {
				Address:  faAddr(owner),
				Balance:  90_000_000,
				AssetV2:  forkfetch.Int64Map{"1000001": 7},
				FrozenV2: []forkfetch.FreezeV2{{Amount: 5_000_000}, {Type: "ENERGY", Amount: 6_000_000}},
				NetUsage: 12345,
				OwnerPermission: &forkfetch.Permission{
					Threshold: 1,
					Keys:      []forkfetch.PermissionKey{{Address: faAddr(owner), Weight: 1}},
				},
				ActivePermissions: []forkfetch.Permission{{
					Type: "Active", ID: 2, Threshold: 1,
					Operations: forkfetch.HexBytes{0x7f, 0xff},
					Keys:       []forkfetch.PermissionKey{{Address: faAddr(owner), Weight: 1}},
				}},
				Resource: forkfetch.AccountResource{EnergyUsage: 999},
			},
			faAddr(contract): {
				Address: faAddr(contract),
				Type:    "Contract",
				Balance: 555,
			},
		},
		contracts: map[forkfetch.Address]*forkfetch.Contract{
			faAddr(contract): {Address: faAddr(contract), OriginAddress: faAddr(owner), RuntimeCode: []byte{0x60}, ConsumeUserResourcePercent: 100},
		},
		assets: map[string]*forkfetch.AssetIssue{
			"1000001": {ID: "1000001", OwnerAddress: faAddr(owner), TotalSupply: 10},
		},
		params: forkfetch.ChainParameters{"getEnergyFee": 100, "unfreezeDelayDays": 14},
	}
	storage := &mockStorage{slots: map[string]forkfetch.Hash{}}
	return native, storage
}

func TestForkAccountImport(t *testing.T) {
	native, storage := baseMock()
	f := newMockFetcher(t, native, storage)
	s := NewFork(f, Options{})
	owner := addr(0xaa)
	if got := s.GetBalance(owner); got != 90_000_000 {
		t.Fatalf("balance %d", got)
	}
	if got := s.GetTokenBalance(owner, 1000001); got != 7 {
		t.Fatalf("token balance %d", got)
	}
	if got := s.UnfreezableBalanceV2(owner, 0); got != 5_000_000 {
		t.Fatalf("frozenV2 BW %d", got)
	}
	if got := s.UnfreezableBalanceV2(owner, 1); got != 6_000_000 {
		t.Fatalf("frozenV2 Energy %d", got)
	}
	perm, ok := s.GetPermission(owner, 0)
	if !ok || len(perm.Keys) != 1 || perm.Keys[0].Address != owner {
		t.Fatalf("owner perm %+v ok=%v", perm, ok)
	}
	perms, ok := s.GetPermissions(owner)
	if !ok || len(perms.Active) != 1 || len(perms.Active[0].Operations) != 2 || perms.Active[0].Operations[0] != 0x7f {
		t.Fatalf("active perms %+v ok=%v", perms, ok)
	}
	out := s.ExportAccountProto(owner)
	if out == nil {
		t.Fatal("export nil")
	}
	// latest consume slots pinned to fork head slot (1000), not upstream ms
	if out.LatestConsumeTime != 1000 || out.AccountResource.LatestConsumeTimeForEnergy != 1000 {
		t.Fatalf("consume slots net=%d energy=%d want 1000", out.LatestConsumeTime, out.AccountResource.LatestConsumeTimeForEnergy)
	}
	if out.AccountResource.EnergyUsage != 999 {
		t.Fatalf("energy usage %d", out.AccountResource.EnergyUsage)
	}
	if s.Error() != nil {
		t.Fatalf("unexpected sticky error: %v", s.Error())
	}
	// seeded block context from fetcher headers
	if got := s.BlockNumber(); got != mockHeadNum {
		t.Fatalf("block number %d", got)
	}
	if got := s.ChainID(); got != 0xcd8690dc {
		t.Fatalf("chain id %#x", got)
	}
	if got := s.EnergyFee(); got != 100 {
		t.Fatalf("energy fee from params %d want 100", got)
	}
	// absent account: no sticky error
	missing := addr(0xee)
	if s.Exist(missing) {
		t.Fatal("missing account exists")
	}
	if s.Error() != nil {
		t.Fatalf("absent account must not set sticky error: %v", s.Error())
	}
	// remote asset
	if !s.TokenExists(1000001) {
		t.Fatal("remote asset must exist")
	}
	if s.TokenExists(2000001) {
		t.Fatal("absent asset must not exist")
	}
	if s.Error() != nil {
		t.Fatalf("absent asset sticky error: %v", s.Error())
	}
}

func TestForkStorageAndStickyError(t *testing.T) {
	native, storage := baseMock()
	contract := addr(0xcc)
	slot := hashWord(7)
	storage.slots[slotKeyOf(contract, slot)] = forkfetch.Hash(hashWord(6))
	f := newMockFetcher(t, native, storage)
	s := NewFork(f, Options{})
	v, exists := s.GetState(contract, slot)
	if !exists || v != hashWord(6) {
		t.Fatalf("remote slot = %v exists=%v", v, exists)
	}
	// unset remote slot: zero word reported as no row (documented fork limit)
	if _, exists := s.GetState(contract, hashWord(8)); exists {
		t.Fatal("unset remote slot must report exists=false")
	}
	// writes stay in overlay; upstream unchanged
	s.SetState(contract, slot, hashWord(9))
	if got, _ := s.GetState(contract, slot); got != hashWord(9) {
		t.Fatalf("overlay slot %v", got)
	}
	storage.mu.Lock()
	up := storage.slots[slotKeyOf(contract, slot)]
	storage.mu.Unlock()
	if up != forkfetch.Hash(hashWord(6)) {
		t.Fatalf("upstream slot mutated to %v", up)
	}
	// snapshot revert restores remote-backed value
	snap := s.Snapshot()
	s.SetState(contract, slot, hashWord(10))
	s.RevertToSnapshot(snap)
	if got, _ := s.GetState(contract, slot); got != hashWord(9) {
		t.Fatalf("slot after revert %v want 9", got)
	}
	// zero write on a remote slot keeps exists=true in overlay
	s.SetState(contract, hashWord(8), Hash{})
	if _, exists := s.GetState(contract, hashWord(8)); !exists {
		t.Fatal("local zero write must exist")
	}
	// sticky error: fresh fetcher/state whose storage upstream fails
	storage.setErr(errors.New("mock storage down"))
	s2 := NewFork(newMockFetcher(t, native, storage), Options{})
	// native contract must be present for GetState to reach storage
	native.mu.Lock()
	native.contracts[faAddr(contract)] = &forkfetch.Contract{Address: faAddr(contract), RuntimeCode: []byte{0x60}}
	native.mu.Unlock()
	if _, exists := s2.GetState(contract, slot); exists {
		t.Fatal("failed storage read must not report exists")
	}
	if s2.Error() == nil || !strings.Contains(s2.Error().Error(), "mock storage down") {
		t.Fatalf("sticky error = %v", s2.Error())
	}
	s2.ClearError()
	if s2.Error() != nil {
		t.Fatal("ClearError failed")
	}
}

func TestForkCreatedLocallyNoRemoteStorage(t *testing.T) {
	native, storage := baseMock()
	f := newMockFetcher(t, native, storage)
	s := NewFork(f, Options{})
	local := addr(0xdd)
	s.CreateContract(local, tvm.ContractMeta{Origin: addr(0xaa)})
	before := storage.callCount()
	if _, exists := s.GetState(local, hashWord(1)); exists {
		t.Fatal("local contract slot must not exist")
	}
	s.SetState(local, hashWord(1), Hash{})
	if _, exists := s.GetState(local, hashWord(1)); !exists {
		t.Fatal("local zero write must exist")
	}
	if got := storage.callCount(); got != before {
		t.Fatalf("remote storage calls %d -> %d, want none", before, got)
	}
}

func TestForkFetchFailureStickyOnAccount(t *testing.T) {
	native, storage := baseMock()
	native.mu.Lock()
	native.accountErr = errors.New("mock account down")
	native.mu.Unlock()
	f := newMockFetcher(t, native, storage)
	s := NewFork(f, Options{})
	if s.Exist(addr(0xaa)) {
		t.Fatal("failed account fetch must report not-exist (with sticky error)")
	}
	if s.Error() == nil || !strings.Contains(s.Error().Error(), "mock account down") {
		t.Fatalf("sticky = %v", s.Error())
	}
	if got := s.GetBalance(addr(0xaa)); got != 0 {
		t.Fatalf("balance on failure %d want 0 (error reported via Error())", got)
	}
}

func TestForkDeleteAndWitnessOverlay(t *testing.T) {
	native, storage := baseMock()
	owner := addr(0xaa)
	// make owner a witness remotely
	native.mu.Lock()
	acc := native.accounts[faAddr(owner)]
	acc.IsWitness = true
	native.mu.Unlock()
	f := newMockFetcher(t, native, storage)
	s := NewFork(f, Options{})
	if !s.IsSRCandidate(owner) {
		t.Fatal("remote witness must be a candidate")
	}
	snap := s.Snapshot()
	s.DeleteAccount(owner)
	if s.Exist(owner) {
		t.Fatal("deleted overlay account must not exist")
	}
	s.RevertToSnapshot(snap)
	if !s.Exist(owner) {
		t.Fatal("revert must restore remote-backed account")
	}
}
