package tvm

import (
	"bytes"
	"errors"
	"maps"
	"slices"
	"testing"

	"github.com/holiman/uint256"
)

type slot struct {
	addr TronAddr
	key  Hash
}

type tokenKey struct {
	addr TronAddr
	id   int64
}

type mockAccount struct {
	balance  int64
	contract bool
	meta     ContractMeta
	code     []byte
}

type world struct {
	accounts  map[TronAddr]mockAccount
	storage   map[slot]Hash
	transient map[slot]Hash
	tokens    map[tokenKey]int64
	logs      []Log
	calls     []string // staking hooks, journaled like any write
}

func (w world) clone() world {
	return world{
		accounts: maps.Clone(w.accounts), storage: maps.Clone(w.storage),
		transient: maps.Clone(w.transient), tokens: maps.Clone(w.tokens),
		logs: slices.Clone(w.logs), calls: slices.Clone(w.calls),
	}
}

type mockState struct {
	world
	snaps []world

	assets      map[int64]bool
	permission  *Permission
	hookErr     error
	withdrawn   int64
	noDestruct  bool
	votes       []Vote
	factor      int64
	usage       map[TronAddr]int64
	beneficiary TronAddr
}

func newMockState() *mockState {
	return &mockState{
		world: world{
			accounts: map[TronAddr]mockAccount{}, storage: map[slot]Hash{},
			transient: map[slot]Hash{}, tokens: map[tokenKey]int64{},
		},
		assets: map[int64]bool{}, factor: factorDecimal, usage: map[TronAddr]int64{},
	}
}

func (m *mockState) edit(a TronAddr, fn func(*mockAccount)) {
	acc := m.accounts[a]
	fn(&acc)
	m.accounts[a] = acc
}

func (m *mockState) deploy(a TronAddr, code []byte) {
	m.accounts[a] = mockAccount{contract: true, code: code}
}

func (m *mockState) Exist(a TronAddr) bool        { _, ok := m.accounts[a]; return ok }
func (m *mockState) CreateAccount(a TronAddr)     { m.accounts[a] = mockAccount{} }
func (m *mockState) GetBalance(a TronAddr) int64  { return m.accounts[a].balance }
func (m *mockState) IsContract(a TronAddr) bool   { return m.accounts[a].contract }
func (m *mockState) GetCode(a TronAddr) []byte    { return m.accounts[a].code }
func (m *mockState) GetCodeHash(a TronAddr) Hash  { return Keccak256(m.accounts[a].code) }
func (m *mockState) ContractVersion(TronAddr) int { return 0 }
func (m *mockState) AddBalance(a TronAddr, v int64) {
	m.edit(a, func(acc *mockAccount) { acc.balance += v })
}
func (m *mockState) SetCode(a TronAddr, code []byte) {
	m.edit(a, func(acc *mockAccount) { acc.code = code })
}
func (m *mockState) CreateContract(a TronAddr, meta ContractMeta) {
	m.edit(a, func(acc *mockAccount) { acc.contract, acc.meta = true, meta })
}
func (m *mockState) GetPermission(TronAddr, int32) (Permission, bool) {
	if m.permission == nil {
		return Permission{}, false
	}
	return *m.permission, true
}

func (m *mockState) GetState(a TronAddr, k Hash) (Hash, bool) {
	v, ok := m.storage[slot{a, k}]
	return v, ok
}
func (m *mockState) SetState(a TronAddr, k, v Hash)            { m.storage[slot{a, k}] = v }
func (m *mockState) GetTransientState(a TronAddr, k Hash) Hash { return m.transient[slot{a, k}] }
func (m *mockState) SetTransientState(a TronAddr, k, v Hash)   { m.transient[slot{a, k}] = v }

func (m *mockState) CanSelfDestruct(TronAddr) bool { return !m.noDestruct }
func (m *mockState) SelfDestruct(owner, to TronAddr) (int64, error) {
	m.beneficiary = to
	balance := m.GetBalance(owner)
	m.AddBalance(owner, -balance)
	m.AddBalance(to, balance)
	return m.withdrawn, m.hookErr
}

func (m *mockState) TokenExists(id int64) bool                  { return m.assets[id] }
func (m *mockState) GetTokenBalance(a TronAddr, id int64) int64 { return m.tokens[tokenKey{a, id}] }
func (m *mockState) AddTokenBalance(a TronAddr, id, v int64)    { m.tokens[tokenKey{a, id}] += v }

// hook records the call before failing, so tests see that failures roll back.
func (m *mockState) hook(name string) error {
	m.calls = append(m.calls, name)
	return m.hookErr
}

func (m *mockState) Unfreeze(TronAddr, TronAddr, ResourceType) error { return m.hook("unfreeze") }
func (m *mockState) FreezeExpireTime(TronAddr, TronAddr, ResourceType) int64 {
	return 5_000
}
func (m *mockState) FreezeBalanceV2(TronAddr, int64, ResourceType) error { return m.hook("freezeV2") }
func (m *mockState) UnfreezeBalanceV2(TronAddr, int64, ResourceType) (int64, error) {
	return m.withdrawn, m.hook("unfreezeV2")
}
func (m *mockState) CancelAllUnfreezeV2(TronAddr) (int64, error) {
	return m.withdrawn, m.hook("cancelAll")
}
func (m *mockState) WithdrawExpireUnfreeze(TronAddr) (int64, error) {
	return 11, m.hook("withdrawExpire")
}
func (m *mockState) DelegateResource(TronAddr, TronAddr, int64, ResourceType) error {
	return m.hook("delegate")
}
func (m *mockState) UnDelegateResource(TronAddr, TronAddr, int64, ResourceType) error {
	return m.hook("undelegate")
}
func (m *mockState) VoteWitness(_ TronAddr, v []Vote) error {
	m.votes = v
	return m.hook("vote")
}
func (m *mockState) WithdrawReward(TronAddr) (int64, error) { return 22, m.hook("reward") }

func (m *mockState) RewardBalance(TronAddr) int64                       { return 101 }
func (m *mockState) IsSRCandidate(TronAddr) bool                        { return true }
func (m *mockState) VoteCount(TronAddr, TronAddr) int64                 { return 102 }
func (m *mockState) UsedVoteCount(TronAddr) int64                       { return 103 }
func (m *mockState) ReceivedVoteCount(TronAddr) int64                   { return 104 }
func (m *mockState) TotalVoteCount(TronAddr) int64                      { return 105 }
func (m *mockState) AvailableUnfreezeV2Size(TronAddr) int64             { return 106 }
func (m *mockState) UnfreezableBalanceV2(TronAddr, int64) int64         { return 107 }
func (m *mockState) ExpireUnfreezeBalanceV2(_ TronAddr, ms int64) int64 { return ms }
func (m *mockState) DelegatableResource(TronAddr, int64) int64          { return 108 }
func (m *mockState) ResourceV2(TronAddr, TronAddr, int64) int64         { return 109 }
func (m *mockState) CheckUnDelegateResource(TronAddr, int64, int64) (int64, int64, int64) {
	return 1, 2, 3
}
func (m *mockState) ResourceUsage(TronAddr, int64) (int64, int64) { return 4, 5 }
func (m *mockState) TotalResource(TronAddr, int64) int64          { return 110 }
func (m *mockState) TotalDelegatedResource(TronAddr, int64) int64 { return 111 }
func (m *mockState) TotalAcquiredResource(TronAddr, int64) int64  { return 112 }

func (m *mockState) EnergyFactor(TronAddr) int64        { return m.factor }
func (m *mockState) AddEnergyUsage(a TronAddr, n int64) { m.usage[a] += n }

func (m *mockState) Snapshot() int {
	m.snaps = append(m.snaps, m.world.clone())
	return len(m.snaps) - 1
}
func (m *mockState) RevertToSnapshot(i int) { m.world, m.snaps = m.snaps[i], m.snaps[:i] }
func (m *mockState) AddLog(l Log)           { m.logs = append(m.logs, l) }
func (m *mockState) Error() error           { return nil }

type mockChain struct{}

func (mockChain) BlockNumber() uint64          { return 1000 }
func (mockChain) BlockTimestamp() int64        { return 1_700_000_000_123 }
func (mockChain) Coinbase() TronAddr           { return testAddr(0xcb) }
func (mockChain) BlockHash(n uint64) Hash      { return Hash{31: byte(n)} }
func (mockChain) ChainID() uint64              { return 728126428 }
func (mockChain) EnergyFee() int64             { return 210 }
func (mockChain) ChainParameter(c int64) int64 { return c * 10 }

func testAddr(b byte) TronAddr {
	var a EVMAddr
	for i := range a {
		a[i] = b
	}
	return a.Tron()
}

var (
	owner    = testAddr(0xaa)
	other    = testAddr(0xbb)
	contract = testAddr(0xcc)
	callee   = testAddr(0xdd)
	txID     = Hash(bytes.Repeat([]byte{0x11}, 32))
)

const testEnergy = 10_000_000

// asm concatenates opcodes (int) and push operands.
func asm(parts ...any) []byte {
	var out []byte
	push := func(b []byte) {
		if len(b) == 0 {
			out = append(out, PUSH0)
			return
		}
		out = append(append(out, byte(PUSH1+len(b)-1)), b...)
	}
	for _, p := range parts {
		switch v := p.(type) {
		case int:
			out = append(out, byte(v))
		case []byte:
			out = append(out, v...)
		case n:
			push(uint256.NewInt(uint64(v)).Bytes())
		case TronAddr:
			push(v[1:])
		case Hash:
			push(v[:])
		default:
			panic("asm: bad operand")
		}
	}
	return out
}

// n is a numeric push operand, distinct from an opcode.
type n uint64

// returnTop stores the top word and returns it.
var returnTop = asm(n(0), MSTORE, n(32), n(0), RETURN)

type env struct {
	t     *testing.T
	state *mockState
	cfg   Config
}

func newEnv(t *testing.T) *env {
	s := newMockState()
	s.accounts[owner] = mockAccount{balance: 1_000_000}
	return &env{t: t, state: s, cfg: DefaultConfig()}
}

func (e *env) evm() *EVM { return New(e.state, mockChain{}, e.cfg, TxContext{TxID: txID}) }

func (e *env) call(msg Message) Result {
	if msg.Caller == (TronAddr{}) {
		msg.Caller = owner
	}
	if msg.To == (TronAddr{}) {
		msg.To = contract
	}
	if msg.EnergyLimit == 0 {
		msg.EnergyLimit = testEnergy
	}
	return e.evm().Call(msg)
}

// run deploys code at the test contract and calls it.
func (e *env) run(code []byte) Result {
	old := e.state.accounts[contract]
	e.state.deploy(contract, code)
	e.state.edit(contract, func(a *mockAccount) { a.balance = old.balance })
	return e.call(Message{})
}

// word runs code followed by returnTop and returns the resulting word.
func (e *env) word(code ...any) Hash {
	e.t.Helper()
	res := e.run(append(asm(code...), returnTop...))
	if res.Err != nil {
		e.t.Fatalf("execution failed: %v", res.Err)
	}
	return Hash(res.ReturnData)
}

func num(v uint64) Hash { return uint256.NewInt(v).Bytes32() }

func addrHashWord(a TronAddr) Hash { w := addrWord(a); return w.Bytes32() }

func fullHashWord(a TronAddr) Hash { w := fullAddrWord(a); return w.Bytes32() }

func wantErr(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("error = %v, want %v", got, want)
	}
}

func eq[T comparable](t *testing.T, name string, got, want T) {
	t.Helper()
	if got != want {
		t.Errorf("%s = %v, want %v", name, got, want)
	}
}
