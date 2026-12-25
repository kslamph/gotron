package backend

import (
	"bytes"
	"context"
	"slices"
	"sync"

	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
)

// FakeBackend is a deterministic in-memory Backend for gateway tests. Create
// it with NewFakeBackend (the zero value has no bus), seed the exported fields before use; reads are served from them and missing
// keys are ErrNotFound. Fail injects an error by method name, and the Func
// fields replace a method's behaviour. Returned messages are clones.
//
// Methods are safe for concurrent use; to change seeded data while the fake
// is in use, edit entries inside Update. Do not replace a whole map then.
type FakeBackend struct {
	BusStreams

	ModeValue    Mode
	ChainIDValue uint64
	GenesisID    tron.BlockID

	Info   *core.NodeInfo
	Params []*core.ChainParameters_ChainParameter
	Nodes  []*api.Node

	Blocks      []*core.Block // ascending, contiguous heights
	SolidHeight int64
	Txs         map[tron.TxID]*core.Transaction
	Infos       map[tron.TxID]*core.TransactionInfo

	Accounts         map[tron.Address]*core.Account
	Resources        map[tron.Address]*api.AccountResourceMessage
	Nets             map[tron.Address]*api.AccountNetMessage
	Delegated        map[[2]tron.Address]*api.DelegatedResourceList
	DelegatedIndex   map[tron.Address]*core.DelegatedResourceAccountIndex
	CanDelegate      map[tron.Address]int64
	UnfreezeCount    map[tron.Address]int64
	WithdrawAmount   map[tron.Address]int64
	Contracts        map[tron.Address]*core.SmartContract
	ContractInfos    map[tron.Address]*core.SmartContractDataWrapper
	Storage          map[tron.Address]map[tron.Hash]tron.Hash
	Assets           []*core.AssetIssueContract
	Witnesses        []*core.Witness
	Proposals        []*core.Proposal
	Rewards          map[tron.Address]int64
	Brokerages       map[tron.Address]int64
	Logs             []eventbus.ContractLogEvent
	AdminControl     AdminBackend // nil means Admin is unavailable
	Fail             map[string]error
	CreateFunc       func(context.Context, core.Transaction_Contract_ContractType, proto.Message, BuildTxOpts) (*core.Transaction, tron.TxID, error)
	ConstantFunc     func(context.Context, *core.TriggerSmartContract, CallOpts) (*SimResult, error)
	BroadcastFunc    func(context.Context, *core.Transaction) (*BroadcastResult, error)
	SignWeightFunc   func(context.Context, *core.Transaction) (*api.TransactionSignWeight, error)
	ApprovedListFunc func(context.Context, *core.Transaction) (*api.TransactionApprovedList, error)

	mu        sync.Mutex
	calls     []string
	broadcast []*core.Transaction
}

var _ Backend = (*FakeBackend)(nil)

// NewFakeBackend returns a fake with one genesis block and a live bus; close
// it with Events().Close().
func NewFakeBackend(mode Mode) *FakeBackend {
	genesis := &core.Block{BlockHeader: &core.BlockHeader{RawData: &core.BlockHeaderRaw{Timestamp: 1_700_000_000_000}}}
	id, _ := tronjson.BlockID(genesis.BlockHeader) // a fixed header cannot fail to marshal
	return &FakeBackend{
		BusStreams: BusStreams{Bus: eventbus.New(eventbus.Config{})},
		ModeValue:  mode, ChainIDValue: 3448148188, GenesisID: id,
		Info:   &core.NodeInfo{},
		Blocks: []*core.Block{genesis},
		Txs:    map[tron.TxID]*core.Transaction{}, Infos: map[tron.TxID]*core.TransactionInfo{},
		Accounts:       map[tron.Address]*core.Account{},
		Resources:      map[tron.Address]*api.AccountResourceMessage{},
		Nets:           map[tron.Address]*api.AccountNetMessage{},
		Delegated:      map[[2]tron.Address]*api.DelegatedResourceList{},
		DelegatedIndex: map[tron.Address]*core.DelegatedResourceAccountIndex{},
		CanDelegate:    map[tron.Address]int64{}, UnfreezeCount: map[tron.Address]int64{},
		WithdrawAmount: map[tron.Address]int64{},
		Contracts:      map[tron.Address]*core.SmartContract{},
		ContractInfos:  map[tron.Address]*core.SmartContractDataWrapper{},
		Storage:        map[tron.Address]map[tron.Hash]tron.Hash{},
		Rewards:        map[tron.Address]int64{}, Brokerages: map[tron.Address]int64{},
		Fail: map[string]error{},
	}
}

// Update runs fn with the fake locked, for changing seeded data.
func (f *FakeBackend) Update(fn func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn()
}

// Calls returns the method names called so far.
func (f *FakeBackend) Calls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

// Broadcasts returns the submitted transactions.
func (f *FakeBackend) Broadcasts() []*core.Transaction {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.broadcast)
}

// enter records the call and locks. The caller must unlock.
func (f *FakeBackend) enter(ctx context.Context, method string) error {
	f.mu.Lock()
	f.calls = append(f.calls, method)
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	return f.Fail[method]
}

func clone[T proto.Message](m T) T { return proto.Clone(m).(T) }

func cloneAll[T proto.Message](in []T) []T {
	out := make([]T, len(in))
	for i, m := range in {
		out[i] = clone(m)
	}
	return out
}

func found[K comparable, T proto.Message](f *FakeBackend, ctx context.Context, method string, m map[K]T, key K) (T, error) {
	var zero T
	defer f.mu.Unlock()
	if err := f.enter(ctx, method); err != nil {
		return zero, err
	}
	v, ok := m[key]
	if !ok {
		return zero, Errorf(ErrNotFound, "%s", method)
	}
	return clone(v), nil
}

func number[K comparable](f *FakeBackend, ctx context.Context, method string, m map[K]int64, key K) (int64, error) {
	defer f.mu.Unlock()
	if err := f.enter(ctx, method); err != nil {
		return 0, err
	}
	return m[key], nil
}

func list[T proto.Message](f *FakeBackend, ctx context.Context, method string, in *[]T) ([]T, error) {
	defer f.mu.Unlock()
	if err := f.enter(ctx, method); err != nil {
		return nil, err
	}
	return cloneAll(*in), nil
}

func (f *FakeBackend) Mode() Mode                   { return f.ModeValue }
func (f *FakeBackend) ChainID() uint64              { return f.ChainIDValue }
func (f *FakeBackend) GenesisBlockID() tron.BlockID { return f.GenesisID }

func (f *FakeBackend) Admin() (AdminBackend, bool) {
	if f.AdminControl == nil || f.ModeValue == ModeFollower {
		return nil, false
	}
	return f.AdminControl, true
}

func (f *FakeBackend) NodeInfo(ctx context.Context) (*core.NodeInfo, error) {
	defer f.mu.Unlock()
	if err := f.enter(ctx, "NodeInfo"); err != nil {
		return nil, err
	}
	return clone(f.Info), nil
}

func (f *FakeBackend) ChainParameters(ctx context.Context) ([]*core.ChainParameters_ChainParameter, error) {
	return list(f, ctx, "ChainParameters", &f.Params)
}

// PriceHistory computes from Params and Blocks, for either view.
func (f *FakeBackend) PriceHistory(ctx context.Context, kind PriceKind, _ bool) (string, error) {
	err := f.enter(ctx, "PriceHistory")
	f.mu.Unlock()
	if err != nil {
		return "", err
	}
	return HeadPrices(ctx, f, kind.ParamKeys()...)
}

func (f *FakeBackend) ListNodes(ctx context.Context) ([]*api.Node, error) {
	return list(f, ctx, "ListNodes", &f.Nodes)
}

func height(b *core.Block) int64 { return b.GetBlockHeader().GetRawData().GetNumber() }

// blockLocked returns the block at num within the chosen view.
func (f *FakeBackend) blockLocked(num int64, solid bool) (*core.Block, error) {
	for _, b := range f.Blocks {
		if height(b) == num && (!solid || num <= f.SolidHeight) {
			return clone(b), nil
		}
	}
	return nil, Errorf(ErrNotFound, "block %d", num)
}

func (f *FakeBackend) NowBlock(ctx context.Context, solid bool) (*core.Block, error) {
	defer f.mu.Unlock()
	if err := f.enter(ctx, "NowBlock"); err != nil {
		return nil, err
	}
	if len(f.Blocks) == 0 {
		return nil, Errorf(ErrNotFound, "no blocks")
	}
	num := height(f.Blocks[len(f.Blocks)-1])
	if solid {
		num = f.SolidHeight
	}
	return f.blockLocked(num, solid)
}

func (f *FakeBackend) BlockByNum(ctx context.Context, num int64, solid bool) (*core.Block, error) {
	defer f.mu.Unlock()
	if err := f.enter(ctx, "BlockByNum"); err != nil {
		return nil, err
	}
	return f.blockLocked(num, solid)
}

func (f *FakeBackend) BlockByID(ctx context.Context, id tron.BlockID) (*core.Block, error) {
	defer f.mu.Unlock()
	if err := f.enter(ctx, "BlockByID"); err != nil {
		return nil, err
	}
	for _, b := range f.Blocks {
		if got, err := tronjson.BlockID(b.GetBlockHeader()); err == nil && got == id {
			return clone(b), nil
		}
	}
	return nil, Errorf(ErrNotFound, "block %s", id)
}

func (f *FakeBackend) BlocksByRange(ctx context.Context, start, end int64) ([]*core.Block, error) {
	defer f.mu.Unlock()
	if err := f.enter(ctx, "BlocksByRange"); err != nil {
		return nil, err
	}
	if err := CheckBlockRange(start, end); err != nil {
		return nil, err
	}
	var out []*core.Block
	for _, b := range f.Blocks {
		if n := height(b); n >= start && n < end {
			out = append(out, clone(b))
		}
	}
	return out, nil
}

// solidTxLocked reports whether id has a receipt at or below SolidHeight.
func (f *FakeBackend) solidTxLocked(id tron.TxID) bool {
	i, ok := f.Infos[id]
	return ok && i.BlockNumber <= f.SolidHeight
}

func (f *FakeBackend) TransactionByID(ctx context.Context, id tron.TxID, solid bool) (*core.Transaction, error) {
	defer f.mu.Unlock()
	if err := f.enter(ctx, "TransactionByID"); err != nil {
		return nil, err
	}
	t, ok := f.Txs[id]
	if !ok || solid && !f.solidTxLocked(id) {
		return nil, Errorf(ErrNotFound, "transaction %s", id)
	}
	return clone(t), nil
}

func (f *FakeBackend) TransactionInfoByID(ctx context.Context, id tron.TxID, solid bool) (*core.TransactionInfo, error) {
	defer f.mu.Unlock()
	if err := f.enter(ctx, "TransactionInfoByID"); err != nil {
		return nil, err
	}
	i, ok := f.Infos[id]
	if !ok || solid && !f.solidTxLocked(id) {
		return nil, Errorf(ErrNotFound, "transaction info %s", id)
	}
	return clone(i), nil
}

// TransactionInfosByBlockNum returns receipts ordered by transaction ID.
func (f *FakeBackend) TransactionInfosByBlockNum(ctx context.Context, num int64, solid bool) ([]*core.TransactionInfo, error) {
	defer f.mu.Unlock()
	if err := f.enter(ctx, "TransactionInfosByBlockNum"); err != nil {
		return nil, err
	}
	if solid && num > f.SolidHeight {
		return nil, Errorf(ErrNotFound, "block %d is not solid", num)
	}
	var out []*core.TransactionInfo
	for _, i := range f.Infos {
		if i.BlockNumber == num {
			out = append(out, clone(i))
		}
	}
	slices.SortFunc(out, func(a, b *core.TransactionInfo) int { return slices.Compare(a.Id, b.Id) })
	return out, nil
}

// GetAccount serves the same data for the head and solid views, as do the
// other state reads taking solid.
func (f *FakeBackend) GetAccount(ctx context.Context, a tron.Address, _ bool) (*core.Account, error) {
	return found(f, ctx, "GetAccount", f.Accounts, a)
}

// GetAccountByID scans Accounts for the id, ignoring case.
func (f *FakeBackend) GetAccountByID(ctx context.Context, id []byte, _ bool) (*core.Account, error) {
	defer f.mu.Unlock()
	if err := f.enter(ctx, "GetAccountByID"); err != nil {
		return nil, err
	}
	for _, a := range f.Accounts {
		if len(id) > 0 && bytes.EqualFold(a.GetAccountId(), id) {
			return clone(a), nil
		}
	}
	return nil, Errorf(ErrNotFound, "account id %q", id)
}

func (f *FakeBackend) GetAccountResource(ctx context.Context, a tron.Address) (*api.AccountResourceMessage, error) {
	return found(f, ctx, "GetAccountResource", f.Resources, a)
}

func (f *FakeBackend) GetAccountNet(ctx context.Context, a tron.Address) (*api.AccountNetMessage, error) {
	return found(f, ctx, "GetAccountNet", f.Nets, a)
}

func (f *FakeBackend) GetDelegatedResourceV2(ctx context.Context, from, to tron.Address, _ bool) (*api.DelegatedResourceList, error) {
	return found(f, ctx, "GetDelegatedResourceV2", f.Delegated, [2]tron.Address{from, to})
}

func (f *FakeBackend) GetDelegatedResourceAccountIndexV2(ctx context.Context, a tron.Address, _ bool) (*core.DelegatedResourceAccountIndex, error) {
	return found(f, ctx, "GetDelegatedResourceAccountIndexV2", f.DelegatedIndex, a)
}

func (f *FakeBackend) GetCanDelegatedMaxSize(ctx context.Context, a tron.Address, _ int32, _ bool) (int64, error) {
	return number(f, ctx, "GetCanDelegatedMaxSize", f.CanDelegate, a)
}

func (f *FakeBackend) GetAvailableUnfreezeCount(ctx context.Context, a tron.Address, _ bool) (int64, error) {
	return number(f, ctx, "GetAvailableUnfreezeCount", f.UnfreezeCount, a)
}

func (f *FakeBackend) GetCanWithdrawUnfreezeAmount(ctx context.Context, a tron.Address, _ int64, _ bool) (int64, error) {
	return number(f, ctx, "GetCanWithdrawUnfreezeAmount", f.WithdrawAmount, a)
}

func (f *FakeBackend) GetContract(ctx context.Context, a tron.Address) (*core.SmartContract, error) {
	return found(f, ctx, "GetContract", f.Contracts, a)
}

func (f *FakeBackend) GetContractInfo(ctx context.Context, a tron.Address) (*core.SmartContractDataWrapper, error) {
	return found(f, ctx, "GetContractInfo", f.ContractInfos, a)
}

// GetStorageAt returns zero for unset slots, as a chain does.
func (f *FakeBackend) GetStorageAt(ctx context.Context, a tron.Address, slot tron.Hash) (tron.Hash, error) {
	defer f.mu.Unlock()
	if err := f.enter(ctx, "GetStorageAt"); err != nil {
		return tron.Hash{}, err
	}
	return f.Storage[a][slot], nil
}

func (f *FakeBackend) GetAssetIssueByID(ctx context.Context, id string, _ bool) (*core.AssetIssueContract, error) {
	defer f.mu.Unlock()
	if err := f.enter(ctx, "GetAssetIssueByID"); err != nil {
		return nil, err
	}
	for _, a := range f.Assets {
		if a.Id == id {
			return clone(a), nil
		}
	}
	return nil, Errorf(ErrNotFound, "asset %s", id)
}

func (f *FakeBackend) ListAssetIssues(ctx context.Context, _ bool) ([]*core.AssetIssueContract, error) {
	return list(f, ctx, "ListAssetIssues", &f.Assets)
}

func (f *FakeBackend) ListWitnesses(ctx context.Context, _ bool) ([]*core.Witness, error) {
	return list(f, ctx, "ListWitnesses", &f.Witnesses)
}

func (f *FakeBackend) ListProposals(ctx context.Context) ([]*core.Proposal, error) {
	return list(f, ctx, "ListProposals", &f.Proposals)
}

func (f *FakeBackend) GetProposalByID(ctx context.Context, id int64) (*core.Proposal, error) {
	defer f.mu.Unlock()
	if err := f.enter(ctx, "GetProposalByID"); err != nil {
		return nil, err
	}
	for _, p := range f.Proposals {
		if p.ProposalId == id {
			return clone(p), nil
		}
	}
	return nil, Errorf(ErrNotFound, "proposal %d", id)
}

func (f *FakeBackend) GetReward(ctx context.Context, a tron.Address, _ bool) (int64, error) {
	return number(f, ctx, "GetReward", f.Rewards, a)
}

func (f *FakeBackend) GetBrokerage(ctx context.Context, a tron.Address, _ bool) (int64, error) {
	return number(f, ctx, "GetBrokerage", f.Brokerages, a)
}

// hook records the call and returns the injected error, unlocked, so that
// Func fields may call back into the fake.
func (f *FakeBackend) hook(ctx context.Context, method string) error {
	defer f.mu.Unlock()
	return f.enter(ctx, method)
}

// CreateTransaction references the head block and its timestamp by default.
func (f *FakeBackend) CreateTransaction(ctx context.Context, t core.Transaction_Contract_ContractType, msg proto.Message, opts BuildTxOpts) (*core.Transaction, tron.TxID, error) {
	if err := f.hook(ctx, "CreateTransaction"); err != nil {
		return nil, tron.TxID{}, err
	}
	if f.CreateFunc != nil {
		return f.CreateFunc(ctx, t, msg, opts)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.Blocks) > 0 {
		head := f.Blocks[len(f.Blocks)-1].GetBlockHeader()
		if opts.RefBlockID.IsZero() {
			id, err := tronjson.BlockID(head)
			if err != nil {
				return nil, tron.TxID{}, err
			}
			opts.RefBlockID = id
		}
		if opts.TimestampMs == 0 {
			opts.TimestampMs = head.GetRawData().GetTimestamp()
		}
	}
	return BuildTransaction(t, msg, opts)
}

// TriggerConstantContract succeeds with no output by default.
func (f *FakeBackend) TriggerConstantContract(ctx context.Context, req *core.TriggerSmartContract, opts CallOpts) (*SimResult, error) {
	if err := f.hook(ctx, "TriggerConstantContract"); err != nil {
		return nil, err
	}
	if f.ConstantFunc != nil {
		return f.ConstantFunc(ctx, req, opts)
	}
	return NewSimResult(nil, nil, 0, 0, nil, core.Transaction_Result_SUCCESS, ""), nil
}

func (f *FakeBackend) GetTransactionSignWeight(ctx context.Context, tx *core.Transaction) (*api.TransactionSignWeight, error) {
	if err := f.hook(ctx, "GetTransactionSignWeight"); err != nil {
		return nil, err
	}
	if f.SignWeightFunc != nil {
		return f.SignWeightFunc(ctx, tx)
	}
	return &api.TransactionSignWeight{}, nil
}

func (f *FakeBackend) GetTransactionApprovedList(ctx context.Context, tx *core.Transaction) (*api.TransactionApprovedList, error) {
	if err := f.hook(ctx, "GetTransactionApprovedList"); err != nil {
		return nil, err
	}
	if f.ApprovedListFunc != nil {
		return f.ApprovedListFunc(ctx, tx)
	}
	return &api.TransactionApprovedList{}, nil
}

// BroadcastTransaction accepts each transaction once, without checking
// signatures, and publishes it as pending.
func (f *FakeBackend) BroadcastTransaction(ctx context.Context, tx *core.Transaction) (*BroadcastResult, error) {
	if err := f.hook(ctx, "BroadcastTransaction"); err != nil {
		return nil, err
	}
	if f.BroadcastFunc != nil {
		return f.BroadcastFunc(ctx, tx)
	}
	id, err := tronjson.TxID(tx)
	if err != nil || len(tx.GetRawData().GetContract()) == 0 {
		return Rejected(id, Errorf(ErrInvalidTransaction, "missing raw_data.contract")), nil
	}
	dup := false
	f.Update(func() {
		for _, have := range f.broadcast {
			if other, err := tronjson.TxID(have); err == nil && other == id {
				dup = true
				return
			}
		}
		f.broadcast = append(f.broadcast, clone(tx))
	})
	if dup {
		return Rejected(id, ErrDupTransaction), nil
	}
	f.Bus.PublishPendingTx(eventbus.PendingTxEvent{TxID: id, Tx: clone(tx)})
	peers := 0
	if f.ModeValue == ModeFollower {
		peers = 1
	}
	return Accepted(id, peers), nil
}

// GetLogs filters the seeded Logs; the head is the last block.
func (f *FakeBackend) GetLogs(ctx context.Context, q LogQuery) ([]eventbus.ContractLogEvent, error) {
	defer f.mu.Unlock()
	if err := f.enter(ctx, "GetLogs"); err != nil {
		return nil, err
	}
	var from, to int64
	if q.BlockID == nil {
		var head int64
		if len(f.Blocks) > 0 {
			head = height(f.Blocks[len(f.Blocks)-1])
		}
		var err error
		if from, to, err = q.Range(head); err != nil {
			return nil, err
		}
	}
	var out []eventbus.ContractLogEvent
	for _, ev := range f.Logs {
		inBlock := ev.Height >= from && ev.Height <= to
		if q.BlockID != nil {
			inBlock = ev.BlockID == *q.BlockID
		}
		if inBlock && q.Matches(ev) {
			out = append(out, ev)
		}
	}
	return out, nil
}
