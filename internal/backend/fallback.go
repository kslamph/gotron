package backend

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"time"

	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/internal/forkfetch"
	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// FallbackOption configures WithUpstreamFallback.
type FallbackOption func(*fallback)

// WithStorageUpstream serves GetStorageAt, which the TRON gRPC API lacks,
// from a JSON-RPC upstream (always latest state).
func WithStorageUpstream(s forkfetch.StorageUpstream) FallbackOption {
	return func(f *fallback) { f.storage = s }
}

// WithUpstreamFallback decorates a follower Backend. A read that local
// answers with ErrUnsupportedInFollowerMode or ErrNotFound is asked of the
// upstream; solid reads go only to upstreamSolidity. Any nil upstream makes
// the reads it would serve fail with ErrUnsupportedInFollowerMode. While local
// holds a solid block, BlockByNum with solid=true is ErrNotFound above it.
// Mode, identity, NodeInfo, ListNodes, broadcast, live streams and Admin are
// always local: a transaction is never forwarded upstream.
func WithUpstreamFallback(local Backend, upstream api.WalletClient, upstreamSolidity api.WalletSolidityClient, opts ...FallbackOption) Backend {
	f := &fallback{local: local, up: upstream, sol: upstreamSolidity}
	for _, o := range opts {
		o(f)
	}
	return f
}

// fallback deliberately does not embed Backend: every method states its
// routing, so a new interface method cannot silently skip the fallback.
type fallback struct {
	local   Backend
	up      api.WalletClient
	sol     api.WalletSolidityClient
	storage forkfetch.StorageUpstream
}

var _ Backend = (*fallback)(nil)

func canFallback(err error) bool {
	return errors.Is(err, ErrUnsupportedInFollowerMode) || errors.Is(err, ErrNotFound)
}

func noUpstream(cause error) error {
	if errors.Is(cause, ErrUnsupportedInFollowerMode) {
		return cause
	}
	return Errorf(ErrUnsupportedInFollowerMode, "%v locally and no upstream is configured", cause)
}

// upstreamError keeps cancellation recognisable and never reports a
// transport failure as ErrNotFound. The upstream's status text is dropped.
func upstreamError(ctx context.Context, err error) error {
	if e := ctx.Err(); e != nil {
		return e
	}
	var de *Error
	if errors.As(err, &de) {
		return err
	}
	switch status.Code(err) {
	case codes.Canceled:
		return context.Canceled
	case codes.DeadlineExceeded:
		return context.DeadlineExceeded
	case codes.Unknown:
		return Errorf(ErrUpstream, "transport error")
	}
	return Errorf(ErrUpstream, "%s", status.Code(err))
}

// route returns local's answer unless it may fall back; remote is nil when
// the needed upstream is not configured.
func route[T any](ctx context.Context, value T, err error, remote func() (T, error)) (T, error) {
	if err == nil || !canFallback(err) {
		return value, err
	}
	var zero T
	if e := ctx.Err(); e != nil {
		return zero, e
	}
	if remote == nil {
		return zero, noUpstream(err)
	}
	v, rerr := remote()
	if rerr != nil {
		return zero, upstreamError(ctx, rerr)
	}
	return v, nil
}

// when returns remote if ok, else nil.
func when[T any](ok bool, remote func() (T, error)) func() (T, error) {
	if ok {
		return remote
	}
	return nil
}

// present turns java-tron's empty message for a missing object into
// ErrNotFound.
func present[T proto.Message](m T, err error, ok func(T) bool) (T, error) {
	var zero T
	if err != nil {
		return zero, err
	}
	if !ok(m) {
		return zero, Errorf(ErrNotFound, "%s not found upstream", m.ProtoReflect().Descriptor().Name())
	}
	return m, nil
}

func nonEmpty[T proto.Message](m T) bool { return proto.Size(m) > 0 }

func hasHeader(b *core.Block) bool        { return b.GetBlockHeader() != nil }
func hasRawData(t *core.Transaction) bool { return t.GetRawData() != nil }
func hasID(i *core.TransactionInfo) bool  { return len(i.GetId()) > 0 }
func hasAddress(a *core.Account) bool     { return len(a.GetAddress()) > 0 }

// Local-only methods.

func (f *fallback) Mode() Mode                   { return f.local.Mode() }
func (f *fallback) ChainID() uint64              { return f.local.ChainID() }
func (f *fallback) GenesisBlockID() tron.BlockID { return f.local.GenesisBlockID() }
func (f *fallback) Admin() (AdminBackend, bool)  { return f.local.Admin() }
func (f *fallback) Events() *eventbus.Bus        { return f.local.Events() }

func (f *fallback) NodeInfo(ctx context.Context) (*core.NodeInfo, error) {
	return f.local.NodeInfo(ctx)
}
func (f *fallback) ListNodes(ctx context.Context) ([]*api.Node, error) { return f.local.ListNodes(ctx) }

func (f *fallback) BroadcastTransaction(ctx context.Context, tx *core.Transaction) (*BroadcastResult, error) {
	return f.local.BroadcastTransaction(ctx, tx)
}

func (f *fallback) SubscribeBlocks(ctx context.Context, q eventbus.BlockFilter) (*eventbus.BlockSubscription, error) {
	return f.local.SubscribeBlocks(ctx, q)
}

func (f *fallback) SubscribePendingTxs(ctx context.Context, q eventbus.PendingTxFilter) (*eventbus.PendingTxSubscription, error) {
	return f.local.SubscribePendingTxs(ctx, q)
}

func (f *fallback) SubscribeLogs(ctx context.Context, q eventbus.LogFilter) (*eventbus.LogSubscription, error) {
	return f.local.SubscribeLogs(ctx, q)
}

// Chain reads.

func (f *fallback) ChainParameters(ctx context.Context) ([]*core.ChainParameters_ChainParameter, error) {
	v, err := f.local.ChainParameters(ctx)
	return route(ctx, v, err, when(f.up != nil, func() ([]*core.ChainParameters_ChainParameter, error) {
		r, err := f.up.GetChainParameters(ctx, &api.EmptyMessage{})
		return r.GetChainParameter(), err
	}))
}

// PriceHistory computes the head price here. The solid history is the
// solidity upstream's, as it is.
func (f *fallback) PriceHistory(ctx context.Context, kind PriceKind, solid bool) (string, error) {
	if !solid {
		return HeadPrices(ctx, f, kind.ParamKeys()...)
	}
	v, err := f.local.PriceHistory(ctx, kind, true)
	return route(ctx, v, err, when(f.sol != nil, func() (string, error) {
		get := f.sol.GetBandwidthPrices
		if kind == EnergyPrice {
			get = f.sol.GetEnergyPrices
		}
		r, err := get(ctx, &api.EmptyMessage{})
		return r.GetPrices(), err
	}))
}

func (f *fallback) NowBlock(ctx context.Context, solid bool) (*core.Block, error) {
	v, err := f.local.NowBlock(ctx, solid)
	remote := when(f.up != nil, func() (*core.Block, error) {
		b, err := f.up.GetNowBlock(ctx, &api.EmptyMessage{})
		return present(b, err, hasHeader)
	})
	if solid {
		remote = when(f.sol != nil, func() (*core.Block, error) {
			b, err := f.sol.GetNowBlock(ctx, &api.EmptyMessage{})
			return present(b, err, hasHeader)
		})
	}
	return route(ctx, v, err, remote)
}

func (f *fallback) BlockByNum(ctx context.Context, num int64, solid bool) (*core.Block, error) {
	v, err := f.local.BlockByNum(ctx, num, solid)
	if solid && canFallback(err) {
		// The solid view ends at local's solid block, as for NowBlock, even
		// if upstreamSolidity is further along.
		if b, e := f.local.NowBlock(ctx, true); e == nil && num > b.GetBlockHeader().GetRawData().GetNumber() {
			return nil, Errorf(ErrNotFound, "block %d is above the solid block", num)
		}
	}
	req := &api.NumberMessage{Num: num}
	remote := when(f.up != nil, func() (*core.Block, error) {
		b, err := f.up.GetBlockByNum(ctx, req)
		return present(b, err, hasHeader)
	})
	if solid {
		remote = when(f.sol != nil, func() (*core.Block, error) {
			b, err := f.sol.GetBlockByNum(ctx, req)
			return present(b, err, hasHeader)
		})
	}
	return route(ctx, v, err, remote)
}

func (f *fallback) BlockByID(ctx context.Context, id tron.BlockID) (*core.Block, error) {
	v, err := f.local.BlockByID(ctx, id)
	return route(ctx, v, err, when(f.up != nil, func() (*core.Block, error) {
		b, err := f.up.GetBlockById(ctx, &api.BytesMessage{Value: id.Bytes()})
		return present(b, err, hasHeader)
	}))
}

// BlocksByRange also goes upstream when local holds only part of the range.
func (f *fallback) BlocksByRange(ctx context.Context, start, end int64) ([]*core.Block, error) {
	if err := CheckBlockRange(start, end); err != nil {
		return nil, err
	}
	v, err := f.local.BlocksByRange(ctx, start, end)
	if err == nil && f.up != nil && !f.complete(ctx, v, start, end) {
		err = Errorf(ErrNotFound, "local window is incomplete")
	}
	return route(ctx, v, err, when(f.up != nil, func() ([]*core.Block, error) {
		r, err := f.up.GetBlockByLimitNext(ctx, &api.BlockLimit{StartNum: start, EndNum: end})
		return r.GetBlock(), err
	}))
}

// complete reports whether blocks is all of [start, end) up to the local head.
func (f *fallback) complete(ctx context.Context, blocks []*core.Block, start, end int64) bool {
	for i, b := range blocks {
		if b.GetBlockHeader().GetRawData().GetNumber() != start+int64(i) {
			return false
		}
	}
	if int64(len(blocks)) == end-start {
		return true
	}
	head, err := f.local.NowBlock(ctx, false)
	return err == nil && len(blocks) > 0 &&
		start+int64(len(blocks))-1 == head.GetBlockHeader().GetRawData().GetNumber()
}

func (f *fallback) TransactionByID(ctx context.Context, id tron.TxID, solid bool) (*core.Transaction, error) {
	v, err := f.local.TransactionByID(ctx, id, solid)
	req := &api.BytesMessage{Value: id.Bytes()}
	remote := when(f.up != nil, func() (*core.Transaction, error) {
		t, err := f.up.GetTransactionById(ctx, req)
		return present(t, err, hasRawData)
	})
	if solid {
		remote = when(f.sol != nil, func() (*core.Transaction, error) {
			t, err := f.sol.GetTransactionById(ctx, req)
			return present(t, err, hasRawData)
		})
	}
	return route(ctx, v, err, remote)
}

func (f *fallback) TransactionInfoByID(ctx context.Context, id tron.TxID, solid bool) (*core.TransactionInfo, error) {
	v, err := f.local.TransactionInfoByID(ctx, id, solid)
	req := &api.BytesMessage{Value: id.Bytes()}
	remote := when(f.up != nil, func() (*core.TransactionInfo, error) {
		i, err := f.up.GetTransactionInfoById(ctx, req)
		return present(i, err, hasID)
	})
	if solid {
		remote = when(f.sol != nil, func() (*core.TransactionInfo, error) {
			i, err := f.sol.GetTransactionInfoById(ctx, req)
			return present(i, err, hasID)
		})
	}
	return route(ctx, v, err, remote)
}

func (f *fallback) TransactionInfosByBlockNum(ctx context.Context, num int64, solid bool) ([]*core.TransactionInfo, error) {
	v, err := f.local.TransactionInfosByBlockNum(ctx, num, solid)
	req := &api.NumberMessage{Num: num}
	remote := when(f.up != nil, func() ([]*core.TransactionInfo, error) {
		return f.receipts(ctx, num)
	})
	if solid {
		remote = when(f.sol != nil, func() ([]*core.TransactionInfo, error) {
			r, err := f.sol.GetTransactionInfoByBlockNum(ctx, req)
			return r.GetTransactionInfo(), err
		})
	}
	return route(ctx, v, err, remote)
}

const (
	receiptsWait  = 3 * time.Second
	receiptsRetry = 250 * time.Millisecond
)

// receipts asks the upstream for the receipts of block num. Local often has
// a new block before the upstream does, which then replies with an empty
// list; a caller could not tell that from a block without transactions. So
// while local holds the block, fewer receipts than its transactions are
// waited for briefly and then an error.
func (f *fallback) receipts(ctx context.Context, num int64) ([]*core.TransactionInfo, error) {
	want := 0
	if b, err := f.local.BlockByNum(ctx, num, false); err == nil {
		want = len(b.GetTransactions())
	}
	giveUp := time.Now().Add(receiptsWait)
	if d, ok := ctx.Deadline(); ok && d.Before(giveUp) {
		giveUp = d
	}
	for {
		r, err := f.up.GetTransactionInfoByBlockNum(ctx, &api.NumberMessage{Num: num})
		got := len(r.GetTransactionInfo())
		if err != nil || got >= want {
			return r.GetTransactionInfo(), err
		}
		if time.Now().Add(receiptsRetry).After(giveUp) {
			return nil, Errorf(ErrUpstream, "block %d has %d of %d receipts so far", num, got, want)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(receiptsRetry):
		}
	}
}

// State reads.

func (f *fallback) GetAccount(ctx context.Context, addr tron.Address, solid bool) (*core.Account, error) {
	v, err := f.local.GetAccount(ctx, addr, solid)
	req := &core.Account{Address: addr.Bytes()}
	remote := when(f.up != nil, func() (*core.Account, error) {
		a, err := f.up.GetAccount(ctx, req)
		return present(a, err, hasAddress)
	})
	if solid {
		remote = when(f.sol != nil, func() (*core.Account, error) {
			a, err := f.sol.GetAccount(ctx, req)
			return present(a, err, hasAddress)
		})
	}
	return route(ctx, v, err, remote)
}

// GetAccountByID refuses an upstream answer that does not carry the asked id.
func (f *fallback) GetAccountByID(ctx context.Context, id []byte, solid bool) (*core.Account, error) {
	v, err := f.local.GetAccountByID(ctx, id, solid)
	req := &core.Account{AccountId: id}
	holdsID := func(a *core.Account) bool { return hasAddress(a) && bytes.EqualFold(a.GetAccountId(), id) }
	remote := when(f.up != nil, func() (*core.Account, error) {
		a, err := f.up.GetAccountById(ctx, req)
		return present(a, err, holdsID)
	})
	if solid {
		remote = when(f.sol != nil, func() (*core.Account, error) {
			a, err := f.sol.GetAccountById(ctx, req)
			return present(a, err, holdsID)
		})
	}
	return route(ctx, v, err, remote)
}

func (f *fallback) GetAccountResource(ctx context.Context, addr tron.Address) (*api.AccountResourceMessage, error) {
	v, err := f.local.GetAccountResource(ctx, addr)
	return route(ctx, v, err, when(f.up != nil, func() (*api.AccountResourceMessage, error) {
		r, err := f.up.GetAccountResource(ctx, &core.Account{Address: addr.Bytes()})
		return present(r, err, nonEmpty)
	}))
}

func (f *fallback) GetAccountNet(ctx context.Context, addr tron.Address) (*api.AccountNetMessage, error) {
	v, err := f.local.GetAccountNet(ctx, addr)
	return route(ctx, v, err, when(f.up != nil, func() (*api.AccountNetMessage, error) {
		r, err := f.up.GetAccountNet(ctx, &core.Account{Address: addr.Bytes()})
		return present(r, err, nonEmpty)
	}))
}

func (f *fallback) GetDelegatedResourceV2(ctx context.Context, from, to tron.Address, solid bool) (*api.DelegatedResourceList, error) {
	v, err := f.local.GetDelegatedResourceV2(ctx, from, to, solid)
	req := &api.DelegatedResourceMessage{FromAddress: from.Bytes(), ToAddress: to.Bytes()}
	remote := when(f.up != nil, func() (*api.DelegatedResourceList, error) {
		return f.up.GetDelegatedResourceV2(ctx, req)
	})
	if solid {
		remote = when(f.sol != nil, func() (*api.DelegatedResourceList, error) {
			return f.sol.GetDelegatedResourceV2(ctx, req)
		})
	}
	return route(ctx, v, err, remote)
}

func (f *fallback) GetDelegatedResourceAccountIndexV2(ctx context.Context, addr tron.Address, solid bool) (*core.DelegatedResourceAccountIndex, error) {
	v, err := f.local.GetDelegatedResourceAccountIndexV2(ctx, addr, solid)
	req := &api.BytesMessage{Value: addr.Bytes()}
	remote := when(f.up != nil, func() (*core.DelegatedResourceAccountIndex, error) {
		return f.up.GetDelegatedResourceAccountIndexV2(ctx, req)
	})
	if solid {
		remote = when(f.sol != nil, func() (*core.DelegatedResourceAccountIndex, error) {
			return f.sol.GetDelegatedResourceAccountIndexV2(ctx, req)
		})
	}
	return route(ctx, v, err, remote)
}

func (f *fallback) GetCanDelegatedMaxSize(ctx context.Context, addr tron.Address, resourceType int32, solid bool) (int64, error) {
	v, err := f.local.GetCanDelegatedMaxSize(ctx, addr, resourceType, solid)
	req := &api.CanDelegatedMaxSizeRequestMessage{OwnerAddress: addr.Bytes(), Type: resourceType}
	remote := when(f.up != nil, func() (int64, error) {
		r, err := f.up.GetCanDelegatedMaxSize(ctx, req)
		return r.GetMaxSize(), err
	})
	if solid {
		remote = when(f.sol != nil, func() (int64, error) {
			r, err := f.sol.GetCanDelegatedMaxSize(ctx, req)
			return r.GetMaxSize(), err
		})
	}
	return route(ctx, v, err, remote)
}

func (f *fallback) GetAvailableUnfreezeCount(ctx context.Context, addr tron.Address, solid bool) (int64, error) {
	v, err := f.local.GetAvailableUnfreezeCount(ctx, addr, solid)
	req := &api.GetAvailableUnfreezeCountRequestMessage{OwnerAddress: addr.Bytes()}
	remote := when(f.up != nil, func() (int64, error) {
		r, err := f.up.GetAvailableUnfreezeCount(ctx, req)
		return r.GetCount(), err
	})
	if solid {
		remote = when(f.sol != nil, func() (int64, error) {
			r, err := f.sol.GetAvailableUnfreezeCount(ctx, req)
			return r.GetCount(), err
		})
	}
	return route(ctx, v, err, remote)
}

func (f *fallback) GetCanWithdrawUnfreezeAmount(ctx context.Context, addr tron.Address, timestampMs int64, solid bool) (int64, error) {
	v, err := f.local.GetCanWithdrawUnfreezeAmount(ctx, addr, timestampMs, solid)
	req := &api.CanWithdrawUnfreezeAmountRequestMessage{OwnerAddress: addr.Bytes(), Timestamp: timestampMs}
	remote := when(f.up != nil, func() (int64, error) {
		r, err := f.up.GetCanWithdrawUnfreezeAmount(ctx, req)
		return r.GetAmount(), err
	})
	if solid {
		remote = when(f.sol != nil, func() (int64, error) {
			r, err := f.sol.GetCanWithdrawUnfreezeAmount(ctx, req)
			return r.GetAmount(), err
		})
	}
	return route(ctx, v, err, remote)
}

func (f *fallback) GetContract(ctx context.Context, addr tron.Address) (*core.SmartContract, error) {
	v, err := f.local.GetContract(ctx, addr)
	return route(ctx, v, err, when(f.up != nil, func() (*core.SmartContract, error) {
		c, err := f.up.GetContract(ctx, &api.BytesMessage{Value: addr.Bytes()})
		return present(c, err, nonEmpty)
	}))
}

func (f *fallback) GetContractInfo(ctx context.Context, addr tron.Address) (*core.SmartContractDataWrapper, error) {
	v, err := f.local.GetContractInfo(ctx, addr)
	return route(ctx, v, err, when(f.up != nil, func() (*core.SmartContractDataWrapper, error) {
		c, err := f.up.GetContractInfo(ctx, &api.BytesMessage{Value: addr.Bytes()})
		return present(c, err, nonEmpty)
	}))
}

func (f *fallback) GetStorageAt(ctx context.Context, addr tron.Address, slot tron.Hash) (tron.Hash, error) {
	v, err := f.local.GetStorageAt(ctx, addr, slot)
	return route(ctx, v, err, when(f.storage != nil, func() (tron.Hash, error) {
		h, err := f.storage.StorageAt(ctx, forkfetch.Address(addr), forkfetch.Hash(slot))
		return tron.Hash(h), err
	}))
}

func (f *fallback) GetAssetIssueByID(ctx context.Context, id string, solid bool) (*core.AssetIssueContract, error) {
	v, err := f.local.GetAssetIssueByID(ctx, id, solid)
	req := &api.BytesMessage{Value: []byte(id)}
	remote := when(f.up != nil, func() (*core.AssetIssueContract, error) {
		a, err := f.up.GetAssetIssueById(ctx, req)
		return present(a, err, nonEmpty)
	})
	if solid {
		remote = when(f.sol != nil, func() (*core.AssetIssueContract, error) {
			a, err := f.sol.GetAssetIssueById(ctx, req)
			return present(a, err, nonEmpty)
		})
	}
	return route(ctx, v, err, remote)
}

func (f *fallback) ListAssetIssues(ctx context.Context, solid bool) ([]*core.AssetIssueContract, error) {
	v, err := f.local.ListAssetIssues(ctx, solid)
	req := &api.EmptyMessage{}
	remote := when(f.up != nil, func() ([]*core.AssetIssueContract, error) {
		r, err := f.up.GetAssetIssueList(ctx, req)
		return r.GetAssetIssue(), err
	})
	if solid {
		remote = when(f.sol != nil, func() ([]*core.AssetIssueContract, error) {
			r, err := f.sol.GetAssetIssueList(ctx, req)
			return r.GetAssetIssue(), err
		})
	}
	return route(ctx, v, err, remote)
}

func (f *fallback) ListWitnesses(ctx context.Context, solid bool) ([]*core.Witness, error) {
	v, err := f.local.ListWitnesses(ctx, solid)
	req := &api.EmptyMessage{}
	remote := when(f.up != nil, func() ([]*core.Witness, error) {
		r, err := f.up.ListWitnesses(ctx, req)
		return r.GetWitnesses(), err
	})
	if solid {
		remote = when(f.sol != nil, func() ([]*core.Witness, error) {
			r, err := f.sol.ListWitnesses(ctx, req)
			return r.GetWitnesses(), err
		})
	}
	return route(ctx, v, err, remote)
}

func (f *fallback) ListProposals(ctx context.Context) ([]*core.Proposal, error) {
	v, err := f.local.ListProposals(ctx)
	return route(ctx, v, err, when(f.up != nil, func() ([]*core.Proposal, error) {
		r, err := f.up.ListProposals(ctx, &api.EmptyMessage{})
		return r.GetProposals(), err
	}))
}

func (f *fallback) GetProposalByID(ctx context.Context, id int64) (*core.Proposal, error) {
	v, err := f.local.GetProposalByID(ctx, id)
	return route(ctx, v, err, when(f.up != nil, func() (*core.Proposal, error) {
		// java-tron keys proposals by the 8-byte big-endian ID.
		key := binary.BigEndian.AppendUint64(nil, uint64(id))
		p, err := f.up.GetProposalById(ctx, &api.BytesMessage{Value: key})
		return present(p, err, nonEmpty)
	}))
}

func (f *fallback) GetReward(ctx context.Context, addr tron.Address, solid bool) (int64, error) {
	v, err := f.local.GetReward(ctx, addr, solid)
	req := &api.BytesMessage{Value: addr.Bytes()}
	remote := when(f.up != nil, func() (int64, error) {
		r, err := f.up.GetRewardInfo(ctx, req)
		return r.GetNum(), err
	})
	if solid {
		remote = when(f.sol != nil, func() (int64, error) {
			r, err := f.sol.GetRewardInfo(ctx, req)
			return r.GetNum(), err
		})
	}
	return route(ctx, v, err, remote)
}

func (f *fallback) GetBrokerage(ctx context.Context, addr tron.Address, solid bool) (int64, error) {
	v, err := f.local.GetBrokerage(ctx, addr, solid)
	req := &api.BytesMessage{Value: addr.Bytes()}
	remote := when(f.up != nil, func() (int64, error) {
		r, err := f.up.GetBrokerageInfo(ctx, req)
		return r.GetNum(), err
	})
	if solid {
		remote = when(f.sol != nil, func() (int64, error) {
			r, err := f.sol.GetBrokerageInfo(ctx, req)
			return r.GetNum(), err
		})
	}
	return route(ctx, v, err, remote)
}

// Transaction services.

// CreateTransaction builds here when local cannot. It references the solid
// block (java-tron's default), or the head when no solid block can be read,
// as without upstreamSolidity, and expires a lifetime after the head. The
// contract is not validated against state.
func (f *fallback) CreateTransaction(ctx context.Context, t core.Transaction_Contract_ContractType, msg proto.Message, opts BuildTxOpts) (*core.Transaction, tron.TxID, error) {
	tx, id, err := f.local.CreateTransaction(ctx, t, msg, opts)
	if err == nil || !canFallback(err) {
		return tx, id, err
	}
	head, err := f.NowBlock(ctx, false)
	if err != nil {
		return nil, tron.TxID{}, err
	}
	if opts.RefBlockID.IsZero() {
		ref, err := f.NowBlock(ctx, true)
		if err != nil {
			if !canFallback(err) {
				return nil, tron.TxID{}, err
			}
			ref = head
		}
		if opts.RefBlockID, err = tronjson.BlockID(ref.GetBlockHeader()); err != nil {
			return nil, tron.TxID{}, err
		}
	}
	if opts.TimestampMs == 0 {
		opts.TimestampMs = time.Now().UnixMilli()
	}
	if opts.ExpirationMs == 0 {
		opts.ExpirationMs = head.GetBlockHeader().GetRawData().GetTimestamp() + DefaultExpirationMs
	}
	return BuildTransaction(t, msg, opts)
}

func (f *fallback) TriggerConstantContract(ctx context.Context, req *core.TriggerSmartContract, opts CallOpts) (*SimResult, error) {
	v, err := f.local.TriggerConstantContract(ctx, req, opts)
	var remote func() (*SimResult, error)
	switch {
	case opts.Solid && f.sol != nil:
		remote = func() (*SimResult, error) {
			return simulate(ctx, req, opts, f.sol.TriggerConstantContract, f.sol.EstimateEnergy)
		}
	case !opts.Solid && f.up != nil:
		remote = func() (*SimResult, error) {
			return simulate(ctx, req, opts, f.up.TriggerConstantContract, f.up.EstimateEnergy)
		}
	}
	return route(ctx, v, err, remote)
}

func (f *fallback) GetTransactionSignWeight(ctx context.Context, tx *core.Transaction) (*api.TransactionSignWeight, error) {
	v, err := f.local.GetTransactionSignWeight(ctx, tx)
	return route(ctx, v, err, when(f.up != nil, func() (*api.TransactionSignWeight, error) {
		return f.up.GetTransactionSignWeight(ctx, tx)
	}))
}

func (f *fallback) GetTransactionApprovedList(ctx context.Context, tx *core.Transaction) (*api.TransactionApprovedList, error) {
	v, err := f.local.GetTransactionApprovedList(ctx, tx)
	return route(ctx, v, err, when(f.up != nil, func() (*api.TransactionApprovedList, error) {
		return f.up.GetTransactionApprovedList(ctx, tx)
	}))
}
