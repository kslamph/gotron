package engine

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/internal/follower"
	"github.com/kslamph/gotron/internal/p2p"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
)

// FollowerBackend serves what a stateless follower knows: the recent blocks,
// the live streams and P2P broadcast. Everything else is
// ErrUnsupportedInFollowerMode; see WithUpstreams for the fallback.
type FollowerBackend struct {
	backend.BusStreams
	eng     *follower.Engine
	genesis tron.BlockID
}

var _ backend.Backend = (*FollowerBackend)(nil)

// NewFollower adapts eng, a follower of the chain with the given genesis.
// The caller owns the engine's lifecycle.
func NewFollower(eng *follower.Engine, genesis tron.BlockID) *FollowerBackend {
	return &FollowerBackend{BusStreams: backend.BusStreams{Bus: eng.Bus()}, eng: eng, genesis: genesis}
}

func unsupported[T any]() (T, error) {
	var zero T
	return zero, backend.ErrUnsupportedInFollowerMode
}

// Mode returns follower.
func (f *FollowerBackend) Mode() backend.Mode { return backend.ModeFollower }

// ChainID is the last four bytes of the genesis ID.
func (f *FollowerBackend) ChainID() uint64 {
	return uint64(binary.BigEndian.Uint32(f.genesis[28:]))
}

// GenesisBlockID returns the configured network's genesis.
func (f *FollowerBackend) GenesisBlockID() tron.BlockID { return f.genesis }

// Admin is not available in follower mode.
func (f *FollowerBackend) Admin() (backend.AdminBackend, bool) { return nil, false }

// NodeInfo reports peers and the followed heights.
func (f *FollowerBackend) NodeInfo(ctx context.Context) (*core.NodeInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s := f.eng.Stats()
	info := &core.NodeInfo{
		CurrentConnectCount: int32(s.ConnectedPeers),
		ActiveConnectCount:  int32(s.ConnectedPeers),
	}
	// Every peer of a follower was dialled by it, hence active.
	for _, a := range f.peerAddrs() {
		info.PeerInfoList = append(info.PeerInfoList, &core.NodeInfo_PeerInfo{Host: a.host, Port: a.port, IsActive: true})
	}
	if s.HasHead {
		info.Block = fmt.Sprintf("Num:%d", s.HeadHeight)
	}
	if s.HasSolid {
		info.SolidityBlock = fmt.Sprintf("Num:%d", s.SolidHeight)
	}
	return info, nil
}

// ListNodes lists the connected peers.
func (f *FollowerBackend) ListNodes(ctx context.Context) ([]*api.Node, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := []*api.Node{}
	for _, a := range f.peerAddrs() {
		out = append(out, &api.Node{Address: &api.Address{Host: []byte(a.host), Port: a.port}})
	}
	return out, nil
}

type hostPort struct {
	host string
	port int32
}

// peerAddrs are the connected peers with a parseable address.
func (f *FollowerBackend) peerAddrs() []hostPort {
	t := f.eng.Transport()
	if t == nil {
		return nil
	}
	var out []hostPort
	for _, p := range t.Peers() {
		host, port, err := net.SplitHostPort(p.Addr())
		if err != nil {
			continue
		}
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil {
			continue
		}
		out = append(out, hostPort{host, int32(n)})
	}
	return out
}

// solidHeight is the height of the solid block, if one is held.
func (f *FollowerBackend) solidHeight() (int64, bool) {
	b, ok := f.eng.Solid()
	if !ok {
		return 0, false
	}
	return height(b), true
}

// NowBlock returns the followed head or solid block.
func (f *FollowerBackend) NowBlock(ctx context.Context, solid bool) (*core.Block, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	get := f.eng.Head
	if solid {
		get = f.eng.Solid
	}
	b, ok := get()
	if !ok {
		return nil, notFound("no block followed yet")
	}
	return b, nil
}

// BlockByNum returns a block from the recent window.
func (f *FollowerBackend) BlockByNum(ctx context.Context, num int64, solid bool) (*core.Block, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if solid {
		if s, ok := f.solidHeight(); !ok || num > s {
			return nil, notFound("block %d is not solid here", num)
		}
	}
	b, ok := f.eng.BlockByNum(num)
	if !ok {
		return nil, notFound("block %d is not in the recent window", num)
	}
	return b, nil
}

// BlockByID returns a canonical block from the recent window.
func (f *FollowerBackend) BlockByID(ctx context.Context, id tron.BlockID) (*core.Block, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b, ok := f.eng.BlockByID(id)
	if !ok {
		return nil, notFound("block %s is not in the recent window", id.Hex())
	}
	return b, nil
}

// BlocksByRange returns [start, end) up to the head, never with a gap.
func (f *FollowerBackend) BlocksByRange(ctx context.Context, start, end int64) ([]*core.Block, error) {
	if err := backend.CheckBlockRange(start, end); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	head, ok := f.eng.Head()
	if !ok {
		return nil, notFound("no block followed yet")
	}
	out := []*core.Block{}
	for n := start; n < end && n <= height(head); n++ {
		b, ok := f.eng.BlockByNum(n)
		if !ok {
			return nil, notFound("block %d is not in the recent window", n)
		}
		out = append(out, b)
	}
	return out, nil
}

const followerMaxTxSize = 500 * 1024

// expiredByHead reports whether exp is before the followed head's next
// slot (head timestamp + one 3s slot), java-tron's checkExpiration
// comparison. With no head known it is vacuously true (wall-clock rule).
func (f *FollowerBackend) expiredByHead(exp int64) bool {
	head, ok := f.eng.Head()
	if !ok {
		return true
	}
	nextSlot := head.GetBlockHeader().GetRawData().GetTimestamp() + 3000
	return exp < nextSlot
}

// BroadcastTransaction announces tx to the connected peers. Accepted means
// peers were told, not that the network will include it.
//
// P2-6/P2-7: expiry, oversize, multi-contract and bad-signature inputs are
// classified here into proper rejections (TRANSACTION_EXPIRATION_ERROR,
// TOO_BIG_TRANSACTION_ERROR, CONTRACT_VALIDATE_ERROR, SIGERROR) instead of
// being relayed or surfacing as an unclassified internal error.
func (f *FollowerBackend) BroadcastTransaction(ctx context.Context, tx *core.Transaction) (*backend.BroadcastResult, error) {
	if tx.GetRawData() != nil {
		if id, err := follower.TxIDOf(tx); err == nil {
			// P2-6 expiry: java-tron TransactionCapsule.checkExpiration
			// compares against the next slot time (chain time). Use the
			// followed head's next slot when a head is known, falling back
			// to the wall clock before any head; on a live chain the two
			// agree to within a slot, and expiration=1-style txs are
			// rejected either way.
			if exp := tx.RawData.Expiration; exp > 0 && exp <= time.Now().UnixMilli() && f.expiredByHead(exp) {
				return backend.Rejected(id, backend.Errorf(backend.ErrExpired, "expiration %d", exp)), nil
			}
			if size := proto.Size(tx); size > followerMaxTxSize {
				return backend.Rejected(id, backend.Errorf(backend.ErrTooBig, "size %d > %d", size, followerMaxTxSize)), nil
			}
			if n := len(tx.RawData.Contract); n != 1 {
				return backend.Rejected(id, backend.Errorf(backend.ErrInvalidTransaction, "%d contracts, TRON allows exactly 1", n)), nil
			}
			if len(tx.Signature) == 0 {
				return backend.Rejected(id, backend.Errorf(backend.ErrSigFormat, "no signature")), nil
			}
			for i, sig := range tx.Signature {
				if len(sig) < 65 || len(sig) > 68 {
					return backend.Rejected(id, backend.Errorf(backend.ErrSigFormat, "signature %d length %d, want 65..68", i, len(sig))), nil
				}
			}
			if _, err := crypto.RecoverAddress(tron.Hash(id), tx.Signature[0][:65]); err != nil {
				return backend.Rejected(id, backend.Errorf(backend.ErrSigFormat, "primary signer recovery: %v", err)), nil
			}
		}
	}
	id, n, err := f.eng.BroadcastTransaction(ctx, tx)
	switch {
	case err == nil:
		return backend.Accepted(id, n), nil
	case errors.Is(err, follower.ErrNoPeers):
		return backend.Rejected(id, backend.ErrNoPeers), nil
	case errors.Is(err, p2p.ErrBroadcastTxTooBig):
		return backend.Rejected(id, backend.Errorf(backend.ErrTooBig, "%v", err)), nil
	case errors.Is(err, p2p.ErrBroadcastBadSignature):
		return backend.Rejected(id, backend.Errorf(backend.ErrSigFormat, "%v", err)), nil
	case errors.Is(err, p2p.ErrBroadcastInvalidTx):
		return backend.Rejected(id, backend.Errorf(backend.ErrInvalidTransaction, "%v", err)), nil
	case errors.Is(err, follower.ErrInvalidTransaction):
		return backend.Rejected(id, backend.Errorf(backend.ErrInvalidTransaction, "%v", err)), nil
	}
	return nil, err
}

// SubscribeLogs is unsupported: P2P carries no receipts.
func (f *FollowerBackend) SubscribeLogs(context.Context, eventbus.LogFilter) (*eventbus.LogSubscription, error) {
	return unsupported[*eventbus.LogSubscription]()
}

// The rest needs state or history a stateless follower does not have.

func (f *FollowerBackend) ChainParameters(context.Context) ([]*core.ChainParameters_ChainParameter, error) {
	return unsupported[[]*core.ChainParameters_ChainParameter]()
}
func (f *FollowerBackend) PriceHistory(context.Context, backend.PriceKind, bool) (string, error) {
	return unsupported[string]()
}
func (f *FollowerBackend) TransactionByID(context.Context, tron.TxID, bool) (*core.Transaction, error) {
	return unsupported[*core.Transaction]()
}
func (f *FollowerBackend) TransactionInfoByID(context.Context, tron.TxID, bool) (*core.TransactionInfo, error) {
	return unsupported[*core.TransactionInfo]()
}
func (f *FollowerBackend) TransactionInfosByBlockNum(context.Context, int64, bool) ([]*core.TransactionInfo, error) {
	return unsupported[[]*core.TransactionInfo]()
}
func (f *FollowerBackend) GetLogs(context.Context, backend.LogQuery) ([]eventbus.ContractLogEvent, error) {
	return unsupported[[]eventbus.ContractLogEvent]()
}
func (f *FollowerBackend) GetAccount(context.Context, tron.Address, bool) (*core.Account, error) {
	return unsupported[*core.Account]()
}
func (f *FollowerBackend) GetAccountByID(context.Context, []byte, bool) (*core.Account, error) {
	return unsupported[*core.Account]()
}
func (f *FollowerBackend) GetAccountResource(context.Context, tron.Address) (*api.AccountResourceMessage, error) {
	return unsupported[*api.AccountResourceMessage]()
}
func (f *FollowerBackend) GetAccountNet(context.Context, tron.Address) (*api.AccountNetMessage, error) {
	return unsupported[*api.AccountNetMessage]()
}
func (f *FollowerBackend) GetDelegatedResourceV2(context.Context, tron.Address, tron.Address, bool) (*api.DelegatedResourceList, error) {
	return unsupported[*api.DelegatedResourceList]()
}
func (f *FollowerBackend) GetDelegatedResourceAccountIndexV2(context.Context, tron.Address, bool) (*core.DelegatedResourceAccountIndex, error) {
	return unsupported[*core.DelegatedResourceAccountIndex]()
}
func (f *FollowerBackend) GetCanDelegatedMaxSize(context.Context, tron.Address, int32, bool) (int64, error) {
	return unsupported[int64]()
}
func (f *FollowerBackend) GetAvailableUnfreezeCount(context.Context, tron.Address, bool) (int64, error) {
	return unsupported[int64]()
}
func (f *FollowerBackend) GetCanWithdrawUnfreezeAmount(context.Context, tron.Address, int64, bool) (int64, error) {
	return unsupported[int64]()
}
func (f *FollowerBackend) GetContract(context.Context, tron.Address) (*core.SmartContract, error) {
	return unsupported[*core.SmartContract]()
}
func (f *FollowerBackend) GetContractInfo(context.Context, tron.Address) (*core.SmartContractDataWrapper, error) {
	return unsupported[*core.SmartContractDataWrapper]()
}
func (f *FollowerBackend) GetStorageAt(context.Context, tron.Address, tron.Hash) (tron.Hash, error) {
	return unsupported[tron.Hash]()
}
func (f *FollowerBackend) GetAssetIssueByID(context.Context, string, bool) (*core.AssetIssueContract, error) {
	return unsupported[*core.AssetIssueContract]()
}
func (f *FollowerBackend) ListAssetIssues(context.Context, bool) ([]*core.AssetIssueContract, error) {
	return unsupported[[]*core.AssetIssueContract]()
}
func (f *FollowerBackend) ListWitnesses(context.Context, bool) ([]*core.Witness, error) {
	return unsupported[[]*core.Witness]()
}
func (f *FollowerBackend) ListProposals(context.Context) ([]*core.Proposal, error) {
	return unsupported[[]*core.Proposal]()
}
func (f *FollowerBackend) GetProposalByID(context.Context, int64) (*core.Proposal, error) {
	return unsupported[*core.Proposal]()
}
func (f *FollowerBackend) GetReward(context.Context, tron.Address, bool) (int64, error) {
	return unsupported[int64]()
}
func (f *FollowerBackend) GetBrokerage(context.Context, tron.Address, bool) (int64, error) {
	return unsupported[int64]()
}
func (f *FollowerBackend) CreateTransaction(context.Context, core.Transaction_Contract_ContractType, proto.Message, backend.BuildTxOpts) (*core.Transaction, tron.TxID, error) {
	return nil, tron.TxID{}, backend.ErrUnsupportedInFollowerMode
}
func (f *FollowerBackend) TriggerConstantContract(context.Context, *core.TriggerSmartContract, backend.CallOpts) (*backend.SimResult, error) {
	return unsupported[*backend.SimResult]()
}
func (f *FollowerBackend) GetTransactionSignWeight(context.Context, *core.Transaction) (*api.TransactionSignWeight, error) {
	return unsupported[*api.TransactionSignWeight]()
}
func (f *FollowerBackend) GetTransactionApprovedList(context.Context, *core.Transaction) (*api.TransactionApprovedList, error) {
	return unsupported[*api.TransactionApprovedList]()
}
