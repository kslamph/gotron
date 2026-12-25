package trngrpc

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Shared read implementations, parameterized by solid. Wallet passes
// solid=false, WalletSolidity true. Reads whose backend method takes no
// solid flag return head state; see solidity.go.

// --- accounts ---

func fetchAccount(ctx context.Context, b backend.Backend, solid bool, req *core.Account) (*core.Account, error) {
	addr, err := parseAddress(req.GetAddress())
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	acct, err := b.GetAccount(ctx, addr, solid)
	if err != nil {
		return readErr(err, &core.Account{})
	}
	return acct, nil
}

// fetchAccountByID looks up by account_id only, as java-tron does: a supplied
// address is ignored.
func fetchAccountByID(ctx context.Context, b backend.Backend, solid bool, req *core.Account) (*core.Account, error) {
	acct, err := b.GetAccountByID(ctx, req.GetAccountId(), solid)
	if err != nil {
		return readErr(err, &core.Account{})
	}
	return acct, nil
}

func (s *WalletServer) GetAccount(ctx context.Context, req *core.Account) (*core.Account, error) {
	return fetchAccount(ctx, s.b, false, req)
}

func (s *WalletServer) GetAccountById(ctx context.Context, req *core.Account) (*core.Account, error) {
	return fetchAccountByID(ctx, s.b, false, req)
}

// GetAccountBalance serves the HEAD balance only; see AccountBalance.
func (s *WalletServer) GetAccountBalance(ctx context.Context, req *core.AccountBalanceRequest) (*core.AccountBalanceResponse, error) {
	resp, err := AccountBalance(ctx, s.b, req)
	if errors.Is(err, ErrHistoricalBalance) {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	return resp, nil
}

func (s *WalletServer) GetAccountNet(ctx context.Context, req *core.Account) (*api.AccountNetMessage, error) {
	addr, err := parseAddress(req.GetAddress())
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	msg, err := s.b.GetAccountNet(ctx, addr)
	if err != nil {
		return readErr(err, &api.AccountNetMessage{})
	}
	return msg, nil
}

func (s *WalletServer) GetAccountResource(ctx context.Context, req *core.Account) (*api.AccountResourceMessage, error) {
	addr, err := parseAddress(req.GetAddress())
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	msg, err := s.b.GetAccountResource(ctx, addr)
	if err != nil {
		return readErr(err, &api.AccountResourceMessage{})
	}
	return msg, nil
}

// --- node & chain ---

func (s *WalletServer) GetNodeInfo(ctx context.Context, req *api.EmptyMessage) (*core.NodeInfo, error) {
	info, err := s.b.NodeInfo(ctx)
	if err != nil {
		return readErr(err, &core.NodeInfo{})
	}
	return info, nil
}

func (s *WalletServer) ListNodes(ctx context.Context, req *api.EmptyMessage) (*api.NodeList, error) {
	nodes, err := s.b.ListNodes(ctx)
	if err != nil {
		return readErr(err, &api.NodeList{})
	}
	return &api.NodeList{Nodes: nodes}, nil
}

func (s *WalletServer) GetChainParameters(ctx context.Context, req *api.EmptyMessage) (*core.ChainParameters, error) {
	params, err := s.b.ChainParameters(ctx)
	if err != nil {
		return readErr(err, &core.ChainParameters{})
	}
	return &core.ChainParameters{ChainParameter: params}, nil
}

func fetchNowBlock(ctx context.Context, b backend.Backend, solid bool) (*core.Block, error) {
	blk, err := b.NowBlock(ctx, solid)
	if err != nil {
		return readErr(err, &core.Block{})
	}
	return blk, nil
}

func fetchNowBlock2(ctx context.Context, b backend.Backend, solid bool) (*api.BlockExtention, error) {
	blk, err := b.NowBlock(ctx, solid)
	if err != nil {
		return readErr(err, &api.BlockExtention{})
	}
	return blockExtention(blk), nil
}

func fetchBlockByNum(ctx context.Context, b backend.Backend, solid bool, req *api.NumberMessage) (*core.Block, error) {
	blk, err := b.BlockByNum(ctx, req.GetNum(), solid)
	if err != nil {
		return readErr(err, &core.Block{})
	}
	return blk, nil
}

func fetchBlockByNum2(ctx context.Context, b backend.Backend, solid bool, req *api.NumberMessage) (*api.BlockExtention, error) {
	blk, err := b.BlockByNum(ctx, req.GetNum(), solid)
	if err != nil {
		return readErr(err, &api.BlockExtention{})
	}
	return blockExtention(blk), nil
}

func (s *WalletServer) GetNowBlock(ctx context.Context, req *api.EmptyMessage) (*core.Block, error) {
	return fetchNowBlock(ctx, s.b, false)
}

func (s *WalletServer) GetNowBlock2(ctx context.Context, req *api.EmptyMessage) (*api.BlockExtention, error) {
	return fetchNowBlock2(ctx, s.b, false)
}

func (s *WalletServer) GetBlockByNum(ctx context.Context, req *api.NumberMessage) (*core.Block, error) {
	return fetchBlockByNum(ctx, s.b, false, req)
}

func (s *WalletServer) GetBlockByNum2(ctx context.Context, req *api.NumberMessage) (*api.BlockExtention, error) {
	return fetchBlockByNum2(ctx, s.b, false, req)
}

func (s *WalletServer) GetBlockById(ctx context.Context, req *api.BytesMessage) (*core.Block, error) {
	id, err := parseBlockID(req.GetValue())
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	blk, err := s.b.BlockByID(ctx, id)
	if err != nil {
		return readErr(err, &core.Block{})
	}
	return blk, nil
}

func fetchBlock(ctx context.Context, b backend.Backend, solid bool, req *api.BlockReq) (*api.BlockExtention, error) {
	s := strings.TrimSpace(req.GetIdOrNum())
	var blk *core.Block
	var err error
	if n, perr := strconv.ParseInt(s, 10, 64); perr == nil {
		if n < 0 {
			return nil, backend.GRPCError(backend.Errorf(backend.ErrInvalidArgument, "block number %d", n))
		}
		blk, err = b.BlockByNum(ctx, n, solid)
	} else if id, perr := tron.ParseBlockIDHex(s); perr == nil {
		if solid {
			// BlockByID has no solid view in the backend; gate on the
			// height embedded in the ID instead of serving newer blocks.
			head, herr := b.NowBlock(ctx, true)
			switch {
			case errors.Is(herr, backend.ErrNotFound): // no solidified block readable: never serve head as solid
				return &api.BlockExtention{}, nil
			case herr != nil:
				return nil, backend.GRPCError(herr)
			case id.Height() > uint64(blockNumOf(head)):
				return nil, backend.GRPCError(backend.Errorf(backend.ErrInvalidArgument, "id must be legal block hash"))
			}
		}
		blk, err = b.BlockByID(ctx, id)
	} else {
		return nil, backend.GRPCError(backend.Errorf(backend.ErrInvalidArgument,
			"IdOrNum %q is neither a block number nor a 64-char hex block id", req.GetIdOrNum()))
	}
	if err != nil {
		return readErr(err, &api.BlockExtention{})
	}
	ext := blockExtention(blk)
	if !req.GetDetail() {
		ext.Transactions = nil
	}
	return ext, nil
}

func (s *WalletServer) GetBlock(ctx context.Context, req *api.BlockReq) (*api.BlockExtention, error) {
	return fetchBlock(ctx, s.b, false, req)
}

func (s *WalletServer) GetBlockByLimitNext(ctx context.Context, req *api.BlockLimit) (*api.BlockList, error) {
	blocks, err := s.b.BlocksByRange(ctx, req.GetStartNum(), req.GetEndNum())
	if err != nil {
		return readErr(err, &api.BlockList{})
	}
	return &api.BlockList{Block: blocks}, nil
}

func (s *WalletServer) GetBlockByLimitNext2(ctx context.Context, req *api.BlockLimit) (*api.BlockListExtention, error) {
	blocks, err := s.b.BlocksByRange(ctx, req.GetStartNum(), req.GetEndNum())
	if err != nil {
		return readErr(err, &api.BlockListExtention{})
	}
	out := &api.BlockListExtention{}
	for _, blk := range blocks {
		out.Block = append(out.Block, blockExtention(blk))
	}
	return out, nil
}

// latestRange resolves "last n blocks" against the head: [head-n+1, head+1),
// clamped at 0. Heights above the head are omitted by BlocksByRange. As in
// java-tron, ok is false unless 0 < n < 100.
func latestRange(ctx context.Context, b backend.Backend, solid bool, n int64) (int64, int64, bool, error) {
	if n <= 0 || n >= backend.MaxBlockRange {
		return 0, 0, false, nil
	}
	headBlk, err := b.NowBlock(ctx, solid)
	if err != nil {
		if errors.Is(err, backend.ErrNotFound) {
			return 0, 0, false, nil
		}
		return 0, 0, false, err
	}
	end := blockNumOf(headBlk) + 1
	start := max(end-n, 0)
	if start >= end {
		return 0, 0, false, nil
	}
	return start, end, true, nil
}

func (s *WalletServer) GetBlockByLatestNum(ctx context.Context, req *api.NumberMessage) (*api.BlockList, error) {
	start, end, ok, err := latestRange(ctx, s.b, false, req.GetNum())
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	if !ok {
		return &api.BlockList{}, nil
	}
	blocks, err := s.b.BlocksByRange(ctx, start, end)
	if err != nil {
		return readErr(err, &api.BlockList{})
	}
	return &api.BlockList{Block: blocks}, nil
}

func (s *WalletServer) GetBlockByLatestNum2(ctx context.Context, req *api.NumberMessage) (*api.BlockListExtention, error) {
	start, end, ok, err := latestRange(ctx, s.b, false, req.GetNum())
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	if !ok {
		return &api.BlockListExtention{}, nil
	}
	blocks, err := s.b.BlocksByRange(ctx, start, end)
	if err != nil {
		return readErr(err, &api.BlockListExtention{})
	}
	out := &api.BlockListExtention{}
	for _, blk := range blocks {
		out.Block = append(out.Block, blockExtention(blk))
	}
	return out, nil
}

func fetchTxCountByBlockNum(ctx context.Context, b backend.Backend, solid bool, req *api.NumberMessage) (*api.NumberMessage, error) {
	blk, err := b.BlockByNum(ctx, req.GetNum(), solid)
	if err != nil {
		return readErr(err, &api.NumberMessage{})
	}
	return &api.NumberMessage{Num: int64(len(blk.GetTransactions()))}, nil
}

func (s *WalletServer) GetTransactionCountByBlockNum(ctx context.Context, req *api.NumberMessage) (*api.NumberMessage, error) {
	return fetchTxCountByBlockNum(ctx, s.b, false, req)
}

// --- transactions & receipts ---

func fetchTxByID(ctx context.Context, b backend.Backend, solid bool, req *api.BytesMessage) (*core.Transaction, error) {
	id, err := parseTxID(req.GetValue())
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	tx, err := b.TransactionByID(ctx, id, solid)
	if err != nil {
		return readErr(err, &core.Transaction{})
	}
	return tx, nil
}

func fetchTxInfoByID(ctx context.Context, b backend.Backend, solid bool, req *api.BytesMessage) (*core.TransactionInfo, error) {
	id, err := parseTxID(req.GetValue())
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	info, err := b.TransactionInfoByID(ctx, id, solid)
	if err != nil {
		return readErr(err, &core.TransactionInfo{})
	}
	return info, nil
}

func fetchTxInfosByBlockNum(ctx context.Context, b backend.Backend, solid bool, req *api.NumberMessage) (*api.TransactionInfoList, error) {
	if solid {
		// Gate on the solidified block first (backend docs prescribe this).
		if _, err := b.BlockByNum(ctx, req.GetNum(), true); err != nil {
			return readErr(err, &api.TransactionInfoList{})
		}
	}
	infos, err := b.TransactionInfosByBlockNum(ctx, req.GetNum(), solid)
	if err != nil {
		return readErr(err, &api.TransactionInfoList{})
	}
	return &api.TransactionInfoList{TransactionInfo: infos}, nil
}

func (s *WalletServer) GetTransactionById(ctx context.Context, req *api.BytesMessage) (*core.Transaction, error) {
	return fetchTxByID(ctx, s.b, false, req)
}

func (s *WalletServer) GetTransactionInfoById(ctx context.Context, req *api.BytesMessage) (*core.TransactionInfo, error) {
	return fetchTxInfoByID(ctx, s.b, false, req)
}

func (s *WalletServer) GetTransactionInfoByBlockNum(ctx context.Context, req *api.NumberMessage) (*api.TransactionInfoList, error) {
	return fetchTxInfosByBlockNum(ctx, s.b, false, req)
}

func (s *WalletServer) GetTransactionSignWeight(ctx context.Context, req *core.Transaction) (*api.TransactionSignWeight, error) {
	w, err := s.b.GetTransactionSignWeight(ctx, req)
	if err != nil {
		// The zero result.code means success, so it must be set.
		return &api.TransactionSignWeight{
			Result: &api.TransactionSignWeight_Result{
				Code:    api.TransactionSignWeight_Result_OTHER_ERROR,
				Message: status.Convert(backend.GRPCError(err)).Message(),
			},
			Transaction: &api.TransactionExtention{Result: backend.ReturnFromError(err)},
		}, nil
	}
	if w == nil {
		w = &api.TransactionSignWeight{}
	}
	return w, nil
}

func (s *WalletServer) GetTransactionApprovedList(ctx context.Context, req *core.Transaction) (*api.TransactionApprovedList, error) {
	l, err := s.b.GetTransactionApprovedList(ctx, req)
	if err != nil {
		// The zero result.code means success, so it must be set.
		return &api.TransactionApprovedList{
			Result: &api.TransactionApprovedList_Result{
				Code:    api.TransactionApprovedList_Result_OTHER_ERROR,
				Message: status.Convert(backend.GRPCError(err)).Message(),
			},
			Transaction: &api.TransactionExtention{Result: backend.ReturnFromError(err)},
		}, nil
	}
	if l == nil {
		l = &api.TransactionApprovedList{}
	}
	return l, nil
}

// --- contracts ---

func (s *WalletServer) GetContract(ctx context.Context, req *api.BytesMessage) (*core.SmartContract, error) {
	addr, err := parseAddress(req.GetValue())
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	c, err := s.b.GetContract(ctx, addr)
	if err != nil {
		return readErr(err, &core.SmartContract{})
	}
	return c, nil
}

func (s *WalletServer) GetContractInfo(ctx context.Context, req *api.BytesMessage) (*core.SmartContractDataWrapper, error) {
	addr, err := parseAddress(req.GetValue())
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	c, err := s.b.GetContractInfo(ctx, addr)
	if err != nil {
		return readErr(err, &core.SmartContractDataWrapper{})
	}
	return c, nil
}

// --- delegation / staking ---

func fetchDelegatedResource(ctx context.Context, b backend.Backend, solid bool, req *api.DelegatedResourceMessage) (*api.DelegatedResourceList, error) {
	from, err := parseAddress(req.GetFromAddress())
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	to, err := parseAddress(req.GetToAddress())
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	list, err := b.GetDelegatedResourceV2(ctx, from, to, solid)
	if err != nil {
		return readErr(err, &api.DelegatedResourceList{})
	}
	return list, nil
}

func fetchDelegatedIndex(ctx context.Context, b backend.Backend, solid bool, req *api.BytesMessage) (*core.DelegatedResourceAccountIndex, error) {
	addr, err := parseAddress(req.GetValue())
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	idx, err := b.GetDelegatedResourceAccountIndexV2(ctx, addr, solid)
	if err != nil {
		return readErr(err, &core.DelegatedResourceAccountIndex{})
	}
	return idx, nil
}

func fetchCanDelegatedMaxSize(ctx context.Context, b backend.Backend, solid bool, req *api.CanDelegatedMaxSizeRequestMessage) (*api.CanDelegatedMaxSizeResponseMessage, error) {
	addr, err := parseAddress(req.GetOwnerAddress())
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	n, err := b.GetCanDelegatedMaxSize(ctx, addr, req.GetType(), solid)
	if err != nil {
		return readErr(err, &api.CanDelegatedMaxSizeResponseMessage{})
	}
	return &api.CanDelegatedMaxSizeResponseMessage{MaxSize: n}, nil
}

func fetchAvailableUnfreezeCount(ctx context.Context, b backend.Backend, solid bool, req *api.GetAvailableUnfreezeCountRequestMessage) (*api.GetAvailableUnfreezeCountResponseMessage, error) {
	addr, err := parseAddress(req.GetOwnerAddress())
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	n, err := b.GetAvailableUnfreezeCount(ctx, addr, solid)
	if err != nil {
		return readErr(err, &api.GetAvailableUnfreezeCountResponseMessage{})
	}
	return &api.GetAvailableUnfreezeCountResponseMessage{Count: n}, nil
}

func fetchCanWithdrawUnfreezeAmount(ctx context.Context, b backend.Backend, solid bool, req *api.CanWithdrawUnfreezeAmountRequestMessage) (*api.CanWithdrawUnfreezeAmountResponseMessage, error) {
	addr, err := parseAddress(req.GetOwnerAddress())
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	n, err := b.GetCanWithdrawUnfreezeAmount(ctx, addr, req.GetTimestamp(), solid)
	if err != nil {
		return readErr(err, &api.CanWithdrawUnfreezeAmountResponseMessage{})
	}
	return &api.CanWithdrawUnfreezeAmountResponseMessage{Amount: n}, nil
}

func (s *WalletServer) GetDelegatedResource(ctx context.Context, req *api.DelegatedResourceMessage) (*api.DelegatedResourceList, error) {
	return fetchDelegatedResource(ctx, s.b, false, req)
}

func (s *WalletServer) GetDelegatedResourceV2(ctx context.Context, req *api.DelegatedResourceMessage) (*api.DelegatedResourceList, error) {
	return fetchDelegatedResource(ctx, s.b, false, req)
}

func (s *WalletServer) GetDelegatedResourceAccountIndex(ctx context.Context, req *api.BytesMessage) (*core.DelegatedResourceAccountIndex, error) {
	return fetchDelegatedIndex(ctx, s.b, false, req)
}

func (s *WalletServer) GetDelegatedResourceAccountIndexV2(ctx context.Context, req *api.BytesMessage) (*core.DelegatedResourceAccountIndex, error) {
	return fetchDelegatedIndex(ctx, s.b, false, req)
}

func (s *WalletServer) GetCanDelegatedMaxSize(ctx context.Context, req *api.CanDelegatedMaxSizeRequestMessage) (*api.CanDelegatedMaxSizeResponseMessage, error) {
	return fetchCanDelegatedMaxSize(ctx, s.b, false, req)
}

func (s *WalletServer) GetAvailableUnfreezeCount(ctx context.Context, req *api.GetAvailableUnfreezeCountRequestMessage) (*api.GetAvailableUnfreezeCountResponseMessage, error) {
	return fetchAvailableUnfreezeCount(ctx, s.b, false, req)
}

func (s *WalletServer) GetCanWithdrawUnfreezeAmount(ctx context.Context, req *api.CanWithdrawUnfreezeAmountRequestMessage) (*api.CanWithdrawUnfreezeAmountResponseMessage, error) {
	return fetchCanWithdrawUnfreezeAmount(ctx, s.b, false, req)
}

// --- assets ---

func fetchAssetIssueList(ctx context.Context, b backend.Backend, solid bool) (*api.AssetIssueList, error) {
	list, err := b.ListAssetIssues(ctx, solid)
	if err != nil {
		return readErr(err, &api.AssetIssueList{})
	}
	return &api.AssetIssueList{AssetIssue: list}, nil
}

func fetchPaginatedAssetIssueList(ctx context.Context, b backend.Backend, solid bool, req *api.PaginatedMessage) (*api.AssetIssueList, error) {
	list, err := b.ListAssetIssues(ctx, solid)
	if err != nil {
		return readErr(err, &api.AssetIssueList{})
	}
	return &api.AssetIssueList{AssetIssue: paginate(list, req)}, nil
}

func fetchAssetIssueByName(ctx context.Context, b backend.Backend, solid bool, req *api.BytesMessage) (*core.AssetIssueContract, error) {
	list, err := b.ListAssetIssues(ctx, solid)
	if err != nil {
		return readErr(err, &core.AssetIssueContract{})
	}
	for _, a := range list {
		if bytes.Equal(a.GetName(), req.GetValue()) {
			return a, nil
		}
	}
	return &core.AssetIssueContract{}, nil
}

func fetchAssetIssueListByName(ctx context.Context, b backend.Backend, solid bool, req *api.BytesMessage) (*api.AssetIssueList, error) {
	out, err := AssetIssuesByName(ctx, b, solid, req.GetValue())
	if err != nil {
		return readErr(err, &api.AssetIssueList{})
	}
	return out, nil
}

func fetchAssetIssueById(ctx context.Context, b backend.Backend, solid bool, req *api.BytesMessage) (*core.AssetIssueContract, error) {
	a, err := b.GetAssetIssueByID(ctx, string(req.GetValue()), solid)
	if err != nil {
		return readErr(err, &core.AssetIssueContract{})
	}
	return a, nil
}

func (s *WalletServer) GetAssetIssueList(ctx context.Context, req *api.EmptyMessage) (*api.AssetIssueList, error) {
	return fetchAssetIssueList(ctx, s.b, false)
}

func (s *WalletServer) GetPaginatedAssetIssueList(ctx context.Context, req *api.PaginatedMessage) (*api.AssetIssueList, error) {
	return fetchPaginatedAssetIssueList(ctx, s.b, false, req)
}

func (s *WalletServer) GetAssetIssueByName(ctx context.Context, req *api.BytesMessage) (*core.AssetIssueContract, error) {
	return fetchAssetIssueByName(ctx, s.b, false, req)
}

func (s *WalletServer) GetAssetIssueListByName(ctx context.Context, req *api.BytesMessage) (*api.AssetIssueList, error) {
	return fetchAssetIssueListByName(ctx, s.b, false, req)
}

func (s *WalletServer) GetAssetIssueById(ctx context.Context, req *api.BytesMessage) (*core.AssetIssueContract, error) {
	return fetchAssetIssueById(ctx, s.b, false, req)
}

func (s *WalletServer) GetAssetIssueByAccount(ctx context.Context, req *core.Account) (*api.AssetIssueList, error) {
	addr, err := parseAddress(req.GetAddress())
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	out, err := AssetIssuesByOwner(ctx, s.b, false, addr)
	if err != nil {
		return readErr(err, &api.AssetIssueList{})
	}
	return out, nil
}

// --- witnesses & governance ---

func fetchListWitnesses(ctx context.Context, b backend.Backend, solid bool) (*api.WitnessList, error) {
	list, err := b.ListWitnesses(ctx, solid)
	if err != nil {
		return readErr(err, &api.WitnessList{})
	}
	return &api.WitnessList{Witnesses: list}, nil
}

func fetchPaginatedWitnesses(ctx context.Context, b backend.Backend, solid bool, req *api.PaginatedMessage) (*api.WitnessList, error) {
	list, err := b.ListWitnesses(ctx, solid)
	if err != nil {
		return readErr(err, &api.WitnessList{})
	}
	return &api.WitnessList{Witnesses: paginate(list, req)}, nil
}

func (s *WalletServer) ListWitnesses(ctx context.Context, req *api.EmptyMessage) (*api.WitnessList, error) {
	return fetchListWitnesses(ctx, s.b, false)
}

func (s *WalletServer) GetPaginatedNowWitnessList(ctx context.Context, req *api.PaginatedMessage) (*api.WitnessList, error) {
	return fetchPaginatedWitnesses(ctx, s.b, false, req)
}

func (s *WalletServer) ListProposals(ctx context.Context, req *api.EmptyMessage) (*api.ProposalList, error) {
	list, err := s.b.ListProposals(ctx)
	if err != nil {
		return readErr(err, &api.ProposalList{})
	}
	return &api.ProposalList{Proposals: list}, nil
}

func (s *WalletServer) GetPaginatedProposalList(ctx context.Context, req *api.PaginatedMessage) (*api.ProposalList, error) {
	list, err := s.b.ListProposals(ctx)
	if err != nil {
		return readErr(err, &api.ProposalList{})
	}
	return &api.ProposalList{Proposals: paginate(list, req)}, nil
}

func (s *WalletServer) GetProposalById(ctx context.Context, req *api.BytesMessage) (*core.Proposal, error) {
	v := req.GetValue()
	var id int64
	switch {
	case len(v) == 8: // 8-byte big-endian int64
		id = int64(binary.BigEndian.Uint64(v))
	default:
		n, err := strconv.ParseInt(strings.TrimSpace(string(v)), 10, 64)
		if err != nil {
			return &core.Proposal{}, nil
		}
		id = n
	}
	p, err := s.b.GetProposalByID(ctx, id)
	if err != nil {
		return readErr(err, &core.Proposal{})
	}
	return p, nil
}

func fetchRewardInfo(ctx context.Context, b backend.Backend, solid bool, req *api.BytesMessage) (*api.NumberMessage, error) {
	addr, err := parseAddress(req.GetValue())
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	n, err := b.GetReward(ctx, addr, solid)
	if err != nil {
		return readErr(err, &api.NumberMessage{})
	}
	return &api.NumberMessage{Num: n}, nil
}

func fetchBrokerageInfo(ctx context.Context, b backend.Backend, solid bool, req *api.BytesMessage) (*api.NumberMessage, error) {
	addr, err := parseAddress(req.GetValue())
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	n, err := b.GetBrokerage(ctx, addr, solid)
	if err != nil {
		return readErr(err, &api.NumberMessage{})
	}
	return &api.NumberMessage{Num: n}, nil
}

func (s *WalletServer) GetRewardInfo(ctx context.Context, req *api.BytesMessage) (*api.NumberMessage, error) {
	return fetchRewardInfo(ctx, s.b, false, req)
}

func (s *WalletServer) GetBrokerageInfo(ctx context.Context, req *api.BytesMessage) (*api.NumberMessage, error) {
	return fetchBrokerageInfo(ctx, s.b, false, req)
}

// --- prices ---

func (s *WalletServer) GetEnergyPrices(ctx context.Context, req *api.EmptyMessage) (*api.PricesResponseMessage, error) {
	return prices(ctx, s.b, backend.EnergyPrice, false)
}

func (s *WalletServer) GetBandwidthPrices(ctx context.Context, req *api.EmptyMessage) (*api.PricesResponseMessage, error) {
	return prices(ctx, s.b, backend.BandwidthPrice, false)
}

func (s *WalletServer) GetMemoFee(ctx context.Context, req *api.EmptyMessage) (*api.PricesResponseMessage, error) {
	v, err := MemoFeePrices(ctx, s.b)
	if err != nil {
		return readErr(err, &api.PricesResponseMessage{})
	}
	return v, nil
}

// --- broadcast ---

func (s *WalletServer) BroadcastTransaction(ctx context.Context, tx *core.Transaction) (*api.Return, error) {
	res, err := s.b.BroadcastTransaction(ctx, tx)
	if err != nil {
		return backend.ReturnFromError(err), nil
	}
	if res == nil {
		return backend.ReturnFromError(backend.Errorf(backend.ErrRejected, "empty broadcast result")), nil
	}
	return res.Return(), nil
}

// BroadcastHex is a plain Go helper (not a proto RPC): it hex-decodes a
// serialized core.Transaction and broadcasts it. Any decode failure is an
// in-band rejected Return, never a gRPC error.
func (s *WalletServer) BroadcastHex(ctx context.Context, rawHex string) (*api.Return, error) {
	t := strings.TrimSpace(rawHex)
	t = strings.TrimPrefix(t, "0x")
	t = strings.TrimPrefix(t, "0X")
	raw, err := hex.DecodeString(t)
	if err != nil {
		return backend.ReturnFromError(backend.Errorf(backend.ErrInvalidArgument, "hex decode: %v", err)), nil
	}
	tx := &core.Transaction{}
	if err := proto.Unmarshal(raw, tx); err != nil {
		return backend.ReturnFromError(backend.Errorf(backend.ErrInvalidArgument, "unmarshal transaction: %v", err)), nil
	}
	return s.BroadcastTransaction(ctx, tx)
}

// CreateCommonTransaction wraps an already-built transaction in an
// extention (java-tron's createcommontransaction).
func (s *WalletServer) CreateCommonTransaction(ctx context.Context, req *core.Transaction) (*api.TransactionExtention, error) {
	if req == nil {
		return &api.TransactionExtention{Result: backend.ReturnFromError(
			backend.Errorf(backend.ErrInvalidTransaction, "nil transaction"))}, nil
	}
	id, err := tronjson.TxID(req)
	if err != nil {
		return &api.TransactionExtention{Result: backend.ReturnFromError(
			backend.Errorf(backend.ErrInvalidTransaction, "txid: %v", err))}, nil
	}
	return &api.TransactionExtention{
		Transaction: req,
		Txid:        id.Bytes(),
		Result:      &api.Return{Result: true, Code: api.Return_SUCCESS},
	}, nil
}

// --- simulated calls ---

func fetchTriggerConstant(ctx context.Context, b backend.Backend, solid bool, req *core.TriggerSmartContract) (*api.TransactionExtention, error) {
	// This pb generation has no fee_limit field on TriggerSmartContract.
	res, err := b.TriggerConstantContract(ctx, req, backend.CallOpts{Solid: solid, FeeLimit: 0})
	if err != nil {
		return &api.TransactionExtention{Result: backend.ReturnFromError(err)}, nil
	}
	if res == nil || res.Extention == nil {
		return &api.TransactionExtention{Result: backend.ReturnFromError(backend.Errorf(backend.ErrRejected, "empty simulation result"))}, nil
	}
	return res.Extention, nil
}

func fetchEstimateEnergy(ctx context.Context, b backend.Backend, solid bool, req *core.TriggerSmartContract) (*api.EstimateEnergyMessage, error) {
	res, err := b.TriggerConstantContract(ctx, req, backend.CallOpts{Solid: solid, Estimate: true, FeeLimit: 0})
	if err != nil {
		return &api.EstimateEnergyMessage{Result: backend.ReturnFromError(err)}, nil
	}
	if res == nil {
		return &api.EstimateEnergyMessage{Result: backend.ReturnFromError(backend.Errorf(backend.ErrRejected, "empty simulation result"))}, nil
	}
	return res.EstimateMessage(), nil
}

func (s *WalletServer) TriggerConstantContract(ctx context.Context, req *core.TriggerSmartContract) (*api.TransactionExtention, error) {
	return fetchTriggerConstant(ctx, s.b, false, req)
}

func (s *WalletServer) EstimateEnergy(ctx context.Context, req *core.TriggerSmartContract) (*api.EstimateEnergyMessage, error) {
	return fetchEstimateEnergy(ctx, s.b, false, req)
}

// --- unsigned transaction builders ---
//
// *2 RPCs return *api.TransactionExtention via s.builder; legacy RPCs
// return *core.Transaction via s.builderTx. TriggerContract /
// DeployContract pass req.FeeLimit when the pb carries one (it does not
// in this generation, so 0); every other builder passes 0.

// extention builders

func (s *WalletServer) CreateTransaction2(ctx context.Context, req *core.TransferContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) UpdateAccount2(ctx context.Context, req *core.AccountUpdateContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) UpdateSetting(ctx context.Context, req *core.UpdateSettingContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) UpdateEnergyLimit(ctx context.Context, req *core.UpdateEnergyLimitContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) VoteWitnessAccount2(ctx context.Context, req *core.VoteWitnessContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) CreateAssetIssue2(ctx context.Context, req *core.AssetIssueContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) UpdateWitness2(ctx context.Context, req *core.WitnessUpdateContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) CreateAccount2(ctx context.Context, req *core.AccountCreateContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) CreateWitness2(ctx context.Context, req *core.WitnessCreateContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) TransferAsset2(ctx context.Context, req *core.TransferAssetContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) ParticipateAssetIssue2(ctx context.Context, req *core.ParticipateAssetIssueContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) FreezeBalance2(ctx context.Context, req *core.FreezeBalanceContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) FreezeBalanceV2(ctx context.Context, req *core.FreezeBalanceV2Contract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) UnfreezeBalance2(ctx context.Context, req *core.UnfreezeBalanceContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) UnfreezeBalanceV2(ctx context.Context, req *core.UnfreezeBalanceV2Contract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) UnfreezeAsset2(ctx context.Context, req *core.UnfreezeAssetContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) WithdrawBalance2(ctx context.Context, req *core.WithdrawBalanceContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) WithdrawExpireUnfreeze(ctx context.Context, req *core.WithdrawExpireUnfreezeContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) DelegateResource(ctx context.Context, req *core.DelegateResourceContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) UnDelegateResource(ctx context.Context, req *core.UnDelegateResourceContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) CancelAllUnfreezeV2(ctx context.Context, req *core.CancelAllUnfreezeV2Contract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) UpdateAsset2(ctx context.Context, req *core.UpdateAssetContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) ProposalCreate(ctx context.Context, req *core.ProposalCreateContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) ProposalApprove(ctx context.Context, req *core.ProposalApproveContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) ProposalDelete(ctx context.Context, req *core.ProposalDeleteContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) BuyStorage(ctx context.Context, req *core.BuyStorageContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) BuyStorageBytes(ctx context.Context, req *core.BuyStorageBytesContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) SellStorage(ctx context.Context, req *core.SellStorageContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) ExchangeCreate(ctx context.Context, req *core.ExchangeCreateContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) ExchangeInject(ctx context.Context, req *core.ExchangeInjectContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) ExchangeWithdraw(ctx context.Context, req *core.ExchangeWithdrawContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) ExchangeTransaction(ctx context.Context, req *core.ExchangeTransactionContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) MarketSellAsset(ctx context.Context, req *core.MarketSellAssetContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) MarketCancelOrder(ctx context.Context, req *core.MarketCancelOrderContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) AccountPermissionUpdate(ctx context.Context, req *core.AccountPermissionUpdateContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) UpdateBrokerage(ctx context.Context, req *core.UpdateBrokerageContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) DeployContract(ctx context.Context, req *core.CreateSmartContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) TriggerContract(ctx context.Context, req *core.TriggerSmartContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}
func (s *WalletServer) ClearContractABI(ctx context.Context, req *core.ClearABIContract) (*api.TransactionExtention, error) {
	return s.builder(ctx, req, 0), nil
}

// legacy *core.Transaction builders

func (s *WalletServer) CreateTransaction(ctx context.Context, req *core.TransferContract) (*core.Transaction, error) {
	return s.builderTx(ctx, req)
}
func (s *WalletServer) UpdateAccount(ctx context.Context, req *core.AccountUpdateContract) (*core.Transaction, error) {
	return s.builderTx(ctx, req)
}
func (s *WalletServer) VoteWitnessAccount(ctx context.Context, req *core.VoteWitnessContract) (*core.Transaction, error) {
	return s.builderTx(ctx, req)
}
func (s *WalletServer) CreateAssetIssue(ctx context.Context, req *core.AssetIssueContract) (*core.Transaction, error) {
	return s.builderTx(ctx, req)
}
func (s *WalletServer) UpdateWitness(ctx context.Context, req *core.WitnessUpdateContract) (*core.Transaction, error) {
	return s.builderTx(ctx, req)
}
func (s *WalletServer) CreateAccount(ctx context.Context, req *core.AccountCreateContract) (*core.Transaction, error) {
	return s.builderTx(ctx, req)
}
func (s *WalletServer) CreateWitness(ctx context.Context, req *core.WitnessCreateContract) (*core.Transaction, error) {
	return s.builderTx(ctx, req)
}
func (s *WalletServer) TransferAsset(ctx context.Context, req *core.TransferAssetContract) (*core.Transaction, error) {
	return s.builderTx(ctx, req)
}
func (s *WalletServer) ParticipateAssetIssue(ctx context.Context, req *core.ParticipateAssetIssueContract) (*core.Transaction, error) {
	return s.builderTx(ctx, req)
}
func (s *WalletServer) FreezeBalance(ctx context.Context, req *core.FreezeBalanceContract) (*core.Transaction, error) {
	return s.builderTx(ctx, req)
}
func (s *WalletServer) UnfreezeBalance(ctx context.Context, req *core.UnfreezeBalanceContract) (*core.Transaction, error) {
	return s.builderTx(ctx, req)
}
func (s *WalletServer) UnfreezeAsset(ctx context.Context, req *core.UnfreezeAssetContract) (*core.Transaction, error) {
	return s.builderTx(ctx, req)
}
func (s *WalletServer) WithdrawBalance(ctx context.Context, req *core.WithdrawBalanceContract) (*core.Transaction, error) {
	return s.builderTx(ctx, req)
}
func (s *WalletServer) UpdateAsset(ctx context.Context, req *core.UpdateAssetContract) (*core.Transaction, error) {
	return s.builderTx(ctx, req)
}
func (s *WalletServer) SetAccountId(ctx context.Context, req *core.SetAccountIdContract) (*core.Transaction, error) {
	return s.builderTx(ctx, req)
}
