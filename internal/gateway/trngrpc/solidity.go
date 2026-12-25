package trngrpc

import (
	"context"

	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
)

// WalletSolidity subset. Methods pass solid=true to the shared helpers in
// wallet.go. GetBlock by hex ID gates on the solid head height (BlockByID
// has no solid parameter), and GetTransactionInfoByBlockNum gates with
// BlockByNum(num, true) as the backend prescribes.
//
// NOTE: GetEnergyPrices and GetBandwidthPrices are the exception: they come
// from ChainParameters, which has no solid view because the WalletSolidity
// service has no GetChainParameters to read it from. They return head values.

func (s *WalletSolidityServer) GetAccount(ctx context.Context, req *core.Account) (*core.Account, error) {
	return fetchAccount(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) GetAccountById(ctx context.Context, req *core.Account) (*core.Account, error) {
	return fetchAccountByID(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) ListWitnesses(ctx context.Context, req *api.EmptyMessage) (*api.WitnessList, error) {
	return fetchListWitnesses(ctx, s.b, true)
}

func (s *WalletSolidityServer) GetPaginatedNowWitnessList(ctx context.Context, req *api.PaginatedMessage) (*api.WitnessList, error) {
	return fetchPaginatedWitnesses(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) GetAssetIssueList(ctx context.Context, req *api.EmptyMessage) (*api.AssetIssueList, error) {
	return fetchAssetIssueList(ctx, s.b, true)
}

func (s *WalletSolidityServer) GetPaginatedAssetIssueList(ctx context.Context, req *api.PaginatedMessage) (*api.AssetIssueList, error) {
	return fetchPaginatedAssetIssueList(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) GetAssetIssueByName(ctx context.Context, req *api.BytesMessage) (*core.AssetIssueContract, error) {
	return fetchAssetIssueByName(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) GetAssetIssueListByName(ctx context.Context, req *api.BytesMessage) (*api.AssetIssueList, error) {
	return fetchAssetIssueListByName(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) GetAssetIssueById(ctx context.Context, req *api.BytesMessage) (*core.AssetIssueContract, error) {
	return fetchAssetIssueById(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) GetNowBlock(ctx context.Context, req *api.EmptyMessage) (*core.Block, error) {
	return fetchNowBlock(ctx, s.b, true)
}

func (s *WalletSolidityServer) GetNowBlock2(ctx context.Context, req *api.EmptyMessage) (*api.BlockExtention, error) {
	return fetchNowBlock2(ctx, s.b, true)
}

func (s *WalletSolidityServer) GetBlockByNum(ctx context.Context, req *api.NumberMessage) (*core.Block, error) {
	return fetchBlockByNum(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) GetBlockByNum2(ctx context.Context, req *api.NumberMessage) (*api.BlockExtention, error) {
	return fetchBlockByNum2(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) GetBlock(ctx context.Context, req *api.BlockReq) (*api.BlockExtention, error) {
	return fetchBlock(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) GetTransactionCountByBlockNum(ctx context.Context, req *api.NumberMessage) (*api.NumberMessage, error) {
	return fetchTxCountByBlockNum(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) GetDelegatedResource(ctx context.Context, req *api.DelegatedResourceMessage) (*api.DelegatedResourceList, error) {
	return fetchDelegatedResource(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) GetDelegatedResourceV2(ctx context.Context, req *api.DelegatedResourceMessage) (*api.DelegatedResourceList, error) {
	return fetchDelegatedResource(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) GetDelegatedResourceAccountIndex(ctx context.Context, req *api.BytesMessage) (*core.DelegatedResourceAccountIndex, error) {
	return fetchDelegatedIndex(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) GetDelegatedResourceAccountIndexV2(ctx context.Context, req *api.BytesMessage) (*core.DelegatedResourceAccountIndex, error) {
	return fetchDelegatedIndex(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) GetCanDelegatedMaxSize(ctx context.Context, req *api.CanDelegatedMaxSizeRequestMessage) (*api.CanDelegatedMaxSizeResponseMessage, error) {
	return fetchCanDelegatedMaxSize(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) GetAvailableUnfreezeCount(ctx context.Context, req *api.GetAvailableUnfreezeCountRequestMessage) (*api.GetAvailableUnfreezeCountResponseMessage, error) {
	return fetchAvailableUnfreezeCount(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) GetCanWithdrawUnfreezeAmount(ctx context.Context, req *api.CanWithdrawUnfreezeAmountRequestMessage) (*api.CanWithdrawUnfreezeAmountResponseMessage, error) {
	return fetchCanWithdrawUnfreezeAmount(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) GetTransactionById(ctx context.Context, req *api.BytesMessage) (*core.Transaction, error) {
	return fetchTxByID(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) GetTransactionInfoById(ctx context.Context, req *api.BytesMessage) (*core.TransactionInfo, error) {
	return fetchTxInfoByID(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) GetTransactionInfoByBlockNum(ctx context.Context, req *api.NumberMessage) (*api.TransactionInfoList, error) {
	return fetchTxInfosByBlockNum(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) TriggerConstantContract(ctx context.Context, req *core.TriggerSmartContract) (*api.TransactionExtention, error) {
	return fetchTriggerConstant(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) EstimateEnergy(ctx context.Context, req *core.TriggerSmartContract) (*api.EstimateEnergyMessage, error) {
	return fetchEstimateEnergy(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) GetRewardInfo(ctx context.Context, req *api.BytesMessage) (*api.NumberMessage, error) {
	return fetchRewardInfo(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) GetBrokerageInfo(ctx context.Context, req *api.BytesMessage) (*api.NumberMessage, error) {
	return fetchBrokerageInfo(ctx, s.b, true, req)
}

func (s *WalletSolidityServer) GetBandwidthPrices(ctx context.Context, req *api.EmptyMessage) (*api.PricesResponseMessage, error) {
	return prices(ctx, s.b, bandwidthKeys...)
}

func (s *WalletSolidityServer) GetEnergyPrices(ctx context.Context, req *api.EmptyMessage) (*api.PricesResponseMessage, error) {
	return prices(ctx, s.b, energyKeys...)
}
