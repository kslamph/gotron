// Package backend is the protocol-agnostic service contract between
// gotron's engines (devnet, fork, follower) and every consumer surface (the
// embeddable SDK and the gRPC, streaming, HTTP and JSON-RPC gateways).
// Gateways translate wire formats; all domain semantics live behind Backend.
//
// Rules every implementation follows:
//
//   - A missing object is an error matching ErrNotFound, never (nil, nil) or
//     an empty message. Empty lists are valid results.
//   - A capability the engine cannot provide is ErrUnsupportedInFollowerMode
//     (follower), never an empty or partial answer.
//   - solid=true reads the solidified view. Anything newer than the solid
//     height is ErrNotFound; head data is never served as solid.
//   - Returned messages are shared and must not be mutated by callers.
//   - Methods are safe for concurrent use.
//
// Errors are mapped to each protocol by the helpers in errors.go.
package backend

import (
	"context"

	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
)

// Backend is the full kernel service contract.
type Backend interface {
	NodeReader
	ChainReader
	StateReader
	TxService
	Broadcaster
	EventSource

	// Admin returns the dev/fork controls, or (nil, false) in follower mode.
	Admin() (AdminBackend, bool)
}

// NodeReader describes the node and its chain.
type NodeReader interface {
	Mode() Mode
	ChainID() uint64
	GenesisBlockID() tron.BlockID
	NodeInfo(ctx context.Context) (*core.NodeInfo, error)
	ChainParameters(ctx context.Context) ([]*core.ChainParameters_ChainParameter, error)
	ListNodes(ctx context.Context) ([]*api.Node, error)
	// PriceHistory is the price history of kind as "<timestamp>:<value>"
	// entries joined by commas. The head view holds only the current price.
	PriceHistory(ctx context.Context, kind PriceKind, solid bool) (string, error)
}

// ChainReader reads blocks, transactions and receipts.
type ChainReader interface {
	NowBlock(ctx context.Context, solid bool) (*core.Block, error)
	BlockByNum(ctx context.Context, num int64, solid bool) (*core.Block, error)
	BlockByID(ctx context.Context, id tron.BlockID) (*core.Block, error)
	// BlocksByRange returns blocks [start, end), as java-tron's
	// getblockbylimitnext does. end-start must be in 1..MaxBlockRange
	// (CheckBlockRange). Heights above the head are omitted; the result
	// never has a gap or a missing lower part.
	BlocksByRange(ctx context.Context, start, end int64) ([]*core.Block, error)
	TransactionByID(ctx context.Context, id tron.TxID, solid bool) (*core.Transaction, error)
	TransactionInfoByID(ctx context.Context, id tron.TxID, solid bool) (*core.TransactionInfo, error)
	// TransactionInfosByBlockNum with solid=true is for a solidity gateway,
	// which also checks num with BlockByNum(ctx, num, true): an upstream
	// may answer a block it does not have with an empty list.
	TransactionInfosByBlockNum(ctx context.Context, num int64, solid bool) ([]*core.TransactionInfo, error)
}

// StateReader reads account, resource, contract, asset and governance state.
// Methods taking solid read the solidified view when it is true; the others
// have the head view only.
type StateReader interface {
	GetAccount(ctx context.Context, addr tron.Address, solid bool) (*core.Account, error)
	// GetAccountByID looks the account up by the id SetAccountId gave it,
	// ignoring case.
	GetAccountByID(ctx context.Context, id []byte, solid bool) (*core.Account, error)
	GetAccountResource(ctx context.Context, addr tron.Address) (*api.AccountResourceMessage, error)
	GetAccountNet(ctx context.Context, addr tron.Address) (*api.AccountNetMessage, error)
	GetDelegatedResourceV2(ctx context.Context, from, to tron.Address, solid bool) (*api.DelegatedResourceList, error)
	GetDelegatedResourceAccountIndexV2(ctx context.Context, addr tron.Address, solid bool) (*core.DelegatedResourceAccountIndex, error)
	// GetCanDelegatedMaxSize takes resourceType 0 (bandwidth) or 1 (energy).
	GetCanDelegatedMaxSize(ctx context.Context, addr tron.Address, resourceType int32, solid bool) (int64, error)
	GetAvailableUnfreezeCount(ctx context.Context, addr tron.Address, solid bool) (int64, error)
	GetCanWithdrawUnfreezeAmount(ctx context.Context, addr tron.Address, timestampMs int64, solid bool) (int64, error)
	// GetContract returns the deployment record (creation bytecode, ABI).
	GetContract(ctx context.Context, addr tron.Address) (*core.SmartContract, error)
	// GetContractInfo adds the runtime code (eth_getCode).
	GetContractInfo(ctx context.Context, addr tron.Address) (*core.SmartContractDataWrapper, error)
	GetStorageAt(ctx context.Context, addr tron.Address, slot tron.Hash) (tron.Hash, error)
	// GetAssetIssueByID takes the decimal TRC-10 token ID.
	GetAssetIssueByID(ctx context.Context, id string, solid bool) (*core.AssetIssueContract, error)
	ListAssetIssues(ctx context.Context, solid bool) ([]*core.AssetIssueContract, error)
	ListWitnesses(ctx context.Context, solid bool) ([]*core.Witness, error)
	ListProposals(ctx context.Context) ([]*core.Proposal, error)
	GetProposalByID(ctx context.Context, id int64) (*core.Proposal, error)
	GetReward(ctx context.Context, addr tron.Address, solid bool) (int64, error)
	// GetBrokerage returns the witness brokerage percentage.
	GetBrokerage(ctx context.Context, addr tron.Address, solid bool) (int64, error)
}

// TxService builds, simulates and inspects transactions.
type TxService interface {
	// CreateTransaction builds an unsigned transaction. Zero opts fields are
	// filled by the engine from its chain head and clock. Implementations
	// build with BuildTransaction so the txID is the same on every surface.
	CreateTransaction(ctx context.Context, contractType core.Transaction_Contract_ContractType, contract proto.Message, opts BuildTxOpts) (*core.Transaction, tron.TxID, error)
	// TriggerConstantContract simulates a call without state changes. An
	// empty req.ContractAddress simulates deploying req.Data. A call that
	// ran and failed is a SimResult (see SimResult.Err) with a nil error; a
	// call that could not run is an error. Build results with NewSimResult.
	TriggerConstantContract(ctx context.Context, req *core.TriggerSmartContract, opts CallOpts) (*SimResult, error)
	GetTransactionSignWeight(ctx context.Context, tx *core.Transaction) (*api.TransactionSignWeight, error)
	GetTransactionApprovedList(ctx context.Context, tx *core.Transaction) (*api.TransactionApprovedList, error)
}

// Broadcaster submits signed transactions.
type Broadcaster interface {
	// BroadcastTransaction admits (devnet, fork) or propagates (follower) a
	// transaction. A rejected transaction is a result with Accepted=false
	// and a nil error (see Rejected); an error means no verdict was reached.
	BroadcastTransaction(ctx context.Context, tx *core.Transaction) (*BroadcastResult, error)
}

// EventSource exposes live streams and historical logs. Engines can embed
// BusStreams for everything except GetLogs.
type EventSource interface {
	Events() *eventbus.Bus
	SubscribeBlocks(ctx context.Context, filter eventbus.BlockFilter) (*eventbus.BlockSubscription, error)
	SubscribePendingTxs(ctx context.Context, filter eventbus.PendingTxFilter) (*eventbus.PendingTxSubscription, error)
	SubscribeLogs(ctx context.Context, filter eventbus.LogFilter) (*eventbus.LogSubscription, error)
	// GetLogs returns logs matching q in block and log-index order, with
	// 21-byte ContractAddress (build events with NewLogEvent).
	GetLogs(ctx context.Context, q LogQuery) ([]eventbus.ContractLogEvent, error)
}

// AdminBackend controls a devnet or fork chain.
type AdminBackend interface {
	Snapshot(ctx context.Context) (uint64, error)
	// Revert restores state and chain to a snapshot; unknown id is ErrNotFound.
	Revert(ctx context.Context, id uint64) error
	// Mine produces blocks and returns the last one.
	Mine(ctx context.Context, blocks uint64, timestampDeltaMs int64) (*core.Block, error)
	SetAccountBalance(ctx context.Context, addr tron.Address, balance tron.SUN) error
	// IncreaseTime advances chain time and returns the new offset in ms.
	IncreaseTime(ctx context.Context, deltaMs int64) (int64, error)
	SetChainParameter(ctx context.Context, key string, value int64) error

	// SetNextBlockTimestamp fixes the next block's timestamp, in ms, which
	// must be after the head block's. Later blocks continue from it.
	SetNextBlockTimestamp(ctx context.Context, timestampMs int64) error
	// SetAutomine switches between mining on admission and holding
	// transactions until Mine.
	SetAutomine(ctx context.Context, enabled bool) error
	Automine(ctx context.Context) (bool, error)
	// SetCode replaces an account's runtime code; empty code makes it a
	// non-contract.
	SetCode(ctx context.Context, addr tron.Address, code []byte) error
	SetStorageAt(ctx context.Context, addr tron.Address, slot, value tron.Hash) error
	// SetReward sets the reward the account can withdraw.
	SetReward(ctx context.Context, addr tron.Address, amount tron.SUN) error
	// Impersonate lets SendTransaction act for addr without its key.
	Impersonate(ctx context.Context, addr tron.Address) error
	StopImpersonating(ctx context.Context, addr tron.Address) error
	// UnlockedAccounts are the accounts configured as unlocked.
	UnlockedAccounts(ctx context.Context) ([]tron.Address, error)
	// SendTransaction builds, without any key, and submits a transaction
	// from an unlocked or impersonated account. Unlike BroadcastTransaction
	// a rejection is an error.
	SendTransaction(ctx context.Context, req SendTxRequest) (tron.TxID, error)
}

// SendTxRequest is an Ethereum-style transaction request.
type SendTxRequest struct {
	From tron.Address
	// To nil deploys Data as creation code.
	To    *tron.Address
	Value tron.SUN
	Data  []byte
	// Gas is an energy limit; 0 means a default.
	Gas int64
}

// BusStreams implements the streaming part of EventSource over Bus, which
// must be non-nil.
type BusStreams struct{ Bus *eventbus.Bus }

// Events returns the bus.
func (s BusStreams) Events() *eventbus.Bus { return s.Bus }

// SubscribeBlocks delegates to the bus.
func (s BusStreams) SubscribeBlocks(ctx context.Context, f eventbus.BlockFilter) (*eventbus.BlockSubscription, error) {
	return s.Bus.SubscribeBlocks(ctx, f)
}

// SubscribePendingTxs delegates to the bus.
func (s BusStreams) SubscribePendingTxs(ctx context.Context, f eventbus.PendingTxFilter) (*eventbus.PendingTxSubscription, error) {
	return s.Bus.SubscribePendingTxs(ctx, f)
}

// SubscribeLogs delegates to the bus.
func (s BusStreams) SubscribeLogs(ctx context.Context, f eventbus.LogFilter) (*eventbus.LogSubscription, error) {
	return s.Bus.SubscribeLogs(ctx, f)
}
