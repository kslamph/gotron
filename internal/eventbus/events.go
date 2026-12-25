// Package eventbus is gotron's unified in-process streaming engine. It
// powers both the embeddable SDK (pkg/gotron Subscribe* methods) and the
// gotron.v1.StreamService gRPC gateway: publishers (block miner, P2P receive
// loop, mempool) push events into a Bus, and any number of filtered
// subscribers follow them with an atomic ring-buffer replay -> live handoff.
//
// Publishers never block on a slow subscriber: delivery to each subscriber
// is a non-blocking channel send governed by that subscription's
// backpressure policy (see filter.go / bus.go).
package eventbus

import (
	"crypto/sha256"

	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
)

// BlockEventType classifies a BlockEvent. It mirrors the
// gotron.v1.BlockEventType enum in proto/gotron/v1/stream.proto.
type BlockEventType int

const (
	// BlockUnspecified is the zero value; it matches no typed filter entry
	// but is delivered to subscribers whose EventTypes filter is empty.
	BlockUnspecified BlockEventType = iota
	// BlockNew is a newly appended (head) block.
	BlockNew
	// BlockSolid is a block that became solid (irreversible).
	BlockSolid
	// BlockReorg announces a replacement block at Height; RemovedBlocks
	// lists the orphaned blocks it displaced.
	BlockReorg
)

// BlockEvent is one block-stream notification.
type BlockEvent struct {
	// Type classifies the event (NEW / SOLID / REORG).
	Type BlockEventType
	// Height is the block height this event concerns.
	Height int64
	// BlockID is the TRON block ID (height embedded in bytes [0:8]).
	BlockID tron.BlockID
	// Block is the new / solid / replacement block. For REORG it is the
	// replacement block.
	Block *core.Block
	// RemovedBlocks lists blocks orphaned by a REORG. Empty otherwise.
	RemovedBlocks []*core.Block
	// TimestampMs is the event time in milliseconds since the Unix epoch.
	TimestampMs int64
}

// Project returns a copy of e shaped for delivery to a subscriber. When
// includeTransactions is false the returned Block (and each RemovedBlock)
// is a fresh header-only copy with Transactions=nil; the shared blocks in
// the original event are never mutated. When true, e is returned unchanged
// (zero-copy fast path; receivers must not mutate the shared block).
func (e BlockEvent) Project(includeTransactions bool) BlockEvent {
	if includeTransactions {
		return e
	}
	return e.HeaderOnly()
}

// HeaderOnly returns a copy of e whose Block and RemovedBlocks carry no
// transactions. The original event's blocks are left untouched.
func (e BlockEvent) HeaderOnly() BlockEvent {
	out := e
	out.Block = headerOnlyCopy(e.Block)
	if len(e.RemovedBlocks) > 0 {
		out.RemovedBlocks = make([]*core.Block, len(e.RemovedBlocks))
		for i, b := range e.RemovedBlocks {
			out.RemovedBlocks[i] = headerOnlyCopy(b)
		}
	}
	return out
}

// headerOnlyCopy shallow-copies b without its transactions. The header
// message itself is shared (headers are treated as immutable once built).
func headerOnlyCopy(b *core.Block) *core.Block {
	if b == nil {
		return nil
	}
	return &core.Block{BlockHeader: b.BlockHeader}
}

// PendingTxEvent is one unconfirmed (mempool) transaction notification.
type PendingTxEvent struct {
	// TxID is SHA256 of the transaction's raw_data.
	TxID tron.TxID
	// Tx is the pending transaction.
	Tx *core.Transaction
	// ContractTypes lists the type of every contract in raw_data.contract,
	// in order. Populated by ExtractTxMetadata at publish time when the
	// publisher leaves it empty.
	ContractTypes []core.Transaction_Contract_ContractType
	// TouchedAddresses lists every distinct 21-byte address referenced by
	// the transaction's contracts (owner / to / contract / receiver ...).
	TouchedAddresses []tron.Address
	// ReceivedAtMs is when the transaction entered the mempool, in
	// milliseconds since the Unix epoch.
	ReceivedAtMs int64
}

// ContractLogEvent is one contract log line, tagged with its containing
// block and transaction. Removed is true for logs orphaned by a reorg.
type ContractLogEvent struct {
	// BlockID is the ID of the block containing the log.
	BlockID tron.BlockID
	// Height is the containing block's height.
	Height int64
	// TxID is SHA256 of the originating transaction's raw_data.
	TxID tron.TxID
	// LogIndex is the log's index within its block.
	LogIndex int64
	// ContractAddress is the emitting contract (21-byte TRON address).
	ContractAddress tron.Address
	// Topics are the log topics, each a 32-byte hash. Topics shorter than
	// 32 bytes are right-padded with zeros.
	Topics [][32]byte
	// Data is the log's opaque data payload.
	Data []byte
	// RawLog is the originating TransactionInfo_Log, when available.
	RawLog *core.TransactionInfo_Log
	// Removed marks logs displaced by a block reorganization.
	Removed bool
}

// NewContractLogEvent builds a ContractLogEvent from a raw log, copying the
// address, topics and data so later mutation of raw cannot corrupt events
// already queued in the ring buffer.
func NewContractLogEvent(blockID tron.BlockID, height int64, txID tron.TxID, logIndex int64, raw *core.TransactionInfo_Log) ContractLogEvent {
	ev := ContractLogEvent{BlockID: blockID, Height: height, TxID: txID, LogIndex: logIndex, RawLog: raw}
	if raw == nil {
		return ev
	}
	if addr, err := tron.AddressFromBytes(raw.Address); err == nil {
		ev.ContractAddress = addr
	}
	if len(raw.Topics) > 0 {
		ev.Topics = make([][32]byte, len(raw.Topics))
		for i, t := range raw.Topics {
			copy(ev.Topics[i][:], t)
		}
	}
	if len(raw.Data) > 0 {
		ev.Data = append(ev.Data[:0], raw.Data...)
	}
	return ev
}

// TxIDFor computes a transaction's ID: SHA256 of its marshaled raw_data.
// It returns the zero TxID for a nil transaction or missing raw_data.
func TxIDFor(tx *core.Transaction) tron.TxID {
	if tx == nil || tx.RawData == nil {
		return tron.TxID{}
	}
	b, err := proto.Marshal(tx.RawData)
	if err != nil {
		return tron.TxID{}
	}
	return tron.TxID(sha256.Sum256(b))
}

// TxMetadata is the extracted shape of a pending transaction: the contract
// types it contains and every address it touches.
type TxMetadata struct {
	ContractTypes    []core.Transaction_Contract_ContractType
	TouchedAddresses []tron.Address
}

// ExtractTxMetadata parses tx.raw_data.contract, unpacking each contract's
// anypb.Any parameter for the standard TRON contract types, and reports the
// contract types (in order) plus every touched address: owner_address,
// to_address, contract_address and receiver_address fields (plus the
// equivalent account_address / new-contract address where present).
// Addresses are deduplicated in first-seen order and only well-formed
// 21-byte 0x41-prefixed addresses are kept. It is a pure function: a nil
// transaction, or one without contracts, yields empty metadata.
func ExtractTxMetadata(tx *core.Transaction) TxMetadata {
	var md TxMetadata
	if tx == nil || tx.RawData == nil {
		return md
	}
	seen := make(map[tron.Address]struct{})
	add := func(b []byte) {
		a, err := tron.AddressFromBytes(b)
		if err != nil {
			return
		}
		if _, dup := seen[a]; dup {
			return
		}
		seen[a] = struct{}{}
		md.TouchedAddresses = append(md.TouchedAddresses, a)
	}
	for _, c := range tx.RawData.Contract {
		if c == nil {
			continue
		}
		md.ContractTypes = append(md.ContractTypes, c.Type)
		addContractAddresses(c, add)
	}
	return md
}

// addContractAddresses unpacks one contract's parameter and feeds every
// address field it carries (by the contract's semantics) to add.
func addContractAddresses(c *core.Transaction_Contract, add func([]byte)) {
	msg := unpackContract(c)
	switch m := msg.(type) {
	case *core.TransferContract:
		add(m.OwnerAddress)
		add(m.ToAddress)
	case *core.TransferAssetContract:
		add(m.OwnerAddress)
		add(m.ToAddress)
	case *core.ParticipateAssetIssueContract:
		add(m.OwnerAddress)
		add(m.ToAddress)
	case *core.TriggerSmartContract:
		add(m.OwnerAddress)
		add(m.ContractAddress)
	case *core.CreateSmartContract:
		add(m.OwnerAddress)
		if m.NewContract != nil {
			add(m.NewContract.ContractAddress)
			add(m.NewContract.OriginAddress)
		}
	case *core.FreezeBalanceV2Contract:
		add(m.OwnerAddress)
	case *core.UnfreezeBalanceV2Contract:
		add(m.OwnerAddress)
	case *core.FreezeBalanceContract:
		add(m.OwnerAddress)
		add(m.ReceiverAddress)
	case *core.UnfreezeBalanceContract:
		add(m.OwnerAddress)
		add(m.ReceiverAddress)
	case *core.DelegateResourceContract:
		add(m.OwnerAddress)
		add(m.ReceiverAddress)
	case *core.UnDelegateResourceContract:
		add(m.OwnerAddress)
		add(m.ReceiverAddress)
	case *core.AccountCreateContract:
		add(m.OwnerAddress)
		add(m.AccountAddress)
	case *core.AccountPermissionUpdateContract:
		add(m.OwnerAddress)
	case *core.AccountUpdateContract:
		add(m.OwnerAddress)
	case *core.SetAccountIdContract:
		add(m.OwnerAddress)
	case *core.VoteWitnessContract:
		add(m.OwnerAddress)
	case *core.WithdrawBalanceContract:
		add(m.OwnerAddress)
	case *core.WithdrawExpireUnfreezeContract:
		add(m.OwnerAddress)
	case *core.CancelAllUnfreezeV2Contract:
		add(m.OwnerAddress)
	case *core.AssetIssueContract:
		add(m.OwnerAddress)
	case *core.UnfreezeAssetContract:
		add(m.OwnerAddress)
	case *core.UpdateAssetContract:
		add(m.OwnerAddress)
	case *core.VoteAssetContract:
		add(m.OwnerAddress)
	case *core.ExchangeCreateContract:
		add(m.OwnerAddress)
	case *core.ExchangeInjectContract:
		add(m.OwnerAddress)
	case *core.ExchangeWithdrawContract:
		add(m.OwnerAddress)
	case *core.ExchangeTransactionContract:
		add(m.OwnerAddress)
	case *core.MarketSellAssetContract:
		add(m.OwnerAddress)
	case *core.MarketCancelOrderContract:
		add(m.OwnerAddress)
	case *core.ProposalApproveContract:
		add(m.OwnerAddress)
	case *core.ProposalCreateContract:
		add(m.OwnerAddress)
	case *core.ProposalDeleteContract:
		add(m.OwnerAddress)
	case *core.ShieldedTransferContract:
		add(m.TransparentFromAddress)
		add(m.TransparentToAddress)
	case *core.ClearABIContract:
		add(m.OwnerAddress)
		add(m.ContractAddress)
	case *core.UpdateSettingContract:
		add(m.OwnerAddress)
		add(m.ContractAddress)
	case *core.UpdateEnergyLimitContract:
		add(m.OwnerAddress)
		add(m.ContractAddress)
	case *core.BuyStorageBytesContract:
		add(m.OwnerAddress)
	case *core.BuyStorageContract:
		add(m.OwnerAddress)
	case *core.SellStorageContract:
		add(m.OwnerAddress)
	case *core.UpdateBrokerageContract:
		add(m.OwnerAddress)
	case *core.WitnessCreateContract:
		add(m.OwnerAddress)
	case *core.WitnessUpdateContract:
		add(m.OwnerAddress)
	default:
		// Unknown / unhandled contract type: ContractTypes still records
		// c.Type (see ExtractTxMetadata); no addresses are attributed.
	}
}

// unpackContract unpacks a contract's anypb.Any parameter into its concrete
// message. It first tries the standard Any registry (type URL driven); on
// failure it falls back to instantiating the message implied by the
// contract-type enum and unmarshaling the payload directly, which copes
// with parameters packed without a resolvable type URL. It returns nil for
// missing or undecodable parameters.
func unpackContract(c *core.Transaction_Contract) proto.Message {
	if c == nil || c.Parameter == nil {
		return nil
	}
	if m, err := c.Parameter.UnmarshalNew(); err == nil && m != nil {
		return m
	}
	var m proto.Message
	switch c.Type {
	case core.Transaction_Contract_AccountCreateContract:
		m = &core.AccountCreateContract{}
	case core.Transaction_Contract_TransferContract:
		m = &core.TransferContract{}
	case core.Transaction_Contract_TransferAssetContract:
		m = &core.TransferAssetContract{}
	case core.Transaction_Contract_VoteAssetContract:
		m = &core.VoteAssetContract{}
	case core.Transaction_Contract_VoteWitnessContract:
		m = &core.VoteWitnessContract{}
	case core.Transaction_Contract_WitnessCreateContract:
		m = &core.WitnessCreateContract{}
	case core.Transaction_Contract_WitnessUpdateContract:
		m = &core.WitnessUpdateContract{}
	case core.Transaction_Contract_AssetIssueContract:
		m = &core.AssetIssueContract{}
	case core.Transaction_Contract_UnfreezeAssetContract:
		m = &core.UnfreezeAssetContract{}
	case core.Transaction_Contract_UpdateAssetContract:
		m = &core.UpdateAssetContract{}
	case core.Transaction_Contract_ParticipateAssetIssueContract:
		m = &core.ParticipateAssetIssueContract{}
	case core.Transaction_Contract_FreezeBalanceContract:
		m = &core.FreezeBalanceContract{}
	case core.Transaction_Contract_UnfreezeBalanceContract:
		m = &core.UnfreezeBalanceContract{}
	case core.Transaction_Contract_WithdrawBalanceContract:
		m = &core.WithdrawBalanceContract{}
	case core.Transaction_Contract_AccountUpdateContract:
		m = &core.AccountUpdateContract{}
	case core.Transaction_Contract_SetAccountIdContract:
		m = &core.SetAccountIdContract{}
	case core.Transaction_Contract_CreateSmartContract:
		m = &core.CreateSmartContract{}
	case core.Transaction_Contract_TriggerSmartContract:
		m = &core.TriggerSmartContract{}
	case core.Transaction_Contract_ClearABIContract:
		m = &core.ClearABIContract{}
	case core.Transaction_Contract_UpdateSettingContract:
		m = &core.UpdateSettingContract{}
	case core.Transaction_Contract_ExchangeCreateContract:
		m = &core.ExchangeCreateContract{}
	case core.Transaction_Contract_ExchangeInjectContract:
		m = &core.ExchangeInjectContract{}
	case core.Transaction_Contract_ExchangeWithdrawContract:
		m = &core.ExchangeWithdrawContract{}
	case core.Transaction_Contract_ExchangeTransactionContract:
		m = &core.ExchangeTransactionContract{}
	case core.Transaction_Contract_UpdateEnergyLimitContract:
		m = &core.UpdateEnergyLimitContract{}
	case core.Transaction_Contract_AccountPermissionUpdateContract:
		m = &core.AccountPermissionUpdateContract{}
	case core.Transaction_Contract_UpdateBrokerageContract:
		m = &core.UpdateBrokerageContract{}
	case core.Transaction_Contract_ShieldedTransferContract:
		m = &core.ShieldedTransferContract{}
	case core.Transaction_Contract_MarketSellAssetContract:
		m = &core.MarketSellAssetContract{}
	case core.Transaction_Contract_MarketCancelOrderContract:
		m = &core.MarketCancelOrderContract{}
	case core.Transaction_Contract_FreezeBalanceV2Contract:
		m = &core.FreezeBalanceV2Contract{}
	case core.Transaction_Contract_UnfreezeBalanceV2Contract:
		m = &core.UnfreezeBalanceV2Contract{}
	case core.Transaction_Contract_WithdrawExpireUnfreezeContract:
		m = &core.WithdrawExpireUnfreezeContract{}
	case core.Transaction_Contract_DelegateResourceContract:
		m = &core.DelegateResourceContract{}
	case core.Transaction_Contract_UnDelegateResourceContract:
		m = &core.UnDelegateResourceContract{}
	case core.Transaction_Contract_CancelAllUnfreezeV2Contract:
		m = &core.CancelAllUnfreezeV2Contract{}
	case core.Transaction_Contract_ProposalCreateContract:
		m = &core.ProposalCreateContract{}
	case core.Transaction_Contract_ProposalApproveContract:
		m = &core.ProposalApproveContract{}
	case core.Transaction_Contract_ProposalDeleteContract:
		m = &core.ProposalDeleteContract{}
	default:
		return nil
	}
	if err := proto.Unmarshal(c.Parameter.Value, m); err != nil {
		return nil
	}
	return m
}
