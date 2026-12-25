// Package trngrpc is the TRON standard gRPC gateway: it adapts the
// protocol-agnostic backend.Backend contract to the java-tron Wallet,
// WalletSolidity, Database and Network gRPC services (pb/api).
//
// Error conventions follow the backend contract and java-tron:
//
//   - Read RPCs: a backend ErrNotFound becomes an empty protobuf message
//     with a nil gRPC error (clients check for the empty message); every
//     other error goes through backend.GRPCError (e.g.
//     ErrUnsupportedInFollowerMode -> codes.Unavailable).
//   - Builder / broadcast / trigger RPCs: domain errors are returned
//     in-band as api.Return (backend.ReturnFromError) with a nil gRPC
//     error; success carries &api.Return{Result: true, Code: SUCCESS}.
//
// The WalletSolidity server forwards solid=true where the backend contract
// supports it (blocks, transactions, accounts, simulated calls). The
// backend exposes no solid view for most state reads (witnesses, assets,
// delegation, rewards, ...), so those solidity RPCs return head state;
// see solidity.go.
package trngrpc

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// WalletServer serves the java-tron Wallet service over a Backend.
type WalletServer struct {
	b backend.Backend
	api.UnimplementedWalletServer
}

// WalletSolidityServer serves WalletSolidity (solidified views).
type WalletSolidityServer struct {
	b backend.Backend
	api.UnimplementedWalletSolidityServer
}

// DatabaseServer serves the Database service (block references for TAPOS).
type DatabaseServer struct {
	b backend.Backend
	api.UnimplementedDatabaseServer
}

// NetworkServer serves the Network service. Its interface has no methods,
// so this is an empty embed (forward-compatible placeholder).
type NetworkServer struct {
	b backend.Backend
	api.UnimplementedNetworkServer
}

// NewWalletServer returns a Wallet server over b.
func NewWalletServer(b backend.Backend) *WalletServer { return &WalletServer{b: b} }

// NewWalletSolidityServer returns a WalletSolidity server over b.
func NewWalletSolidityServer(b backend.Backend) *WalletSolidityServer {
	return &WalletSolidityServer{b: b}
}

// NewDatabaseServer returns a Database server over b.
func NewDatabaseServer(b backend.Backend) *DatabaseServer { return &DatabaseServer{b: b} }

// NewNetworkServer returns a Network server over b.
func NewNetworkServer(b backend.Backend) *NetworkServer { return &NetworkServer{b: b} }

// RegisterWalletServers registers Wallet, Database and Network on s
// (the usual combined :50051 deployment).
func RegisterWalletServers(s *grpc.Server, b backend.Backend) {
	api.RegisterWalletServer(s, NewWalletServer(b))
	api.RegisterDatabaseServer(s, NewDatabaseServer(b))
	api.RegisterNetworkServer(s, NewNetworkServer(b))
}

// RegisterSolidityServer registers WalletSolidity on s (the usual
// separate :50052 deployment; it may also share one server).
func RegisterSolidityServer(s *grpc.Server, b backend.Backend) {
	api.RegisterWalletSolidityServer(s, NewWalletSolidityServer(b))
}

// parseAddress accepts a 21-byte TRON address or a 20-byte EVM address.
func parseAddress(b []byte) (tron.Address, error) {
	switch len(b) {
	case tron.AddressLen:
		a, err := tron.AddressFromBytes(b)
		if err != nil {
			return tron.Address{}, backend.Errorf(backend.ErrInvalidArgument, "address: %v", err)
		}
		return a, nil
	case tron.EVMAddressLen:
		var evm tron.EVMAddress
		copy(evm[:], b)
		return tron.FromEVM(evm), nil
	default:
		return tron.Address{}, backend.Errorf(backend.ErrInvalidArgument,
			"address is %d bytes, want %d (TRON) or %d (EVM)", len(b), tron.AddressLen, tron.EVMAddressLen)
	}
}

// parseTxID accepts 32 raw bytes or a 64-char hex string (0x tolerated).
func parseTxID(b []byte) (tron.TxID, error) {
	if len(b) == tron.HashLen {
		return tron.TxID(b), nil
	}
	if id, err := tron.ParseTxIDHex(string(b)); err == nil {
		return id, nil
	}
	return tron.TxID{}, backend.Errorf(backend.ErrInvalidArgument,
		"transaction id is %d bytes, want %d raw or 64 hex chars", len(b), tron.HashLen)
}

// parseBlockID accepts 32 raw bytes or a 64-char hex string (0x tolerated).
func parseBlockID(b []byte) (tron.BlockID, error) {
	if len(b) == tron.HashLen {
		return tron.BlockID(b), nil
	}
	if id, err := tron.ParseBlockIDHex(string(b)); err == nil {
		return id, nil
	}
	return tron.BlockID{}, backend.Errorf(backend.ErrInvalidArgument,
		"block id is %d bytes, want %d raw or 64 hex chars", len(b), tron.HashLen)
}

// blockExtention wraps a backend block without mutating it: the header and
// transactions are shared (backend messages are read-only), the extention
// structs are new. A block whose ID or a txID cannot be computed keeps nil
// for that field.
func blockExtention(b *core.Block) *api.BlockExtention {
	if b == nil {
		return &api.BlockExtention{}
	}
	ext := &api.BlockExtention{BlockHeader: b.GetBlockHeader()}
	if id, err := tronjson.BlockID(b.GetBlockHeader()); err == nil {
		ext.Blockid = id.Bytes()
	}
	for _, tx := range b.GetTransactions() {
		te := &api.TransactionExtention{Transaction: tx}
		if id, err := tronjson.TxID(tx); err == nil {
			te.Txid = id.Bytes()
		}
		ext.Transactions = append(ext.Transactions, te)
	}
	return ext
}

// contractTypes maps a contract message's full name ("protocol.<Name>") to
// its ContractType, by matching against ContractType_name values.
var contractTypes = func() map[protoreflect.FullName]core.Transaction_Contract_ContractType {
	m := make(map[protoreflect.FullName]core.Transaction_Contract_ContractType, len(core.Transaction_Contract_ContractType_name))
	for v, name := range core.Transaction_Contract_ContractType_name {
		m[protoreflect.FullName("protocol."+name)] = core.Transaction_Contract_ContractType(v)
	}
	return m
}()

func contractTypeOf(msg proto.Message) (core.Transaction_Contract_ContractType, error) {
	if msg == nil || !msg.ProtoReflect().IsValid() {
		return 0, backend.Errorf(backend.ErrInvalidArgument, "nil contract")
	}
	fn := msg.ProtoReflect().Descriptor().FullName()
	t, ok := contractTypes[fn]
	if !ok {
		return 0, backend.Errorf(backend.ErrInvalidArgument, "unknown contract type %s", fn)
	}
	return t, nil
}

// builder builds an unsigned transaction and shapes the *2 (extention)
// response: success carries the transaction, its txID and a SUCCESS
// result; any failure is in-band only. feeLimit is the SUN cap;
// TriggerSmartContract/CreateSmartContract carry no fee_limit field in
// this pb generation, so callers pass 0 there.
func (s *WalletServer) builder(ctx context.Context, contract proto.Message, feeLimit int64) *api.TransactionExtention {
	return builderExt(ctx, s.b, contract, feeLimit)
}

func builderExt(ctx context.Context, b backend.Backend, contract proto.Message, feeLimit int64) *api.TransactionExtention {
	tx, id, err := buildTx(ctx, b, contract, feeLimit)
	if err != nil {
		return &api.TransactionExtention{Result: backend.ReturnFromError(err)}
	}
	return &api.TransactionExtention{
		Transaction: tx,
		Txid:        id.Bytes(),
		Result:      &api.Return{Result: true, Code: api.Return_SUCCESS},
	}
}

// builderTx is builder for the legacy non-*2 RPCs returning *core.Transaction:
// success is the transaction, failure is a gRPC error via GRPCError.
func (s *WalletServer) builderTx(ctx context.Context, contract proto.Message) (*core.Transaction, error) {
	tx, _, err := buildTx(ctx, s.b, contract, 0)
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	return tx, nil
}

func buildTx(ctx context.Context, b backend.Backend, contract proto.Message, feeLimit int64) (*core.Transaction, tron.TxID, error) {
	t, err := contractTypeOf(contract)
	if err != nil {
		return nil, tron.TxID{}, err
	}
	return b.CreateTransaction(ctx, t, contract, backend.BuildTxOpts{FeeLimit: feeLimit})
}

// readErr implements the read convention: ErrNotFound yields the empty
// message with a nil error; anything else is backend.GRPCError(err).
func readErr[T proto.Message](err error, empty T) (T, error) {
	if errors.Is(err, backend.ErrNotFound) {
		return empty, nil
	}
	var zero T
	return zero, backend.GRPCError(err)
}

// paginate slices items by a PaginatedMessage. Offset is clamped to
// [0, len]; limit <= 0 means "to the end" (documented choice: java-tron
// treats a zero limit as no limit for these lists).
func paginate[T any](items []T, m *api.PaginatedMessage) []T {
	offset := max(m.GetOffset(), 0)
	if offset >= int64(len(items)) {
		return []T{}
	}
	end := int64(len(items))
	// Compare against the remaining count instead of offset+limit so a
	// near-MaxInt64 limit cannot overflow into a negative end.
	if limit := m.GetLimit(); limit > 0 && limit < end-offset {
		end = offset + limit
	}
	return slices.Clone(items[offset:end])
}

// prices answers the *Prices RPCs: "<head timestamp>:<value>" for the
// first of keys present in the chain parameters, else an empty message.
func prices(ctx context.Context, b backend.Backend, keys ...string) (*api.PricesResponseMessage, error) {
	out, err := priceHistory(ctx, b, keys...)
	if err != nil {
		return readErr(err, &api.PricesResponseMessage{})
	}
	return out, nil
}

// priceHistory is prices with raw backend errors.
func priceHistory(ctx context.Context, b backend.Backend, keys ...string) (*api.PricesResponseMessage, error) {
	params, err := b.ChainParameters(ctx)
	if err != nil {
		return nil, err
	}
	var value int64
	found := false
	for _, key := range keys {
		for _, p := range params {
			if p.GetKey() == key {
				value, found = p.GetValue(), true
				break
			}
		}
		if found {
			break
		}
	}
	if !found {
		return &api.PricesResponseMessage{}, nil
	}
	head, err := b.NowBlock(ctx, false)
	if err != nil {
		return nil, err
	}
	ts := head.GetBlockHeader().GetRawData().GetTimestamp()
	return &api.PricesResponseMessage{Prices: fmt.Sprintf("%d:%d", ts, value)}, nil
}

var (
	energyKeys    = []string{"getEnergyFee", "energyFee"}
	bandwidthKeys = []string{"getBandwidthFee", "bandwidthFee", "getTransactionFee"}
	memoKeys      = []string{"getMemoFee", "memoFee"}
)

// blockNumOf is the height of a (possibly nil) block.
func blockNumOf(b *core.Block) int64 {
	return b.GetBlockHeader().GetRawData().GetNumber()
}
