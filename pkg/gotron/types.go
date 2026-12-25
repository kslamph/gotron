package gotron

import (
	"context"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/engine"
	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/internal/follower"
	"github.com/kslamph/gotron/internal/forkfetch"
	"github.com/kslamph/gotron/internal/p2p"
	"github.com/kslamph/gotron/internal/tvm"
	"github.com/kslamph/gotron/internal/zksnark"
)

// The aliases below make every type in this package's signatures usable by
// programs outside the module.

// Mode selects the engine.
type Mode = backend.Mode

// Modes.
const (
	ModeDevNet   = backend.ModeDevNet
	ModeFork     = backend.ModeFork
	ModeFollower = backend.ModeFollower
)

// Service contract and its values.
type (
	Backend          = backend.Backend
	AdminController  = backend.AdminBackend
	BroadcastReceipt = backend.BroadcastResult
	TxOptions        = backend.BuildTxOpts
	CallOpts         = backend.CallOpts
	SimResult        = backend.SimResult
	LogQuery         = backend.LogQuery
	RevertError      = backend.RevertError
	ExecError        = backend.ExecError
)

// LatestBlock as a LogQuery bound means the head block.
const LatestBlock = backend.LatestBlock

// Event streams.
type (
	// BlockSubOpts filters blocks. Without IncludeTransactions the blocks
	// are header only.
	BlockSubOpts          = eventbus.BlockFilter
	TxSubOpts             = eventbus.PendingTxFilter
	LogFilter             = eventbus.LogFilter
	BlockSubscription     = eventbus.BlockSubscription
	PendingTxSubscription = eventbus.PendingTxSubscription
	LogSubscription       = eventbus.LogSubscription
	BlockEvent            = eventbus.BlockEvent
	BlockEventType        = eventbus.BlockEventType
	PendingTxEvent        = eventbus.PendingTxEvent
	ContractLogEvent      = eventbus.ContractLogEvent
	BackpressurePolicy    = eventbus.BackpressurePolicy
)

// Block event types and backpressure policies.
const (
	BlockNew   = eventbus.BlockNew
	BlockSolid = eventbus.BlockSolid
	BlockReorg = eventbus.BlockReorg

	BackpressureDropOldest     = eventbus.BackpressureDropOldest
	BackpressureDisconnectSlow = eventbus.BackpressureDisconnectSlow
)

// Follower transport.
type (
	// P2PTransport is the follower's outbound side.
	P2PTransport = follower.P2PTransport
	// Peer is a connected P2P peer.
	Peer = p2p.Peer
)

// InboundHandler receives what an injected transport reads from the network.
type InboundHandler interface {
	HandleBlock(block *Block) error
	SubmitTransaction(tx *Transaction) (TxID, bool)
}

// P2PBinder is implemented by a P2PTransport that delivers inbound data.
// Bind is called once, during Start.
type P2PBinder interface {
	Bind(InboundHandler)
}

// Fork upstreams and their values.
type (
	ForkNativeUpstream  = forkfetch.NativeUpstream
	ForkStorageUpstream = forkfetch.StorageUpstream
	ForkFetcher         = forkfetch.Fetcher
	ForkAddress         = forkfetch.Address
	ForkHash            = forkfetch.Hash
	ForkHexBytes        = forkfetch.HexBytes
	ForkAccount         = forkfetch.Account
	ForkPermission      = forkfetch.Permission
	ForkPermissionKey   = forkfetch.PermissionKey
	ForkContract        = forkfetch.Contract
	ForkAssetIssue      = forkfetch.AssetIssue
	ForkChainParameters = forkfetch.ChainParameters
	ForkBlockHeader     = forkfetch.BlockHeader
)

// ForkNotFound is what a ForkNativeUpstream returns for a missing object.
var ForkNotFound = forkfetch.ErrNotFound

// ZkSnarkVerifier implements the shielded precompiles.
type ZkSnarkVerifier = tvm.ZkSnarkVerifier

// Errors, matched with errors.Is.
var (
	ErrNotFound                  = backend.ErrNotFound
	ErrUnsupportedInFollowerMode = backend.ErrUnsupportedInFollowerMode
	ErrLogsInterrupted           = eventbus.ErrLogsInterrupted
	ErrAdminDisabled             = backend.ErrAdminDisabled
	ErrInvalidArgument           = backend.ErrInvalidArgument
	ErrInvalidTransaction        = backend.ErrInvalidTransaction
	ErrContractValidate          = backend.ErrContractValidate
	ErrContractExe               = backend.ErrContractExe
	ErrContractRevert            = backend.ErrContractRevert
	ErrDupTransaction            = backend.ErrDupTransaction
	ErrTapos                     = backend.ErrTapos
	ErrExpired                   = backend.ErrExpired
	ErrSigFormat                 = backend.ErrSigFormat
	ErrBandwidth                 = backend.ErrBandwidth
	ErrTooBig                    = backend.ErrTooBig
	ErrNoPeers                   = backend.ErrNoPeers
	ErrUpstream                  = backend.ErrUpstream
	ErrRejected                  = backend.ErrRejected
	ErrChainMismatch             = engine.ErrChainMismatch
	ErrZkSnarkDisabled           = zksnark.ErrZkSnarkDisabled
	ErrSlowSubscriber            = eventbus.ErrSlowSubscriber
	ErrBusClosed                 = eventbus.ErrBusClosed
)

// StopFunc stops a service started by a StartFunc.
type StopFunc func(context.Context) error

// StartFunc starts a service, typically a network gateway, over the node's
// Backend. It runs during Node.Start; the returned StopFunc (may be nil) runs
// first during Node.Stop.
type StartFunc func(ctx context.Context, b Backend) (StopFunc, error)
