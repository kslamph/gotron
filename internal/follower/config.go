package follower

import (
	"errors"
	"runtime"
	"time"

	"github.com/kslamph/gotron/pkg/tron"
)

// Sentinel errors.
var (
	ErrInvalidBlock       = errors.New("follower: invalid block")
	ErrInvalidTransaction = errors.New("follower: invalid transaction")
	ErrNoPeers            = errors.New("follower: no peers notified")
	ErrStopped            = errors.New("follower: stopped")
)

const (
	DefaultRecentBlocks       = 256
	DefaultMaxBufferedBlocks  = 256
	DefaultSolidThreshold     = 19
	DefaultSolidFallbackDist  = 27
	DefaultTxSeenCapacity     = 32768
	DefaultTxQueueCapacity    = 4096
	DefaultMaxBlocksPerHeight = 16
	DefaultRepairGrace        = 2 * time.Second
	DefaultRepairBackoffMin   = time.Second
	DefaultRepairBackoffMax   = 30 * time.Second
	DefaultRepairFetchTimeout = 10 * time.Second
	DefaultRepairSyncTimeout  = 5 * time.Minute
	DefaultMaxFutureDrift     = time.Minute
	MinSignatureLength        = 65
	MaxSignatureLength        = 68
)

// WitnessMode controls block witness-signature enforcement.
type WitnessMode int

const (
	// WitnessRecoveredOnly (default) always verifies cryptographic
	// validity — the witness signature must be recoverable (see
	// validateBlock) — and records the recovered signer, but does not
	// require signer == header witness_address. This tolerates TRON
	// witness-permission (delegated) signing keys, where the signer is
	// the witness permission key, not the witness account address
	// (BlockCapsule.validateSignature with allowMultiSign == 1 compares
	// against getWitnessPermissionAddress, which a stateless follower
	// cannot consult without account state).
	WitnessRecoveredOnly WitnessMode = iota
	// WitnessStrict additionally requires the recovered signer to equal
	// the header witness_address. Correct for single-key witnesses;
	// rejects delegated-permission signing.
	WitnessStrict
	// WitnessSignerAllowlist requires the recovered signer to be in
	// Config.WitnessAllowlist (fail-closed when the list is empty).
	WitnessSignerAllowlist
	// WitnessOff performs no witness-signature check at all (signer
	// falls back to the header witness_address). For trusted/local
	// feeds only.
	WitnessOff
	// WitnessSignerPolicy asks Config.SignerPolicy whether the recovered
	// signer may sign for the header witness_address (fail-closed when nil).
	WitnessSignerPolicy
)

// Config configures Engine, Tracker and TxPool. Zero fields take the
// defaults documented per field, applied by normalizeConfig.
type Config struct {
	// RecentBlocks bounds the retained canonical window (heights) used
	// for reorg detection and BlockByNum/BlockByID queries. Default 256.
	RecentBlocks int
	// MaxBufferedBlocks bounds out-of-order blocks waiting for a parent.
	// Default 256. Blocks arriving while the buffer is full are dropped.
	MaxBufferedBlocks int
	// MaxBlocksPerHeight bounds retained blocks (canonical + forks) at
	// one height, so a hostile peer cannot grow the tree unboundedly
	// inside the recent window. Default 16. Excess fork blocks at a
	// height are dropped (ForkDropped). Gap repair is exempt, from peers
	// too: each sync session can add one more block per height.
	MaxBlocksPerHeight int
	// SolidWitnessThreshold is the number of distinct witnesses that
	// must confirm a block (witnesses of canonical blocks strictly
	// after it) before it turns solid. Default 19 (2/3+1 of 27 SRs).
	// Set negative to select the distance fallback instead:
	// SolidFallbackDistance.
	SolidWitnessThreshold int
	// SolidFallbackDistance is used only when SolidWitnessThreshold < 0:
	// a block turns solid once head reaches height+distance.
	// Default 27.
	SolidFallbackDistance int64
	// WitnessMode selects block witness-signature enforcement.
	WitnessMode WitnessMode
	// WitnessAllowlist is the signer allowlist for
	// WitnessSignerAllowlist. Keys are recovered signer addresses.
	WitnessAllowlist map[tron.Address]struct{}
	// SignerPolicy is consulted in WitnessSignerPolicy mode.
	SignerPolicy SignerPolicy
	// BlockSource, when set, is the preferred way to repair block gaps; the
	// transport's BlockSyncer is used otherwise.
	BlockSource BlockSource
	// RepairGrace is how long the head may sit below the highest validated
	// height seen before gap repair starts. Default 2s.
	RepairGrace time.Duration
	// RepairBackoffMin is the least delay between repair attempts; it
	// doubles after each attempt that makes no progress, up to
	// RepairBackoffMax. Defaults 1s and 30s.
	RepairBackoffMin time.Duration
	RepairBackoffMax time.Duration
	// RepairFetchTimeout bounds one BlockSource call. Default 10s.
	RepairFetchTimeout time.Duration
	// RepairSyncTimeout is a backstop on how long a BlockSyncer may go
	// without delivering a batch. It must exceed the syncer's own per-peer
	// timeouts, or slow but healthy peers are cut off. Default 5m.
	RepairSyncTimeout time.Duration
	// MaxFutureDrift is how far ahead of the local clock a block may be
	// timestamped. Default 60s.
	MaxFutureDrift time.Duration
	// Now is the clock for that check. Default time.Now.
	Now func() time.Time
	// Workers is the tx-verification goroutine count. Default GOMAXPROCS.
	Workers int
	// TxQueueCapacity bounds the pending-tx verification queue.
	// Default 4096.
	TxQueueCapacity int
	// TxSeenCapacity bounds the TxID deduplication set. Default 32768.
	TxSeenCapacity int
	// SuppressLocalPublish, when true, keeps BroadcastTransaction from
	// also publishing the transaction on the local EventBus. Default
	// false: a successful broadcast is published locally.
	SuppressLocalPublish bool
	// P2PMaxPeers is the outbound peer target for an owned p2p.Manager
	// (NewWithManager). Default 8 (the p2p default).
	P2PMaxPeers int
	// Logf receives diagnostics; nil discards them.
	Logf func(format string, args ...any)
}

func (c *Config) normalize() {
	if c.RecentBlocks <= 0 {
		c.RecentBlocks = DefaultRecentBlocks
	}
	if c.MaxBufferedBlocks <= 0 {
		c.MaxBufferedBlocks = DefaultMaxBufferedBlocks
	}
	if c.MaxBlocksPerHeight <= 0 {
		c.MaxBlocksPerHeight = DefaultMaxBlocksPerHeight
	}
	if c.SolidWitnessThreshold == 0 {
		c.SolidWitnessThreshold = DefaultSolidThreshold
	}
	if c.SolidFallbackDistance <= 0 {
		c.SolidFallbackDistance = DefaultSolidFallbackDist
	}
	if c.RepairGrace <= 0 {
		c.RepairGrace = DefaultRepairGrace
	}
	if c.RepairBackoffMin <= 0 {
		c.RepairBackoffMin = DefaultRepairBackoffMin
	}
	if c.RepairBackoffMax <= 0 {
		c.RepairBackoffMax = DefaultRepairBackoffMax
	}
	if c.RepairBackoffMax < c.RepairBackoffMin {
		c.RepairBackoffMax = c.RepairBackoffMin
	}
	if c.RepairFetchTimeout <= 0 {
		c.RepairFetchTimeout = DefaultRepairFetchTimeout
	}
	if c.RepairSyncTimeout <= 0 {
		c.RepairSyncTimeout = DefaultRepairSyncTimeout
	}
	if c.MaxFutureDrift <= 0 {
		c.MaxFutureDrift = DefaultMaxFutureDrift
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.Workers <= 0 {
		c.Workers = runtime.GOMAXPROCS(0)
	}
	if c.TxQueueCapacity <= 0 {
		c.TxQueueCapacity = DefaultTxQueueCapacity
	}
	if c.TxSeenCapacity <= 0 {
		c.TxSeenCapacity = DefaultTxSeenCapacity
	}
	if c.P2PMaxPeers <= 0 {
		c.P2PMaxPeers = 8
	}
}

func normalizeConfig(cfg Config) Config {
	cfg.normalize()
	return cfg
}

func (c Config) logf(format string, args ...any) {
	if c.Logf != nil {
		c.Logf(format, args...)
	}
}
