package follower

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

// SignerSet defaults.
const (
	DefaultSignerRefresh     = 10 * time.Minute
	DefaultSignerRefreshGap  = 10 * time.Second
	DefaultSignerOverlap     = 10 * time.Minute
	DefaultSignerCallTimeout = 10 * time.Second
	DefaultSignerConcurrency = 4
	DefaultSignerSpread      = 45 * time.Second

	signerAttempts   = 3 // per account
	signerRetryDelay = 300 * time.Millisecond
)

// SignerSetConfig configures a SignerSet. Zero fields other than Client take
// the defaults above.
type SignerSetConfig struct {
	// Client is the upstream the active witnesses are read from. It is
	// trusted: what it reports is what gets accepted.
	Client api.WalletClient
	// RefreshInterval is the period of scheduled refreshes.
	RefreshInterval time.Duration
	// MinRefreshGap spaces refreshes triggered by unknown signers.
	MinRefreshGap time.Duration
	// Overlap is how long a pair stays valid after it left the set, so that
	// blocks around a maintenance boundary still pass.
	Overlap time.Duration
	// CallTimeout bounds one upstream call.
	CallTimeout time.Duration
	// Concurrency bounds the account lookups in flight.
	Concurrency int
	// Spread is the time over which a scheduled refresh spaces its account
	// lookups, so that they do not reach the upstream as a burst. It is capped
	// at half of RefreshInterval. Load and refreshes triggered by unknown
	// signers are not spaced.
	Spread time.Duration
	// Logf receives diagnostics; nil discards them.
	Logf func(format string, args ...any)
}

type signerPair struct{ witness, signer tron.Address }

// SignerSet is the SignerPolicy of the active witnesses of an upstream node:
// each may sign with the first key of its witness permission, or with its own
// address when it has none (java-tron getWitnessPermissionAddress). It allows
// nobody until Load succeeds, and a failed refresh keeps the last good set.
type SignerSet struct {
	cfg      SignerSetConfig
	trigger  chan struct{} // cap 1
	failures atomic.Int64

	refreshMu sync.Mutex // serializes refreshes

	mu      sync.RWMutex
	pairs   map[signerPair]time.Time // zero: current; else valid until then
	active  int
	lastTry time.Time
}

var _ SignerPolicy = (*SignerSet)(nil)

// NewSignerSet returns an empty set. It does no I/O.
func NewSignerSet(cfg SignerSetConfig) *SignerSet {
	if cfg.RefreshInterval <= 0 {
		cfg.RefreshInterval = DefaultSignerRefresh
	}
	if cfg.MinRefreshGap <= 0 {
		cfg.MinRefreshGap = DefaultSignerRefreshGap
	}
	if cfg.Overlap <= 0 {
		cfg.Overlap = DefaultSignerOverlap
	}
	if cfg.CallTimeout <= 0 {
		cfg.CallTimeout = DefaultSignerCallTimeout
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = DefaultSignerConcurrency
	}
	if cfg.Spread <= 0 {
		cfg.Spread = DefaultSignerSpread
	}
	cfg.Spread = min(cfg.Spread, cfg.RefreshInterval/2)
	return &SignerSet{cfg: cfg, trigger: make(chan struct{}, 1), pairs: map[signerPair]time.Time{}}
}

// AllowSigner is a memory lookup. A miss asks Run for an early refresh.
func (s *SignerSet) AllowSigner(witness, signer tron.Address) bool {
	s.mu.RLock()
	until, ok := s.pairs[signerPair{witness, signer}]
	s.mu.RUnlock()
	if ok && (until.IsZero() || time.Now().Before(until)) {
		return true
	}
	select {
	case s.trigger <- struct{}{}:
	default:
	}
	return false
}

// Count is the number of active witnesses last loaded.
func (s *SignerSet) Count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.active
}

// Failures counts refreshes that failed.
func (s *SignerSet) Failures() int64 { return s.failures.Load() }

// Load refreshes the set now, without spacing the lookups.
func (s *SignerSet) Load(ctx context.Context) error {
	return s.load(ctx, func(context.Context, int) {})
}

// load refreshes the set, calling pace before each account lookup but the
// first with the number of lookups.
func (s *SignerSet) load(ctx context.Context, pace func(context.Context, int)) error {
	s.refreshMu.Lock()
	defer s.refreshMu.Unlock()
	s.mu.Lock()
	s.lastTry = time.Now()
	s.mu.Unlock()
	current, err := s.fetch(ctx, pace)
	if err != nil {
		if ctx.Err() == nil {
			s.failures.Add(1)
		}
		return err
	}
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	for p, until := range s.pairs {
		switch {
		case current[p]:
		case until.IsZero():
			s.pairs[p] = now.Add(s.cfg.Overlap)
		case !now.Before(until):
			delete(s.pairs, p)
		}
	}
	for p := range current {
		s.pairs[p] = time.Time{}
	}
	s.active = len(current)
	return nil
}

// Run refreshes on schedule and on demand until ctx ends.
func (s *SignerSet) Run(ctx context.Context) {
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	wanted := false
	for ctx.Err() == nil {
		s.mu.RLock()
		last := s.lastTry
		s.mu.RUnlock()
		wait, trigger := s.cfg.RefreshInterval, s.trigger
		if wanted { // further misses add nothing to a pending refresh
			wait, trigger = min(wait, s.cfg.MinRefreshGap), nil
		}
		timer.Reset(time.Until(last.Add(wait)))
		select {
		case <-ctx.Done():
		case <-trigger:
			wanted = true
		case <-timer.C:
			// A signer missed during a spaced refresh hurries it, and is still
			// wanted after it: its witness may have been read already.
			hurried := false
			pace := func(ctx context.Context, n int) {
				if wanted || hurried {
					return
				}
				gap := time.NewTimer(s.cfg.Spread / time.Duration(n))
				defer gap.Stop()
				select {
				case <-ctx.Done():
				case <-s.trigger:
					hurried = true
				case <-gap.C:
				}
			}
			err := s.load(ctx, pace)
			wanted = hurried
			if err != nil && ctx.Err() == nil && s.cfg.Logf != nil {
				s.cfg.Logf("follower: witness signer refresh failed, keeping the last set: %v", err)
			}
		}
	}
}

// fetch reads every active witness's signer, or fails as a whole.
func (s *SignerSet) fetch(ctx context.Context, pace func(context.Context, int)) (map[signerPair]bool, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	listCtx, listCancel := context.WithTimeout(ctx, s.cfg.CallTimeout)
	defer listCancel()
	list, err := s.cfg.Client.ListWitnesses(listCtx, &api.EmptyMessage{})
	if err != nil {
		return nil, fmt.Errorf("list witnesses: %w", err)
	}
	var witnesses []tron.Address
	for _, w := range list.GetWitnesses() {
		if !w.GetIsJobs() {
			continue
		}
		a, err := tron.AddressFromBytes(w.GetAddress())
		if err != nil {
			return nil, fmt.Errorf("witness address: %w", err)
		}
		witnesses = append(witnesses, a)
	}
	if len(witnesses) == 0 {
		return nil, errors.New("the upstream lists no active witness")
	}

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
		out      = make(map[signerPair]bool, len(witnesses))
		slots    = make(chan struct{}, s.cfg.Concurrency)
	)
	for i, witness := range witnesses {
		if i > 0 {
			pace(ctx, len(witnesses))
		}
		slots <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			signer, err := s.signerOf(ctx, witness)
			// One dropped or rate-limited call must not void the refresh.
			for try := 1; err != nil && try < signerAttempts && ctx.Err() == nil; try++ {
				select {
				case <-ctx.Done():
				case <-time.After(time.Duration(try) * signerRetryDelay):
				}
				signer, err = s.signerOf(ctx, witness)
			}
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if firstErr == nil {
					firstErr = fmt.Errorf("witness %s: %w", witness.Base58(), err)
					cancel()
				}
				return
			}
			out[signerPair{witness, signer}] = true
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	return out, nil
}

func (s *SignerSet) signerOf(ctx context.Context, witness tron.Address) (tron.Address, error) {
	ctx, cancel := context.WithTimeout(ctx, s.cfg.CallTimeout)
	defer cancel()
	account, err := s.cfg.Client.GetAccount(ctx, &core.Account{Address: witness.Bytes()})
	if err != nil {
		return tron.Address{}, fmt.Errorf("get account: %w", err)
	}
	// An unknown account is an empty reply, which must not read as "no
	// witness permission".
	if !bytes.Equal(account.GetAddress(), witness.Bytes()) {
		return tron.Address{}, errors.New("the upstream has no account")
	}
	keys := account.GetWitnessPermission().GetKeys()
	if len(keys) == 0 {
		return witness, nil
	}
	return tron.AddressFromBytes(keys[0].GetAddress())
}
