// Package forkfetch lazily reads and caches remote TRON state for fork mode.
//
// Consistency: java-tron serves state only at its current head. A Fetcher pins
// the block header, not the state. Each key is frozen at the moment it is first
// read, so repeated reads are stable, but different keys may come from different
// heights.
package forkfetch

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"
)

// Config configures a Fetcher.
type Config struct {
	Native  NativeUpstream  // required
	Storage StorageUpstream // nil: StorageAt returns ErrStorageFetchUnavailable

	// ForkBlock is the block whose header is pinned; 0 means the current head.
	ForkBlock uint64
	// AllowLatestState accepts a ForkBlock behind the head, knowing that state
	// reads still return latest values.
	AllowLatestState bool
	// Timeout bounds each upstream fetch; 0 means 15s.
	Timeout time.Duration
}

// Fetcher is a read-through cache over the upstreams, safe for concurrent use.
// Returned values are private copies. Errors are never cached; absence is.
// The cache is unbounded and lives as long as the Fetcher.
type Fetcher struct {
	native  NativeUpstream
	storage StorageUpstream
	timeout time.Duration

	pinned      BlockHeader
	genesis     BlockHeader
	latestState bool

	storageVerified atomic.Bool
	flights         singleflight.Group

	mu    sync.RWMutex
	cache map[cacheKey]any // nil value: known not to exist
}

type cacheKind uint8

const (
	kindAccount cacheKind = iota
	kindContract
	kindAsset
	kindParams
	kindSlot
)

type cacheKey struct {
	kind cacheKind
	addr Address
	slot Hash
	id   string
}

// New resolves the fork header and, if a storage upstream is set, checks that it
// is on the same chain. An unreachable or incapable storage upstream does not
// fail New; a different chain does.
func New(ctx context.Context, cfg Config) (*Fetcher, error) {
	if cfg.Native == nil {
		return nil, errors.New("forkfetch: Native upstream is required")
	}
	f := &Fetcher{native: cfg.Native, storage: cfg.Storage, timeout: cfg.Timeout,
		cache: map[cacheKey]any{}}
	if f.timeout <= 0 {
		f.timeout = 15 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, f.timeout)
	defer cancel()

	genesis, err := f.native.BlockByNum(ctx, 0)
	if err != nil {
		return nil, fmt.Errorf("forkfetch: genesis block: %w", err)
	}
	head, err := f.native.NowBlock(ctx)
	if err != nil {
		return nil, fmt.Errorf("forkfetch: head block: %w", err)
	}
	f.genesis, f.pinned = *genesis, *head
	if cfg.ForkBlock != 0 && cfg.ForkBlock != head.Number {
		if cfg.ForkBlock > head.Number {
			return nil, fmt.Errorf("forkfetch: fork block %d is above head %d", cfg.ForkBlock, head.Number)
		}
		if !cfg.AllowLatestState {
			return nil, fmt.Errorf("%w (fork block %d, head %d)",
				ErrHistoricalStateUnavailable, cfg.ForkBlock, head.Number)
		}
		b, err := f.native.BlockByNum(ctx, cfg.ForkBlock)
		if err != nil {
			return nil, fmt.Errorf("forkfetch: fork block %d: %w", cfg.ForkBlock, err)
		}
		f.pinned, f.latestState = *b, true
	}
	if f.storage != nil {
		if err := f.verifyStorage(ctx); errors.Is(err, ErrChainMismatch) {
			return nil, err
		}
	}
	return f, nil
}

// ForkBlock returns the pinned header.
func (f *Fetcher) ForkBlock() BlockHeader { return f.pinned }

// Genesis returns block 0; its timestamp converts Account consume times to slots.
func (f *Fetcher) Genesis() BlockHeader { return f.genesis }

// HistoricalPin reports that state reads are known to be newer than ForkBlock.
func (f *Fetcher) HistoricalPin() bool { return f.latestState }

func (f *Fetcher) verifyStorage(ctx context.Context) error {
	if f.storageVerified.Load() {
		return nil
	}
	h, err := f.storage.BlockHash(ctx, 0)
	if err != nil {
		return err
	}
	if h != f.genesis.ID {
		return ErrChainMismatch
	}
	f.storageVerified.Store(true)
	return nil
}

func (f *Fetcher) lookup(k cacheKey) (any, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	v, ok := f.cache[k]
	return v, ok
}

func (f *Fetcher) store(k cacheKey, v any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cache[k] = v
}

// load returns the cached value for k or fetches it once. The fetch runs detached
// from ctx so one caller giving up does not fail the others.
func (f *Fetcher) load(ctx context.Context, k cacheKey, fetch func(context.Context) (any, error)) (any, error) {
	v, ok := f.lookup(k)
	if !ok {
		key := string([]byte{byte(k.kind)}) + string(k.addr[:]) + string(k.slot[:]) + k.id
		ch := f.flights.DoChan(key, func() (any, error) {
			if v, ok := f.lookup(k); ok {
				return v, nil
			}
			fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), f.timeout)
			defer cancel()
			v, err := fetch(fctx)
			if errors.Is(err, ErrNotFound) {
				v = nil
			} else if err != nil {
				return nil, err
			}
			f.store(k, v)
			return v, nil
		})
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case r := <-ch:
			if r.Err != nil {
				return nil, r.Err
			}
			v = r.Val
		}
	}
	if v == nil {
		return nil, ErrNotFound
	}
	return v, nil
}

// Account returns the account, or ErrNotFound.
func (f *Fetcher) Account(ctx context.Context, addr Address) (*Account, error) {
	v, err := f.load(ctx, cacheKey{kind: kindAccount, addr: addr}, func(ctx context.Context) (any, error) {
		return f.native.Account(ctx, addr)
	})
	if err != nil {
		return nil, err
	}
	return v.(*Account).clone(), nil
}

// Contract returns contract metadata and code, or ErrNotFound.
func (f *Fetcher) Contract(ctx context.Context, addr Address) (*Contract, error) {
	v, err := f.load(ctx, cacheKey{kind: kindContract, addr: addr}, func(ctx context.Context) (any, error) {
		return f.native.Contract(ctx, addr)
	})
	if err != nil {
		return nil, err
	}
	return v.(*Contract).clone(), nil
}

// Code returns runtime code, empty for non-contracts. It needs no JSON-RPC.
func (f *Fetcher) Code(ctx context.Context, addr Address) ([]byte, error) {
	c, err := f.Contract(ctx, addr)
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return c.RuntimeCode, nil
}

// AssetIssue returns a TRC-10 token by id, or ErrNotFound.
func (f *Fetcher) AssetIssue(ctx context.Context, id string) (*AssetIssue, error) {
	v, err := f.load(ctx, cacheKey{kind: kindAsset, id: id}, func(ctx context.Context) (any, error) {
		return f.native.AssetIssue(ctx, id)
	})
	if err != nil {
		return nil, err
	}
	return v.(*AssetIssue).clone(), nil
}

// ChainParameters returns the upstream's current parameters.
func (f *Fetcher) ChainParameters(ctx context.Context) (ChainParameters, error) {
	v, err := f.load(ctx, cacheKey{kind: kindParams}, func(ctx context.Context) (any, error) {
		return f.native.ChainParameters(ctx)
	})
	if err != nil {
		return nil, err
	}
	return maps.Clone(v.(ChainParameters)), nil
}

// StorageAt returns a storage word, zero when unset. A not-found from the
// upstream is an error here, never a cached zero.
func (f *Fetcher) StorageAt(ctx context.Context, addr Address, slot Hash) (Hash, error) {
	v, err := f.load(ctx, cacheKey{kind: kindSlot, addr: addr, slot: slot}, func(ctx context.Context) (any, error) {
		if f.storage == nil {
			return nil, ErrStorageFetchUnavailable
		}
		err := f.verifyStorage(ctx)
		var word Hash
		if err == nil {
			word, err = f.storage.StorageAt(ctx, addr, slot)
		}
		if errors.Is(err, ErrNotFound) {
			return nil, &UpstreamError{Op: "storage", Message: "upstream returned no result"}
		}
		return word, err
	})
	if err != nil {
		return Hash{}, err
	}
	return v.(Hash), nil
}
