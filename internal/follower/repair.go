package follower

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

// Gap repair. A missed block leaves every later one waiting for a parent,
// so one background goroutine pulls the gap from Config.BlockSource or the
// transport's BlockSyncer whenever the head stays below the highest
// validated height seen. Fetched blocks go through Engine.AddBlock like
// gossiped ones.
//
// A forged block can raise that height (only as far as real time allows, see
// checkPlausibleLocked) until the real head passes it, so attempts are
// always spaced by at least RepairBackoffMin and back off while they make
// no progress.

// stallAfter is the number of consecutive attempts without progress after
// which the engine reports itself stalled.
const stallAfter = 3

var (
	errNoCommonAncestor = errors.New("follower: no common ancestor in the retained window")
	errNoBlockSource    = errors.New("follower: no block source available")
	errStillBehind      = errors.New("follower: head still behind after sync")
)

// repairState is the Engine's gap-repair bookkeeping.
type repairState struct {
	wake   chan struct{} // cap 1, poked after every added block
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu         sync.Mutex
	stalled    bool
	backfilled int64
	attempts   int64
	failures   int64
	lastErr    string
}

func (e *Engine) pokeRepair() {
	select {
	case e.repair.wake <- struct{}{}:
	default:
	}
}

func (e *Engine) repairLoop(ctx context.Context) {
	var (
		behindSince time.Time
		lastEnd     time.Time // end of the last attempt
		lastHead    int64     // head when it ended
		backoff     time.Duration
		noProgress  int
	)
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for ctx.Err() == nil {
		st := e.tracker.headState()
		if !st.behind() {
			behindSince, backoff, noProgress = time.Time{}, 0, 0
			e.repair.mu.Lock()
			e.repair.stalled, e.repair.lastErr = false, ""
			e.repair.mu.Unlock()
			select {
			case <-ctx.Done():
			case <-e.repair.wake:
			}
			continue
		}
		if behindSince.IsZero() {
			behindSince = time.Now()
		}
		if st.head > lastHead { // gossip moved the head since the last attempt
			backoff, noProgress = 0, 0
		}
		// Due once the gap is older than the grace period and the head has
		// not moved for as long.
		due := behindSince
		if st.lastAdvance.After(due) {
			due = st.lastAdvance
		}
		due = due.Add(e.cfg.RepairGrace)
		if !lastEnd.IsZero() {
			if next := lastEnd.Add(max(backoff, e.cfg.RepairBackoffMin)); next.After(due) {
				due = next
			}
		}
		if wait := time.Until(due); wait > 0 {
			timer.Reset(wait)
			select {
			case <-ctx.Done():
			case <-e.repair.wake:
			case <-timer.C:
			}
			continue
		}

		e.repair.mu.Lock()
		e.repair.attempts++
		e.repair.mu.Unlock()
		err := e.repairOnce(ctx)
		if ctx.Err() != nil || errors.Is(err, ErrStopped) {
			return
		}
		after := e.tracker.headState()
		lastEnd, lastHead = time.Now(), after.head
		if after.head > st.head {
			backoff, noProgress = 0, 0
		} else {
			noProgress++
			backoff = min(max(2*backoff, e.cfg.RepairBackoffMin), e.cfg.RepairBackoffMax)
		}
		if err == nil {
			continue
		}

		stall := after.head <= st.head && (noProgress >= stallAfter ||
			errors.Is(err, errNoCommonAncestor) || errors.Is(err, errNoBlockSource))
		e.repair.mu.Lock()
		e.repair.failures++
		e.repair.lastErr = err.Error()
		newlyStalled := stall && !e.repair.stalled
		if stall {
			e.repair.stalled = true
		}
		e.repair.mu.Unlock()
		if newlyStalled {
			e.cfg.logf("follower: gap repair stalled at height %d (highest seen %d), retrying: %v",
				after.head, after.highest, err)
		}
	}
}

// repairOnce tries the BlockSource, then the transport's BlockSyncer. It
// returns nil only when the head has caught up.
func (e *Engine) repairOnce(ctx context.Context) error {
	var errs []error
	src := e.cfg.BlockSource
	if src != nil {
		err := e.repairFromSource(ctx, src)
		if err == nil || ctx.Err() != nil || errors.Is(err, ErrStopped) {
			return err
		}
		errs = append(errs, err)
	}
	// Looked up here: NewWithManager sets the transport after NewEngine.
	if syncer, ok := e.transport.(BlockSyncer); ok {
		err := e.repairFromPeers(ctx, syncer)
		if !e.tracker.headState().behind() {
			return nil
		}
		if err == nil {
			err = errStillBehind
		}
		errs = append(errs, err)
	} else if src == nil {
		errs = append(errs, errNoBlockSource)
	}
	return errors.Join(errs...)
}

// repairFromSource fetches by height until the head has caught up. The
// local head may be on an orphaned branch, so it walks back from head+1 to
// a retained parent and then feeds the collected blocks in ascending order.
func (e *Engine) repairFromSource(ctx context.Context, src BlockSource) error {
	for {
		st := e.tracker.headState()
		if !st.behind() {
			return nil
		}
		branch, err := e.fetchBranch(ctx, src, st)
		if err != nil {
			return err
		}
		for i := len(branch) - 1; i >= 0; i-- {
			if err := e.feedRepaired(ctx, branch[i].block, branch[i].id, e.sourceValidation()); err != nil {
				return err
			}
		}
		if e.tracker.headState().head <= st.head {
			return fmt.Errorf("follower: fetched block %d did not advance the head", st.head+1)
		}
	}
}

// fetchBranch returns, highest first, block head+1 and as many of its
// ancestors as are needed to reach a retained parent: at most RecentBlocks.
func (e *Engine) fetchBranch(ctx context.Context, src BlockSource, st headState) ([]*blockNode, error) {
	var branch []*blockNode
	for num := st.head + 1; ; num-- {
		node, err := e.fetchBlock(ctx, src, num)
		if err != nil {
			return nil, err
		}
		if n := len(branch); n > 0 && node.id != branch[n-1].parent {
			return nil, fmt.Errorf("follower: block source changed branch at height %d", num)
		}
		branch = append(branch, node)
		if e.tracker.isConnected(node.parent) {
			return branch, nil
		}
		if num <= st.oldest || len(branch) >= e.cfg.RecentBlocks {
			return nil, fmt.Errorf("%w (walked back to height %d)", errNoCommonAncestor, num)
		}
	}
}

// repairValidation is how blocks pulled from peers are validated. Repair is
// exempt from the per-height limit: a peer that filled a height with forks
// would otherwise keep the real block out for good.
func (e *Engine) repairValidation() Config {
	cfg := e.cfg
	cfg.MaxBlocksPerHeight = 0
	return cfg
}

// sourceValidation is how BlockSource blocks are validated; see BlockSource.
func (e *Engine) sourceValidation() Config {
	cfg := e.repairValidation()
	if cfg.WitnessMode == WitnessSignerPolicy {
		cfg.WitnessMode = WitnessRecoveredOnly
	}
	return cfg
}

func (e *Engine) fetchBlock(ctx context.Context, src BlockSource, num int64) (*blockNode, error) {
	ctx, cancel := context.WithTimeout(ctx, e.cfg.RepairFetchTimeout)
	defer cancel()
	block, err := src.BlockByNum(ctx, num)
	if err != nil {
		return nil, fmt.Errorf("follower: fetch block %d: %w", num, err)
	}
	node, err := validateBlock(block, tron.BlockID{}, e.sourceValidation())
	if err != nil {
		return nil, fmt.Errorf("follower: fetched block %d: %w", num, err)
	}
	if node.height != num {
		return nil, fmt.Errorf("%w: asked for block %d, got %d", ErrInvalidBlock, num, node.height)
	}
	return node, nil
}

// repairFromPeers runs one BlockSyncer pull, cancelling it if no batch
// arrives within RepairSyncTimeout.
func (e *Engine) repairFromPeers(ctx context.Context, syncer BlockSyncer) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	idle := time.AfterFunc(e.cfg.RepairSyncTimeout, cancel)
	defer idle.Stop()
	return syncer.SyncBlocks(ctx, e.tracker.summary(), func(blocks []*core.Block) error {
		idle.Stop() // our own processing time does not count
		defer idle.Reset(e.cfg.RepairSyncTimeout)
		for _, b := range blocks {
			if err := e.feedRepaired(ctx, b, tron.BlockID{}, e.repairValidation()); err != nil {
				return err
			}
		}
		return nil
	})
}

func (e *Engine) feedRepaired(ctx context.Context, block *core.Block, id tron.BlockID, validation Config) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	connected, err := e.addBlock(block, id, validation)
	if connected {
		e.repair.mu.Lock()
		e.repair.backfilled++
		e.repair.mu.Unlock()
	}
	return err
}
