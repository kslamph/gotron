package engine

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/internal/follower"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

// logStream turns a follower's block events into live contract logs, taking
// the receipts P2P does not carry from an upstream full node.
//
// It is idle, and asks the upstream nothing, until the first log
// subscription. From then on a session follows every block, also after the
// last subscriber has left, so that the bus's log replay stays gapless and a
// later reorg still revokes what was published.
//
// Logs are published in height order. A reorg publishes the orphaned logs
// again with Removed set, newest first (the exact reverse of their original
// order), before any replacement log.
//
// A session that cannot deliver a block's logs ends every log subscription
// with eventbus.ErrLogsInterrupted, empties the replay ring and stops; the
// next subscription starts a new one.
//
// A session started by a subscription with a StartBlock first fetches the
// blocks from there that the bus still retains; a live-only subscription made
// meanwhile receives them too. Later subscriptions replay only what the
// session has published: their StartBlock does not extend it backwards.
type logStream struct {
	bus *eventbus.Bus
	up  api.WalletClient

	// Set before the first subscription; tests shorten them.
	resolveTimeout time.Duration // per block, over all attempts
	attemptTimeout time.Duration // per upstream call
	minBackoff     time.Duration
	maxBackoff     time.Duration
	prefetch       int // blocks fetched at once
	maxQueued      int // blocks awaiting publication
	retain         int // published blocks a reorg can still revoke
	blockBuffer    int

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	// mu guards running and closed. It is taken before the bus's lock.
	mu      sync.Mutex
	running bool // a session is following blocks
	closed  bool
}

func newLogStream(bus *eventbus.Bus, up api.WalletClient) *logStream {
	s := &logStream{
		bus:            bus,
		up:             up,
		resolveTimeout: time.Minute,
		attemptTimeout: 10 * time.Second,
		minBackoff:     200 * time.Millisecond,
		maxBackoff:     5 * time.Second,
		prefetch:       4,
		maxQueued:      1024,
		retain:         eventbus.DefaultRecentBlocksCap,
		// Block events are pointers to shared blocks. A session starts with
		// a full replay of the block ring, so there must be room beyond it.
		blockBuffer: 1024 + bus.RecentBlocksCap(),
	}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	bus.SetLogSubscribeHook(s.demand)
	return s
}

// demand starts a session unless one is running. The block subscription is
// registered before it returns, so no later block is missed.
func (s *logStream) demand(startBlock int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running || s.closed {
		return
	}
	filter := eventbus.BlockFilter{
		IncludeTransactions: true,
		EventTypes:          []eventbus.BlockEventType{eventbus.BlockNew, eventbus.BlockReorg},
		BufferSize:          s.blockBuffer,
		Backpressure:        eventbus.BackpressureDisconnectSlow,
	}
	if startBlock > 0 {
		// Not startBlock: the bus would drop a reorg that begins below it.
		filter.StartBlock = 1
	}
	sub, err := s.bus.SubscribeBlocks(s.ctx, filter)
	if err != nil {
		if err != eventbus.ErrBusClosed && s.ctx.Err() == nil {
			s.bus.FailLogs(interrupted("cannot follow blocks: %v", err))
		}
		return
	}
	// What is buffered now is the replay; collect it before fetching, so
	// that blocks it shows as orphaned are never asked for.
	replayed := len(sub.C())
	session := &logSession{logStream: s}
	for range replayed {
		ev, ok := <-sub.C()
		if !ok {
			break
		}
		if err := session.handle(ev, startBlock); err != nil {
			sub.Close()
			s.bus.FailLogs(err)
			return
		}
	}
	s.running = true
	s.wg.Add(1)
	go session.run(sub)
}

func (s *logStream) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

func (s *logStream) close() {
	s.mu.Lock()
	first, running := !s.closed, s.running
	s.closed = true
	s.mu.Unlock()
	if first {
		s.bus.SetLogSubscribeHook(nil)
		s.cancel()
	}
	s.wg.Wait()
	if first && running {
		s.bus.FailLogs(eventbus.ErrBusClosed)
	}
}

// interrupted builds a termination error. The cause is flattened to text: it
// must not match context errors, which gateways treat as a clean end.
func interrupted(format string, args ...any) error {
	return fmt.Errorf("%w: %s", eventbus.ErrLogsInterrupted, fmt.Sprintf(format, args...))
}

// logSession is the state of one gapless run of blocks, owned by one
// goroutine.
type logSession struct {
	*logStream
	queue   []*logJob        // awaiting publication, by height
	done    []publishedBlock // published, by height
	last    int64            // height of the latest block seen; 0 before any
	evicted int64            // highest height dropped from done
}

type publishedBlock struct {
	height int64
	logs   []eventbus.ContractLogEvent
}

// logJob is one block. ready is nil until its fetch starts, and closed when
// logs and err are set.
type logJob struct {
	height int64
	id     tron.BlockID
	block  *core.Block
	cancel context.CancelFunc
	ready  chan struct{}
	logs   []eventbus.ContractLogEvent
	err    error
}

func (l *logSession) run(sub *eventbus.BlockSubscription) {
	defer l.wg.Done()
	defer sub.Close()
	defer func() {
		for _, j := range l.queue {
			j.stop()
		}
	}()
	for {
		l.startFetches()
		var head <-chan struct{}
		if len(l.queue) > 0 {
			head = l.queue[0].ready
		}
		select {
		case <-l.ctx.Done():
			return
		case ev, ok := <-sub.C():
			if !ok {
				if err := sub.Err(); err == eventbus.ErrSlowSubscriber {
					l.fail(interrupted("block events arrived faster than they could be read"))
				}
				return
			}
			if err := l.handle(ev, 0); err != nil {
				l.fail(err)
				return
			}
		case <-head:
			// A reorg already waiting goes first: it may orphan this block.
			if len(sub.C()) > 0 {
				continue
			}
			j := l.queue[0]
			if j.err != nil {
				if l.ctx.Err() == nil {
					l.fail(j.err)
				}
				return
			}
			l.queue = l.queue[1:]
			l.publish(j)
		}
	}
}

// fail ends the session and every log subscription. Both happen under mu, so
// a subscription made afterwards starts a new session.
func (l *logSession) fail(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.running = false
	l.bus.FailLogs(err)
}

// handle applies one block event. Blocks below from are followed but not
// fetched.
func (l *logSession) handle(ev eventbus.BlockEvent, from int64) error {
	switch ev.Type {
	case eventbus.BlockReorg:
		// Everything from ev.Height up is orphaned. Its replacements,
		// ev.Block included, follow as BlockNew.
		return l.revoke(ev.Height)
	case eventbus.BlockNew:
		if l.last != 0 && ev.Height != l.last+1 {
			return interrupted("block %d follows block %d", ev.Height, l.last)
		}
		l.last = ev.Height
		if ev.Height < from {
			return nil
		}
		if len(l.queue) >= l.maxQueued {
			return interrupted("upstream is %d blocks behind", len(l.queue))
		}
		l.queue = append(l.queue, &logJob{height: ev.Height, id: ev.BlockID, block: ev.Block})
	}
	return nil
}

// revoke discards the blocks at height and above.
func (l *logSession) revoke(height int64) error {
	if l.evicted != 0 && height <= l.evicted {
		return interrupted("reorg to block %d reaches below the retained window", height)
	}
	for n := len(l.queue); n > 0 && l.queue[n-1].height >= height; n-- {
		l.queue[n-1].stop()
		l.queue = l.queue[:n-1]
	}
	var removed []eventbus.ContractLogEvent
	for n := len(l.done); n > 0 && l.done[n-1].height >= height; n-- {
		logs := l.done[n-1].logs
		for i := len(logs) - 1; i >= 0; i-- {
			ev := logs[i]
			ev.Removed = true
			removed = append(removed, ev)
		}
		l.done = l.done[:n-1]
	}
	l.bus.PublishLogs(removed...)
	l.last = height - 1
	return nil
}

func (l *logSession) publish(j *logJob) {
	l.bus.PublishLogs(j.logs...)
	l.done = append(l.done, publishedBlock{j.height, j.logs})
	if len(l.done) > l.retain {
		l.evicted = l.done[0].height
		l.done = l.done[1:]
	}
}

func (l *logSession) startFetches() {
	for _, j := range l.queue[:min(len(l.queue), l.prefetch)] {
		if j.ready != nil {
			continue
		}
		j.ready = make(chan struct{})
		if !mayLog(j.block) {
			close(j.ready)
			continue
		}
		ctx, cancel := context.WithTimeout(l.ctx, l.resolveTimeout)
		j.cancel = cancel
		l.wg.Add(1)
		go func() {
			defer l.wg.Done()
			defer cancel()
			defer close(j.ready)
			j.logs, j.err = l.fetch(ctx, j)
		}()
	}
}

func (j *logJob) stop() {
	if j.cancel != nil {
		j.cancel()
	}
}

// fetch asks the upstream for j's receipts until they are those of j's block
// or ctx ends.
func (s *logStream) fetch(ctx context.Context, j *logJob) ([]eventbus.ContractLogEvent, error) {
	backoff := s.minBackoff
	for {
		attempt, cancel := context.WithTimeout(ctx, s.attemptTimeout)
		reply, err := s.up.GetTransactionInfoByBlockNum(attempt, &api.NumberMessage{Num: j.height})
		cancel()
		if err != nil {
			err = fmt.Errorf("upstream call failed")
		} else if err = checkReceipts(j.block, j.height, reply.GetTransactionInfo()); err == nil {
			return backend.BlockLogs(j.id, j.height, reply.GetTransactionInfo()), nil
		}
		select {
		case <-ctx.Done():
			return nil, interrupted("no receipts for block %d: %v", j.height, err)
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, s.maxBackoff)
	}
}

// checkReceipts verifies that infos answer for block and not for nothing yet
// (java-tron replies with an empty list) or for another fork's block at the
// same height.
func checkReceipts(block *core.Block, num int64, infos []*core.TransactionInfo) error {
	txs := block.GetTransactions()
	if len(infos) != len(txs) {
		return fmt.Errorf("%d receipts for %d transactions", len(infos), len(txs))
	}
	want := make(map[tron.TxID]int, len(txs))
	for _, tx := range txs {
		id, err := follower.TxIDOf(tx)
		if err != nil {
			return fmt.Errorf("transaction without an id")
		}
		want[id]++
	}
	timestamp := block.GetBlockHeader().GetRawData().GetTimestamp()
	for _, info := range infos {
		var id tron.TxID
		if len(info.GetId()) != len(id) {
			return fmt.Errorf("receipt without an id")
		}
		copy(id[:], info.GetId())
		if want[id] == 0 {
			return fmt.Errorf("receipts of other transactions")
		}
		want[id]--
		// A competing block may hold the same transactions.
		if n := info.GetBlockNumber(); n != 0 && n != num {
			return fmt.Errorf("receipts of another height")
		}
		if ts := info.GetBlockTimeStamp(); ts != 0 && ts != timestamp {
			return fmt.Errorf("receipts of another block")
		}
	}
	return nil
}

// mayLog reports whether any transaction of block could have emitted a log.
// Only the VM emits them, so the listed native contracts never do; anything
// not listed is fetched.
func mayLog(block *core.Block) bool {
	for _, tx := range block.GetTransactions() {
		contracts := tx.GetRawData().GetContract()
		if len(contracts) == 0 {
			return true
		}
		for _, c := range contracts {
			switch c.GetType() {
			case core.Transaction_Contract_TransferContract,
				core.Transaction_Contract_TransferAssetContract,
				core.Transaction_Contract_AccountCreateContract,
				core.Transaction_Contract_VoteWitnessContract,
				core.Transaction_Contract_WithdrawBalanceContract,
				core.Transaction_Contract_FreezeBalanceV2Contract,
				core.Transaction_Contract_UnfreezeBalanceV2Contract,
				core.Transaction_Contract_WithdrawExpireUnfreezeContract,
				core.Transaction_Contract_DelegateResourceContract,
				core.Transaction_Contract_UnDelegateResourceContract:
			default:
				return true
			}
		}
	}
	return false
}
