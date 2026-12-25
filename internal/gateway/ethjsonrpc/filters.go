// Polling filters: eth_newFilter, eth_newBlockFilter,
// eth_newPendingTransactionFilter and their accessors.
//
// Each filter owns a live backend subscription made at creation, so nothing
// is missed between polls. A subscription the bus ends (slow consumer, bus
// closed) surfaces as an error on the next poll and drops the filter. Expired
// filters are swept on every filter call and by one timer, which is armed
// only while filters exist.
package ethjsonrpc

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

const (
	// maxFilters caps the live filters of one Handler.
	maxFilters = 256
	// filterIdleTimeout is how long a filter survives without being polled.
	filterIdleTimeout = 5 * time.Minute
	// pendingFilterBuffer holds pending txs between two polls; the bus
	// default (1024) is only seconds of a busy follower's mempool. Block and
	// log filters use the bus defaults.
	pendingFilterBuffer = 8192
)

// subscription is what a filter needs from any eventbus.Subscription.
type subscription interface {
	Close()
	Done() <-chan struct{}
	Err() error
}

// filter is one installed filter. Exactly one of blocks, txs and logs is set.
type filter struct {
	sub    subscription
	blocks *eventbus.BlockSubscription
	txs    *eventbus.PendingTxSubscription
	logs   *eventbus.LogSubscription

	// query bounds the changes of a log filter; a LatestBlock bound is open.
	// history is what eth_getFilterLogs runs. Both are immutable.
	query, history backend.LogQuery

	lastPoll time.Time // guarded by filterRegistry.mu

	mu sync.Mutex // serialises polls; guards the fields below
	// pending holds drained logs until they have been rendered.
	pending []eventbus.ContractLogEvent
}

type filterRegistry struct {
	mu     sync.Mutex
	m      map[string]*filter
	closed bool
	now    func() time.Time
	after  func(time.Duration, func()) stopper // time.AfterFunc

	timer stopper // nil while no filter is installed
	gen   uint64  // identifies the armed timer; a stopped one may still fire
}

type stopper interface{ Stop() bool }

func newFilterRegistry() filterRegistry {
	return filterRegistry{
		m:   map[string]*filter{},
		now: time.Now,
		after: func(d time.Duration, fn func()) stopper {
			return time.AfterFunc(d, fn)
		},
	}
}

// sweepLocked removes idle filters; mu must be held.
func (r *filterRegistry) sweepLocked() {
	now := r.now()
	for id, f := range r.m {
		if now.Sub(f.lastPoll) >= filterIdleTimeout {
			delete(r.m, id)
			f.sub.Close()
		}
	}
	r.disarmIfEmptyLocked()
}

// armLocked schedules a sweep for the earliest expiry, unless one is already
// scheduled. Polls only move expiries later, so an armed timer is never late.
func (r *filterRegistry) armLocked() {
	if r.timer != nil || len(r.m) == 0 {
		return
	}
	var oldest time.Time
	for _, f := range r.m {
		if oldest.IsZero() || f.lastPoll.Before(oldest) {
			oldest = f.lastPoll
		}
	}
	r.gen++
	gen := r.gen
	r.timer = r.after(oldest.Add(filterIdleTimeout).Sub(r.now()), func() { r.expire(gen) })
}

// expire is the timer callback.
func (r *filterRegistry) expire(gen uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.timer == nil || gen != r.gen {
		return
	}
	r.timer = nil
	r.sweepLocked()
	r.armLocked()
}

func (r *filterRegistry) disarmIfEmptyLocked() {
	if r.timer != nil && len(r.m) == 0 {
		r.timer.Stop()
		r.timer = nil
	}
}

// install registers f, closing its subscription if it cannot.
func (r *filterRegistry) install(f *filter) (json.RawMessage, *backend.RPCError) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		f.sub.Close()
		return rpcErr(backend.JSONRPCError(err))
	}
	// A QUANTITY has no leading zeros.
	id := "0x" + strings.TrimLeft(hex.EncodeToString(b[:]), "0")

	r.mu.Lock()
	defer r.mu.Unlock()
	r.sweepLocked()
	var reason string
	switch {
	case r.closed:
		reason = "filters are shut down"
	case len(r.m) >= maxFilters:
		reason = fmt.Sprintf("exceed max filters: %d, uninstall one or try again later", maxFilters)
	}
	if reason != "" {
		f.sub.Close()
		return rpcErr(&backend.RPCError{Code: backend.RPCServerError, Message: reason})
	}
	f.lastPoll = r.now()
	r.m[id] = f
	r.armLocked()
	return okResult(id)
}

// poll returns the filter and renews its idle timeout.
func (r *filterRegistry) poll(id string) (*filter, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sweepLocked()
	f, ok := r.m[id]
	if ok {
		f.lastPoll = r.now()
	}
	return f, ok
}

// remove uninstalls id and reports whether it was installed.
func (r *filterRegistry) remove(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sweepLocked()
	f, ok := r.m[id]
	if ok {
		delete(r.m, id)
		f.sub.Close()
		r.disarmIfEmptyLocked()
	}
	return ok
}

// Close uninstalls every filter and refuses new ones. It is idempotent and
// safe to call while requests are being served.
func (h *Handler) Close() {
	r := &h.filters
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	for id, f := range r.m {
		delete(r.m, id)
		f.sub.Close()
	}
	r.disarmIfEmptyLocked()
}

// --- creation -------------------------------------------------------------

// Subscriptions outlive the creating request, so they use the background
// context. All disconnect rather than drop: a filter never loses events
// silently.

func (h *Handler) ethNewBlockFilter(context.Context) (json.RawMessage, *backend.RPCError) {
	sub, err := h.b.SubscribeBlocks(context.Background(), eventbus.BlockFilter{
		EventTypes:   []eventbus.BlockEventType{eventbus.BlockNew},
		Backpressure: eventbus.BackpressureDisconnectSlow,
	})
	if err != nil {
		return rpcErr(backend.JSONRPCError(err))
	}
	return h.filters.install(&filter{sub: sub, blocks: sub})
}

func (h *Handler) ethNewPendingTxFilter(context.Context) (json.RawMessage, *backend.RPCError) {
	sub, err := h.b.SubscribePendingTxs(context.Background(), eventbus.PendingTxFilter{
		BufferSize:   pendingFilterBuffer,
		Backpressure: eventbus.BackpressureDisconnectSlow,
	})
	if err != nil {
		return rpcErr(backend.JSONRPCError(err))
	}
	return h.filters.install(&filter{sub: sub, txs: sub})
}

func (h *Handler) ethNewFilter(ctx context.Context, p params) (json.RawMessage, *backend.RPCError) {
	q, rpcE := h.parseLogQuery(ctx, p)
	if rpcE != nil {
		return rpcErr(rpcE)
	}
	if q.BlockID == nil && q.FromBlock != backend.LatestBlock && q.ToBlock != backend.LatestBlock && q.FromBlock > q.ToBlock {
		return rpcErr(invalidParams("fromBlock must be <= toBlock"))
	}
	sub, err := h.b.SubscribeLogs(context.Background(), eventbus.LogFilter{
		ContractAddresses: q.Addresses,
		Topics:            q.Topics,
		Backpressure:      eventbus.BackpressureDisconnectSlow,
	})
	if err != nil {
		return rpcErr(backend.JSONRPCError(err))
	}
	// As in java-tron, the history of a filter without a fromBlock starts
	// at the head it was created on.
	history := q
	if q.BlockID == nil && q.FromBlock == backend.LatestBlock {
		head, err := h.b.NowBlock(ctx, false)
		if err != nil {
			sub.Close()
			return rpcErr(backend.JSONRPCError(err))
		}
		history.FromBlock = head.GetBlockHeader().GetRawData().GetNumber()
		if q.ToBlock != backend.LatestBlock {
			history.FromBlock = min(history.FromBlock, q.ToBlock)
		}
	}
	return h.filters.install(&filter{sub: sub, logs: sub, query: q, history: history})
}

// --- access ---------------------------------------------------------------

func filterNotFound() *backend.RPCError {
	return &backend.RPCError{Code: backend.RPCServerError, Message: "filter not found"}
}

func filterID(p params) (string, *backend.RPCError) {
	s, err := p.stringAt(0)
	if err != nil {
		return "", invalidParams("%v", err)
	}
	return strings.ToLower(s), nil
}

func (h *Handler) ethUninstallFilter(p params) (json.RawMessage, *backend.RPCError) {
	id, rpcE := filterID(p)
	if rpcE != nil {
		return rpcErr(rpcE)
	}
	return okResult(h.filters.remove(id))
}

func (h *Handler) ethGetFilterLogs(ctx context.Context, p params) (json.RawMessage, *backend.RPCError) {
	id, rpcE := filterID(p)
	if rpcE != nil {
		return rpcErr(rpcE)
	}
	f, ok := h.filters.poll(id)
	if !ok || f.logs == nil {
		return rpcErr(filterNotFound())
	}
	return h.queryLogs(ctx, f.history)
}

func (h *Handler) ethGetFilterChanges(ctx context.Context, p params) (json.RawMessage, *backend.RPCError) {
	id, rpcE := filterID(p)
	if rpcE != nil {
		return rpcErr(rpcE)
	}
	f, ok := h.filters.poll(id)
	if !ok {
		return rpcErr(filterNotFound())
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case f.blocks != nil:
		events := drain(f.blocks)
		if rpcE := h.checkEnded(id, f); rpcE != nil {
			return rpcErr(rpcE)
		}
		// Every BlockNew in order: a block that becomes canonical again is
		// reported again, as in geth.
		out := make([]string, 0, len(events))
		for _, ev := range events {
			out = append(out, "0x"+ev.BlockID.Hex())
		}
		return okResult(out)
	case f.txs != nil:
		events := drain(f.txs)
		if rpcE := h.checkEnded(id, f); rpcE != nil {
			return rpcErr(rpcE)
		}
		out := make([]string, 0, len(events))
		for _, ev := range events {
			out = append(out, "0x"+ev.TxID.Hex())
		}
		return okResult(out)
	default:
		// While a rendering is being retried nothing more is drained, so a
		// persistent failure ends in a slow-consumer disconnect.
		if len(f.pending) == 0 {
			for _, ev := range drain(f.logs) {
				if inBounds(f.query, ev) {
					f.pending = append(f.pending, ev)
				}
			}
		}
		if rpcE := h.checkEnded(id, f); rpcE != nil {
			return rpcErr(rpcE)
		}
		out, rpcE := h.renderChanges(ctx, f.pending)
		if rpcE != nil {
			return rpcErr(rpcE)
		}
		f.pending = nil
		return okResult(out)
	}
}

// drain takes the events buffered now, without blocking.
func drain[T any](sub *eventbus.Subscription[T]) []T {
	n := len(sub.C())
	out := make([]T, 0, n)
	for range n {
		ev, ok := <-sub.C()
		if !ok {
			break
		}
		out = append(out, ev)
	}
	return out
}

// checkEnded drops a filter whose subscription is over and returns the error
// to report. It runs after draining, so that no loss goes unnoticed.
func (h *Handler) checkEnded(id string, f *filter) *backend.RPCError {
	select {
	case <-f.sub.Done():
	default:
		return nil
	}
	h.filters.remove(id)
	if err := f.sub.Err(); err != nil {
		return backend.JSONRPCError(err)
	}
	return filterNotFound() // uninstalled or expired meanwhile
}

func inBounds(q backend.LogQuery, ev eventbus.ContractLogEvent) bool {
	if q.BlockID != nil {
		return ev.BlockID == *q.BlockID
	}
	return (q.FromBlock == backend.LatestBlock || ev.Height >= q.FromBlock) &&
		(q.ToBlock == backend.LatestBlock || ev.Height <= q.ToBlock)
}

// renderChanges encodes log events. Blocks are looked up by ID, because a
// reorg or revert may have put another block at the height. A log whose
// block is gone is still delivered, with transactionIndex and blockTimestamp
// zero.
func (h *Handler) renderChanges(ctx context.Context, events []eventbus.ContractLogEvent) ([]ethLog, *backend.RPCError) {
	blocks := map[tron.BlockID]*core.Block{}
	out := make([]ethLog, 0, len(events))
	for _, ev := range events {
		block, cached := blocks[ev.BlockID]
		if !cached {
			b, err := h.b.BlockByID(ctx, ev.BlockID)
			if err != nil && !isNotFoundErr(err) {
				return nil, backend.JSONRPCError(err)
			}
			if err == nil {
				block = b
			}
			blocks[ev.BlockID] = block
		}
		out = append(out, eventLog(ev, block, block.GetBlockHeader().GetRawData().GetTimestamp()))
	}
	return out, nil
}
