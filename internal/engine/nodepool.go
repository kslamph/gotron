package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/follower"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	// DefaultNodeInterval is the least time between two calls to one node.
	// Public java-tron nodes sit behind an nginx limit of 3 requests per
	// second without a burst: of two calls less than 333ms apart, the second
	// is answered with HTTP 503.
	DefaultNodeInterval = 350 * time.Millisecond

	maxNodeInterval = 30 * time.Second // while a node keeps throttling
	maxAttempts     = 3                // per call, hedges included, throttled ones not
	maxThrottled    = 10               // throttled attempts per call
	maxSlotWait     = 10 * time.Second // for a call without a deadline

	minHedgeDelay = 250 * time.Millisecond
	hungCall      = 3 * time.Second // an abandoned call this old is a failure

	failuresToPause = 3
	minPause        = 5 * time.Second
	maxPause        = 5 * time.Minute

	probeInterval = 30 * time.Second
	probeTimeout  = 4 * time.Second // more than hungCall, to count as a failure

	// maxHeadDelay is two blocks, plus one because nodes are not asked at
	// the same moment within a block interval.
	maxHeadDelay = 3 * blockTime
	blockTime    = 3 * time.Second

	latencySamples     = 8
	latencyTTL         = 5 * time.Minute
	unsupportedTTL     = 10 * time.Minute
	throttleLogEvery   = 10 * time.Minute
	unknownNodeLatency = 200 * time.Millisecond
)

// recheckEmpty holds the lookups whose empty reply means "not found", which
// a node slightly behind also says of a new object. Another node is asked
// before such a reply is believed. Accounts are not among them: an empty
// account is usually a true answer.
var recheckEmpty = map[string]bool{
	api.Wallet_GetBlockByNum_FullMethodName:                true,
	api.Wallet_GetBlockById_FullMethodName:                 true,
	api.Wallet_GetTransactionById_FullMethodName:           true,
	api.Wallet_GetTransactionInfoById_FullMethodName:       true,
	api.Wallet_GetTransactionInfoByBlockNum_FullMethodName: true,
}

// NodePoolConfig configures NewNodePool.
type NodePoolConfig struct {
	Nodes    []grpc.ClientConnInterface // java-tron Wallet services
	Genesis  tron.BlockID
	Interval time.Duration // between calls to one node; 0 is DefaultNodeInterval
	// Logf receives changes of a node's state; nil discards them. Nodes are
	// named by index only, since an address may embed a credential.
	Logf func(format string, args ...any)
}

// NodePool spreads unary read calls over rate-limited full nodes. A call
// goes to the node expected to finish it first, counting the wait for the
// node's next permitted call, so near nodes serve the normal load and far
// ones the overflow. Failed calls move to another node, and a call that runs
// unusually long is repeated on an idle one.
//
// A call may thus run on several nodes at once: it must be a read, and its
// CallOptions must not point at shared results (grpc.Header, grpc.Trailer).
type NodePool struct {
	genesis  tron.BlockID
	interval time.Duration
	logf     func(string, ...any)
	stop     context.CancelFunc
	wg       sync.WaitGroup

	mu      sync.Mutex
	nodes   []*poolNode
	changed chan struct{} // closed and replaced when a probe ends
}

var _ grpc.ClientConnInterface = (*NodePool)(nil)

type poolNode struct {
	index int
	conn  grpc.ClientConnInterface

	// Guarded by NodePool.mu.
	verified bool // serves the right chain
	mismatch bool // serves another chain; never used
	checked  bool // the first probe has ended

	next        time.Time // earliest next call
	interval    time.Duration
	widenedAt   time.Time
	throttleLog time.Time

	failures    int // consecutive
	paused      bool
	pausedAt    time.Time
	pausedUntil time.Time
	pause       time.Duration

	probing   bool
	nextProbe time.Time
	headBy    headSource
	headAt    time.Time
	headDelay time.Duration // probe time minus head height in block times

	latency     map[string]*latencyWindow
	unsupported map[string]time.Time
}

// headSource is how a node is asked for its head: with the first of these
// that it answers usefully.
type headSource int

const (
	headByInfo   headSource = iota // GetNodeInfo
	headByHeader                   // GetBlock without transactions; some providers refuse GetNodeInfo
	headUnknown                    // only check that the node answers
)

type latencyWindow struct {
	samples []time.Duration
	last    time.Time
}

func (w *latencyWindow) add(d time.Duration, now time.Time) {
	if now.Sub(w.last) > latencyTTL {
		w.samples = nil
	}
	if len(w.samples) == latencySamples {
		w.samples = w.samples[1:]
	}
	w.samples, w.last = append(w.samples, d), now
}

func (w *latencyWindow) median() time.Duration {
	s := slices.Sorted(slices.Values(w.samples))
	return s[len(s)/2]
}

// NewNodePool starts checking the nodes at once. The caller must Close the
// pool, and closes the nodes' connections itself afterwards.
func NewNodePool(cfg NodePoolConfig) *NodePool {
	ctx, cancel := context.WithCancel(context.Background())
	p := &NodePool{
		genesis: cfg.Genesis, interval: cfg.Interval, logf: cfg.Logf,
		stop: cancel, changed: make(chan struct{}),
	}
	if p.interval <= 0 {
		p.interval = DefaultNodeInterval
	}
	if p.logf == nil {
		p.logf = func(string, ...any) {}
	}
	for i, c := range cfg.Nodes {
		p.nodes = append(p.nodes, &poolNode{
			index: i, conn: c, interval: p.interval,
			latency: map[string]*latencyWindow{}, unsupported: map[string]time.Time{},
		})
	}
	p.probeDue(ctx)
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				p.probeDue(ctx)
			}
		}
	}()
	return p
}

// Close stops the probes. Calls in progress are not interrupted.
func (p *NodePool) Close() error {
	p.stop()
	p.wg.Wait()
	return nil
}

// NewStream is not supported: every read of a fallback is unary.
func (p *NodePool) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, status.Error(codes.Unimplemented, "node pool: streams are not supported")
}

type poolResult struct {
	node  *poolNode
	reply proto.Message
	err   error
}

// Invoke implements grpc.ClientConnInterface.
func (p *NodePool) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	out, ok := reply.(proto.Message)
	if !ok {
		return status.Error(codes.Internal, "node pool: reply is not a protobuf message")
	}
	if err := p.ready(ctx); err != nil {
		return err
	}
	callCtx, cancel := context.WithCancel(ctx)
	defer cancel() // abandons the slower attempts

	results := make(chan poolResult, maxAttempts+maxThrottled)
	tried := map[*poolNode]bool{}
	launched, running, throttled := 0, 0, 0
	hedge := time.NewTimer(time.Hour)
	defer hedge.Stop()
	launch := func(idleOnly bool) error {
		if launched == maxAttempts {
			return status.Error(codes.Unavailable, "node pool: out of attempts")
		}
		n, wait, hedgeAfter, err := p.reserve(ctx, method, tried, idleOnly)
		if err != nil {
			return err
		}
		tried[n] = true
		launched++
		running++
		hedge.Reset(wait + hedgeAfter)
		go func() {
			r := poolResult{node: n, reply: out.ProtoReflect().New().Interface()}
			r.err = p.attempt(callCtx, n, wait, method, args, r.reply, opts)
			results <- r
		}()
		return nil
	}
	if err := launch(false); err != nil {
		return err
	}

	var lastErr error
	empty := false // a node has answered "not found"
	for {
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()

		case <-hedge.C:
			if launched < maxAttempts && launch(true) != nil {
				hedge.Reset(100 * time.Millisecond)
			}

		case r := <-results:
			running--
			if r.err == nil {
				if recheckEmpty[method] && proto.Size(r.reply) == 0 && !empty {
					empty = true
					if running > 0 || launch(false) == nil {
						continue
					}
				}
				proto.Reset(out)
				proto.Merge(out, r.reply)
				return nil
			}
			if err := ctx.Err(); err != nil {
				return status.FromContextError(err).Err()
			}
			lastErr = r.err
			kind := classify(r.err)
			if kind == callFinal && !empty {
				return r.err
			}
			if kind == callThrottled && throttled < maxThrottled {
				// Busy is not broken: the attempt does not count, and the
				// node may be asked again in its next slot.
				throttled++
				launched--
				delete(tried, r.node)
			}
			if running > 0 || launch(false) == nil {
				continue
			}
			if empty { // the second opinion failed; the first stands
				proto.Reset(out)
				return nil
			}
			return lastErr
		}
	}
}

// ready waits for a node on the right chain. It fails once every node has
// been asked in vain.
func (p *NodePool) ready(ctx context.Context) error {
	for {
		p.mu.Lock()
		pending, mismatches := false, 0
		for _, n := range p.nodes {
			if n.verified {
				p.mu.Unlock()
				return nil
			}
			if n.mismatch {
				mismatches++
			} else if n.probing || !n.checked {
				pending = true
			}
		}
		changed := p.changed
		p.mu.Unlock()
		if mismatches == len(p.nodes) {
			return fmt.Errorf("%w: %w", ErrChainMismatch, backend.Errorf(backend.ErrUpstream, "every fallback node is on another chain"))
		}
		if !pending {
			return status.Error(codes.Unavailable, "node pool: no node is reachable")
		}
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-changed:
		}
	}
}

// reserve picks a node not yet tried and takes its next slot, which begins
// after wait. idleOnly accepts only a healthy node that is free now.
func (p *NodePool) reserve(ctx context.Context, method string, tried map[*poolNode]bool, idleOnly bool) (n *poolNode, wait, hedgeAfter time.Duration, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	limit := maxSlotWait
	if d, ok := ctx.Deadline(); ok {
		limit = d.Sub(now)
	}
	if idleOnly {
		limit = 0
	}
	best := func(eligible func(*poolNode) bool, cost func(*poolNode, time.Duration) time.Duration) (found *poolNode) {
		var lowest time.Duration
		for _, c := range p.nodes {
			w := max(c.next.Sub(now), 0)
			if !c.verified || tried[c] || w > limit || !eligible(c) {
				continue
			}
			if v := cost(c, w); found == nil || v < lowest {
				found, lowest = c, v
			}
		}
		return found
	}
	finish := func(c *poolNode, w time.Duration) time.Duration { return w + c.estimate(method, now) }
	supports := func(c *poolNode) bool { return !now.Before(c.unsupported[method]) }
	reference := p.referenceDelay(now)
	n = best(func(c *poolNode) bool {
		return !c.paused && supports(c) && !c.behind(reference, now)
	}, finish)
	if n == nil && !idleOnly {
		n = best(func(c *poolNode) bool { return !c.paused }, finish)
	}
	if n == nil && !idleOnly {
		// Everything is paused: the node due back first is the best guess.
		n = best(func(*poolNode) bool { return true }, func(c *poolNode, _ time.Duration) time.Duration {
			return c.pausedUntil.Sub(now)
		})
	}
	if n == nil {
		return nil, 0, 0, status.Error(codes.ResourceExhausted, "node pool: no node is free in time")
	}
	wait = n.take(now)
	return n, wait, min(max(3*n.estimate(method, now), minHedgeDelay), hungCall), nil
}

// take reserves the node's next slot and returns the wait for it.
func (n *poolNode) take(now time.Time) time.Duration {
	wait := max(n.next.Sub(now), 0)
	n.next = now.Add(wait + n.interval)
	return wait
}

// estimate is the usual duration of method. An unknown method is taken to be
// as fast as the node's fastest, which gets it tried and measured.
func (n *poolNode) estimate(method string, now time.Time) time.Duration {
	if w := n.latency[method]; w != nil && now.Sub(w.last) <= latencyTTL {
		return w.median()
	}
	fastest := time.Duration(-1)
	for _, w := range n.latency {
		if m := w.median(); now.Sub(w.last) <= latencyTTL && (fastest < 0 || m < fastest) {
			fastest = m
		}
	}
	if fastest < 0 {
		return unknownNodeLatency
	}
	return fastest
}

func (n *poolNode) headKnown(now time.Time) bool {
	return !n.headAt.IsZero() && now.Sub(n.headAt) < 3*probeInterval
}

func (n *poolNode) behind(reference time.Duration, now time.Time) bool {
	return n.headKnown(now) && n.headDelay-reference > maxHeadDelay
}

// referenceDelay is the second most advanced node's head delay, so that one
// node claiming an impossible height cannot discredit the others.
func (p *NodePool) referenceDelay(now time.Time) time.Duration {
	var delays []time.Duration
	for _, n := range p.nodes {
		if n.headKnown(now) {
			delays = append(delays, n.headDelay)
		}
	}
	if len(delays) == 0 {
		return 0
	}
	slices.Sort(delays)
	return delays[min(1, len(delays)-1)]
}

// attempt makes one call in the slot that begins after wait.
func (p *NodePool) attempt(ctx context.Context, n *poolNode, wait time.Duration, method string, args, reply any, opts []grpc.CallOption) error {
	if wait > 0 {
		t := time.NewTimer(wait)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
	start := time.Now()
	err := n.conn.Invoke(ctx, method, args, reply, opts...)
	p.settle(ctx, n, method, start, err)
	return err
}

// settle updates n after a call.
func (p *NodePool) settle(ctx context.Context, n *poolNode, method string, start time.Time, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	took := now.Sub(start)
	sample := func() {
		w := n.latency[method]
		if w == nil {
			w = &latencyWindow{}
			n.latency[method] = w
		}
		w.add(took, now)
	}
	if err == nil {
		sample()
		n.interval = max(n.interval*9/10, p.interval)
		p.recovered(n)
		return
	}
	if ctx.Err() != nil { // abandoned
		usual := n.estimate(method, now)
		if took > usual {
			sample() // it takes at least this long
		}
		if took >= max(hungCall, 3*usual) {
			p.failed(n, now, codes.DeadlineExceeded.String())
		}
		return
	}
	kind := classify(err)
	if kind != callNodeFailed {
		p.recovered(n) // it did answer
	}
	switch kind {
	case callThrottled:
		if start.Before(n.widenedAt) {
			return // sent before the last widening took effect
		}
		n.interval = min(max(2*n.interval, DefaultNodeInterval), maxNodeInterval)
		n.widenedAt = now
		if t := now.Add(n.interval); t.After(n.next) {
			n.next = t
		}
		if n.throttleLog.IsZero() || now.Sub(n.throttleLog) >= throttleLogEvery {
			n.throttleLog = now
			p.logf("fallback: grpc_nodes[%d] is rate limiting; slowing down", n.index)
		}
	case callUnsupported:
		n.unsupported[method] = now.Add(unsupportedTTL)
	case callNodeFailed:
		p.failed(n, now, describe(err))
	}
}

func (p *NodePool) recovered(n *poolNode) {
	if n.paused {
		p.logf("fallback: grpc_nodes[%d] is back", n.index)
	}
	n.failures, n.paused, n.pause = 0, false, 0
}

// failed counts a failure. A paused node that fails again is paused longer.
func (p *NodePool) failed(n *poolNode, now time.Time, reason string) {
	n.failures++
	if n.paused && now.Before(n.pausedUntil) || !n.paused && n.failures < failuresToPause {
		return
	}
	if !n.paused {
		p.logf("fallback: grpc_nodes[%d] is not used for now: %s", n.index, reason)
	}
	n.pause = min(max(2*n.pause, minPause), maxPause)
	n.paused, n.pausedAt, n.pausedUntil = true, now, now.Add(n.pause)
}

// probeDue starts the probes that are due: of every usable node each
// probeInterval, and of a paused or unverified one when its pause ends.
func (p *NodePool) probeDue(ctx context.Context) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	usable := slices.ContainsFunc(p.nodes, func(n *poolNode) bool { return n.verified && !n.paused })
	for _, n := range p.nodes {
		due := n.nextProbe
		if n.paused {
			due = n.pausedUntil
			// With nothing usable, the fault may be our own network's: do
			// not sit out long pauses.
			if t := n.pausedAt.Add(minPause); !usable && t.Before(due) {
				due = t
			}
		}
		if n.mismatch || n.probing || now.Before(due) {
			continue
		}
		n.probing, n.nextProbe = true, now.Add(probeInterval)
		if n.paused {
			n.pausedUntil = now // so that a failure extends the pause
		}
		wait := n.take(now)
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			p.probe(ctx, n, wait)
		}()
	}
}

// probe checks the chain of a new node, and the head of a known one.
func (p *NodePool) probe(ctx context.Context, n *poolNode, wait time.Duration) {
	p.mu.Lock()
	verified, headBy := n.verified, n.headBy
	p.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, wait+probeTimeout)
	defer cancel()

	var err error
	var id tron.BlockID
	var head int64
	switch {
	case !verified || headBy == headUnknown:
		b := &core.Block{}
		err = p.attempt(ctx, n, wait, api.Wallet_GetBlockByNum_FullMethodName, &api.NumberMessage{Num: 0}, b, nil)
		if err == nil {
			id, err = follower.ComputeBlockID(b)
		}
	case headBy == headByHeader:
		b := &api.BlockExtention{}
		err = p.attempt(ctx, n, wait, api.Wallet_GetBlock_FullMethodName, &api.BlockReq{}, b, nil)
		head = b.GetBlockHeader().GetRawData().GetNumber()
	default:
		info := &core.NodeInfo{}
		err = p.attempt(ctx, n, wait, api.Wallet_GetNodeInfo_FullMethodName, &api.EmptyMessage{}, info, nil)
		head = headOf(info.GetBlock())
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	n.probing, n.checked = false, true
	switch {
	case err != nil && !verified:
		// Not usable yet. Without the usual three failures, ask again soon.
		if !n.paused {
			n.failures = failuresToPause - 1
			p.failed(n, now, describe(err))
		}
	case err != nil:
		if k := classify(err); headBy != headUnknown && (k == callUnsupported || k == callOtherNode || k == callFinal) {
			n.headBy++ // alive, but does not tell its head this way
			n.nextProbe = now
		}
	case !verified && id != p.genesis:
		n.mismatch = true
		p.logf("fallback: grpc_nodes[%d] is on another chain (genesis %s) and will not be used", n.index, id.Hex())
	case !verified:
		n.verified = true
		n.nextProbe = now // learn its head
	case headBy == headUnknown:
	case head <= 0:
		n.headBy++
		n.nextProbe = now
	default:
		n.headAt = now
		n.headDelay = time.Duration(now.UnixNano() - head*int64(blockTime))
	}
	close(p.changed)
	p.changed = make(chan struct{})
}

// headOf parses NodeInfo's "Num:123,ID:00ab…"; 0 if it is something else.
func headOf(s string) int64 {
	s, _, _ = strings.Cut(strings.TrimPrefix(s, "Num:"), ",")
	num, err := strconv.ParseInt(s, 10, 64)
	if err != nil || num < 0 {
		return 0
	}
	return num
}

type callKind int

const (
	callFinal       callKind = iota // the answer; do not repeat
	callOtherNode                   // may be the request's fault; ask another node
	callUnsupported                 // this node lacks the method
	callThrottled                   // over the node's rate limit
	callNodeFailed                  // the node's fault
)

// classify decides what an error says about the node that returned it. Only
// transport-level failures count against a node: java-tron reports a bad
// request as Internal, and a client sending those must not take nodes out of
// use.
func classify(err error) callKind {
	if errors.Is(err, context.DeadlineExceeded) {
		return callNodeFailed
	}
	s, ok := status.FromError(err)
	if !ok {
		return callNodeFailed
	}
	msg := s.Message()
	switch s.Code() {
	case codes.Unavailable:
		// gRPC's wording for a reply that is not gRPC, such as nginx's.
		const httpStatus = "unexpected HTTP status code received from server: "
		if strings.Contains(msg, httpStatus+"503") || strings.Contains(msg, httpStatus+"429") {
			return callThrottled
		}
		if strings.Contains(msg, "unavailable due to config") { // java-tron's disabled APIs
			return callUnsupported
		}
		return callNodeFailed
	case codes.ResourceExhausted:
		if strings.Contains(msg, "larger than max") { // our own size limit
			return callFinal
		}
		return callThrottled
	case codes.DeadlineExceeded:
		return callNodeFailed
	case codes.Unimplemented:
		return callUnsupported
	case codes.Unknown:
		if strings.Contains(msg, " is not allowed") { // PublicNode's refused methods
			return callUnsupported
		}
		return callOtherNode
	case codes.Internal, codes.Aborted, codes.Canceled, codes.PermissionDenied, codes.Unauthenticated:
		return callOtherNode
	}
	return callFinal
}
