package follower

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

// A TRON block fills at most one slot, so height cannot grow faster than one
// per slot interval. slotSlack tolerates a little irregularity.
const (
	slotMs    = 3000
	slotSlack = 2
)

// maxSummary is the most ids a BlockSyncer summary may carry.
const maxSummary = 30

// TrackerStats is a point-in-time copy of tracker counters.
type TrackerStats struct {
	BlocksProcessed   int64 // distinct valid blocks connected into the tree
	DuplicateBlocks   int64
	InvalidBlocks     int64
	ImplausibleBlocks int64 // rejected for their timestamp or height
	Reorgs            int64
	ForkDropped       int64
	BufferedBlocks    int // currently buffered, awaiting a parent
	BufferedDropped   int64
	HeadHeight        int64
	HasHead           bool
	SolidHeight       int64 // internal solid height (anchorHeight-1 before first BlockSolid)
	HasSolid          bool
	CanonicalRetained int
}

// Tracker maintains the follower's block tree: a bounded canonical
// window, fork branches inside that window, and a bounded buffer of
// out-of-order blocks awaiting parents. It is safe for concurrent use;
// AddBlock serializes internally.
//
// Fork-choice rule: the canonical chain is the branch whose tip height
// is greatest; a competing branch replaces the canonical chain only
// when its tip *exceeds* the head height (ties keep the incumbent).
// Solidity never regresses (solidHeight is monotonic even across a
// reorg; solidity after a reorg is recomputed on the new branch).
type Tracker struct {
	mu  sync.Mutex
	cfg Config

	all               map[tron.BlockID]*blockNode // connected tree (canonical + forks)
	buffered          map[tron.BlockID]*blockNode // parent not yet known
	bufferedByParent  map[tron.BlockID][]tron.BlockID
	canonicalByHeight map[int64]tron.BlockID

	hasHead    bool
	headID     tron.BlockID
	headHeight int64

	hasSolid    bool
	solidID     tron.BlockID
	solidHeight int64

	// highestSeen is the greatest height of any validated block that was
	// connected or awaited a parent (kept even when the buffer drops it).
	highestSeen int64
	lastAdvance time.Time // when the head last moved up

	// onAncestorBlock, when set (by Engine, same package), is called
	// with a block that joins the canonical chain silently as a
	// missing ancestor of the head (no BlockNew is emitted for it).
	onAncestorBlock func(*core.Block)

	stats TrackerStats // counters only; heights/bools are derived
}

// NewTracker creates a Tracker with normalized config.
func NewTracker(cfg Config) *Tracker {
	cfg = normalizeConfig(cfg)
	return &Tracker{
		cfg:               cfg,
		all:               make(map[tron.BlockID]*blockNode),
		buffered:          make(map[tron.BlockID]*blockNode),
		bufferedByParent:  make(map[tron.BlockID][]tron.BlockID),
		canonicalByHeight: make(map[int64]tron.BlockID),
	}
}

// AddBlock validates block and inserts it into the tree, returning the
// events to publish in order (BlockNew / BlockReorg / BlockSolid).
// expectedID, when non-zero, must equal the computed BlockID — the p2p
// layer computes it from the received header bytes, so a mismatch means
// corruption. A duplicate block yields no events and a nil error.
func (t *Tracker) AddBlock(block *core.Block, expectedID tron.BlockID) ([]eventbus.BlockEvent, error) {
	events, _, err := t.addBlock(block, expectedID, t.cfg)
	return events, err
}

// addBlock is AddBlock, also reporting whether the block newly joined the
// connected tree. The block is validated under validation, whose
// MaxBlocksPerHeight also applies to it (0 = no limit).
func (t *Tracker) addBlock(block *core.Block, expectedID tron.BlockID, validation Config) ([]eventbus.BlockEvent, bool, error) {
	node, err := validateBlock(block, expectedID, validation)
	if err != nil {
		t.countInvalid()
		return nil, false, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.all[node.id]; ok {
		t.stats.DuplicateBlocks++
		return nil, false, nil
	}
	if _, ok := t.buffered[node.id]; ok {
		t.stats.DuplicateBlocks++
		return nil, false, nil
	}
	var events []eventbus.BlockEvent
	if err := t.insertLocked(node, validation.MaxBlocksPerHeight, &events); err != nil {
		return events, false, err
	}
	_, connected := t.all[node.id]
	t.pruneLocked()
	return events, connected, nil
}

func (t *Tracker) countInvalid() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.stats.InvalidBlocks++
}

// insertLocked connects node (or buffers it). Caller holds t.mu and has
// already ruled out duplicates.
func (t *Tracker) insertLocked(node *blockNode, maxPerHeight int, events *[]eventbus.BlockEvent) error {
	if !t.hasHead {
		// Bootstrap: a stateless follower starts mid-chain, so the
		// first valid block anchors the tree whatever its parent.
		if err := t.checkNotFutureLocked(node); err != nil {
			return err
		}
		t.all[node.id] = node
		t.stats.BlocksProcessed++
		t.hasHead = true
		t.headID = node.id
		t.headHeight = node.height
		t.advancedLocked()
		t.solidHeight = node.height - 1
		t.rebuildCanonicalLocked()
		*events = append(*events, newBlockEvent(eventbus.BlockNew, node))
		t.advanceSolidityLocked(events)
		t.promoteLocked(node.id, events)
		return nil
	}

	// Ancestor prepend: node is the missing parent of the canonical
	// block one height above it (covers the anchor's parent arriving
	// late, in decreasing order). It joins the canonical chain
	// silently — no BlockNew, since its descendant was already
	// announced as head.
	if nextID, ok := t.canonicalByHeight[node.height+1]; ok {
		if next := t.all[nextID]; next != nil && next.parent == node.id {
			t.all[node.id] = node
			t.stats.BlocksProcessed++
			t.rebuildCanonicalLocked()
			if t.onAncestorBlock != nil {
				t.onAncestorBlock(node.block)
			}
			t.promoteLocked(node.id, events)
			return nil
		}
	}

	parentNode, parentKnown := t.all[node.parent]
	if !parentKnown {
		// Out of order: buffer until the parent arrives. Bounded so a
		// hostile or broken peer cannot exhaust memory; when full the
		// incoming block is dropped (nearer-future parents already
		// buffered are preserved).
		if err := t.checkPlausibleLocked(node); err != nil {
			return err
		}
		t.highestSeen = max(t.highestSeen, node.height)
		if len(t.buffered) >= t.cfg.MaxBufferedBlocks {
			t.stats.BufferedDropped++
			return nil
		}
		t.buffered[node.id] = node
		t.bufferedByParent[node.parent] = append(t.bufferedByParent[node.parent], node.id)
		return nil
	}
	if node.height != parentNode.height+1 {
		t.stats.InvalidBlocks++
		return fmt.Errorf("%w: height %d does not follow parent height %d (id %s)",
			ErrInvalidBlock, node.height, parentNode.height, node.id.Hex())
	}
	// Without these a single signer could extend its branch without limit.
	if err := t.checkNotFutureLocked(node); err != nil {
		return err
	}
	if ts, parentTs := blockTimeMs(node.block), blockTimeMs(parentNode.block); ts < parentTs+slotMs {
		t.stats.ImplausibleBlocks++
		return fmt.Errorf("%w: block %d at %d is less than a slot after its parent at %d",
			ErrInvalidBlock, node.height, ts, parentTs)
	}

	if maxPerHeight > 0 {
		atHeight := 0
		for _, n := range t.all {
			if n.height == node.height {
				atHeight++
			}
		}
		if atHeight >= maxPerHeight {
			t.stats.ForkDropped++
			return nil
		}
	}
	t.all[node.id] = node
	t.stats.BlocksProcessed++

	switch {
	case node.parent == t.headID && node.height == t.headHeight+1:
		// Canonical extension.
		t.headID = node.id
		t.headHeight = node.height
		t.advancedLocked()
		t.rebuildCanonicalLocked()
		*events = append(*events, newBlockEvent(eventbus.BlockNew, node))
		t.advanceSolidityLocked(events)
		t.promoteLocked(node.id, events)
	case node.height > t.headHeight:
		// Fork branch tip exceeding the head: switch chains.
		t.reorgToLocked(node, events)
		t.advanceSolidityLocked(events)
		t.promoteLocked(node.id, events)
	default:
		// Fork block at or below head height: retained silently; its
		// buffered descendants may still extend it past the head.
		t.promoteLocked(node.id, events)
	}
	return nil
}

func blockTimeMs(b *core.Block) int64 {
	return b.GetBlockHeader().GetRawData().GetTimestamp()
}

// checkNotFutureLocked rejects a block timestamped too far ahead of the clock.
func (t *Tracker) checkNotFutureLocked(node *blockNode) error {
	limit := t.cfg.Now().Add(t.cfg.MaxFutureDrift).UnixMilli()
	if ts := blockTimeMs(node.block); ts > limit {
		t.stats.ImplausibleBlocks++
		return fmt.Errorf("%w: block %d timestamp %d is in the future", ErrInvalidBlock, node.height, ts)
	}
	return nil
}

// checkPlausibleLocked vets a block whose parent is unknown, so that a forged
// one cannot raise highestSeen beyond what real time allows.
//
// The slot rule only holds between a block and its ancestor. The head may be
// on a sparse orphaned branch, where the canonical chain is higher yet no
// later, so it is measured from the oldest retained canonical block instead.
// Blocks at or below the head cannot raise highestSeen and are exempt.
func (t *Tracker) checkPlausibleLocked(node *blockNode) error {
	if err := t.checkNotFutureLocked(node); err != nil {
		return err
	}
	if node.height <= t.headHeight {
		return nil
	}
	low, ok := t.minCanonicalHeightLocked()
	if !ok {
		return nil
	}
	ref := t.all[t.canonicalByHeight[low]]
	ts, refTs := blockTimeMs(node.block), blockTimeMs(ref.block)
	// Compare before subtracting: ts is attacker-chosen and could wrap.
	if ts < refTs || node.height-ref.height > (ts-refTs)/slotMs+slotSlack {
		t.stats.ImplausibleBlocks++
		return fmt.Errorf("%w: block %d is too high for timestamp %d (block %d is at %d)",
			ErrInvalidBlock, node.height, ts, ref.height, refTs)
	}
	return nil
}

// promoteLocked connects buffered children of parentID (recursively).
func (t *Tracker) promoteLocked(parentID tron.BlockID, events *[]eventbus.BlockEvent) {
	childIDs := t.bufferedByParent[parentID]
	if len(childIDs) == 0 {
		return
	}
	delete(t.bufferedByParent, parentID)
	sort.Slice(childIDs, func(i, j int) bool {
		a, b := t.buffered[childIDs[i]], t.buffered[childIDs[j]]
		if a == nil || b == nil {
			return childIDs[i].Hex() < childIDs[j].Hex()
		}
		if a.height != b.height {
			return a.height < b.height
		}
		return childIDs[i].Hex() < childIDs[j].Hex()
	})
	for _, cid := range childIDs {
		child, ok := t.buffered[cid]
		if !ok {
			continue
		}
		delete(t.buffered, cid)
		// Height/parent mismatches are counted inside insertLocked.
		_ = t.insertLocked(child, t.cfg.MaxBlocksPerHeight, events)
	}
}

// reorgToLocked switches the canonical chain to tip's branch.
func (t *Tracker) reorgToLocked(tip *blockNode, events *[]eventbus.BlockEvent) {
	canonical := make(map[tron.BlockID]struct{}, len(t.canonicalByHeight))
	for _, id := range t.canonicalByHeight {
		canonical[id] = struct{}{}
	}
	var branchReversed []*blockNode
	cur := tip
	for cur != nil {
		if _, isCanonical := canonical[cur.id]; isCanonical {
			break
		}
		branchReversed = append(branchReversed, cur)
		cur = t.all[cur.parent]
	}
	if cur == nil || len(branchReversed) == 0 {
		// No common ancestor inside the retained window: cannot prove
		// the switch. Node stays a fork (defensive; connected nodes
		// always trace back to a canonical ancestor).
		t.cfg.logf("follower: fork tip %s at %d has no canonical ancestor in window", tip.id.Hex(), tip.height)
		return
	}
	ancestor := cur
	branch := make([]*blockNode, len(branchReversed))
	for i, n := range branchReversed {
		branch[len(branchReversed)-1-i] = n
	}
	orphaned := make([]*core.Block, 0, t.headHeight-ancestor.height)
	for h := ancestor.height + 1; h <= t.headHeight; h++ {
		if id, ok := t.canonicalByHeight[h]; ok {
			if n := t.all[id]; n != nil {
				orphaned = append(orphaned, n.block)
			}
		}
	}
	t.headID = tip.id
	t.headHeight = tip.height
	t.advancedLocked()
	t.rebuildCanonicalLocked()
	t.stats.Reorgs++

	// One BlockReorg whose Block is the first replacement block (at
	// ancestor.height+1) with RemovedBlocks = orphaned old branch in
	// height order, followed by BlockNew for every new-branch block.
	reorgEv := newBlockEvent(eventbus.BlockReorg, branch[0])
	reorgEv.RemovedBlocks = orphaned
	*events = append(*events, reorgEv)
	for _, n := range branch {
		*events = append(*events, newBlockEvent(eventbus.BlockNew, n))
	}
}

func newBlockEvent(typ eventbus.BlockEventType, n *blockNode) eventbus.BlockEvent {
	ev := eventbus.BlockEvent{
		Type:    typ,
		Height:  n.height,
		BlockID: n.id,
		Block:   n.block,
	}
	if n.block != nil && n.block.GetBlockHeader() != nil && n.block.GetBlockHeader().GetRawData() != nil {
		ev.TimestampMs = n.block.GetBlockHeader().GetRawData().GetTimestamp()
	}
	return ev
}

func (t *Tracker) rebuildCanonicalLocked() {
	t.canonicalByHeight = make(map[int64]tron.BlockID)
	if !t.hasHead {
		return
	}
	cur := t.all[t.headID]
	for cur != nil {
		t.canonicalByHeight[cur.height] = cur.id
		cur = t.all[cur.parent]
	}
}

func (t *Tracker) minCanonicalHeightLocked() (int64, bool) {
	if len(t.canonicalByHeight) == 0 {
		return 0, false
	}
	min := t.headHeight
	for h := range t.canonicalByHeight {
		if h < min {
			min = h
		}
	}
	return min, true
}

// advanceSolidityLocked emits BlockSolid for every newly solid canonical
// height, in ascending order. Solidity is monotonic: solidHeight never
// decreases, even across a reorg.
func (t *Tracker) advanceSolidityLocked(events *[]eventbus.BlockEvent) {
	if !t.hasHead {
		return
	}
	minH, ok := t.minCanonicalHeightLocked()
	if !ok {
		return
	}
	start := t.solidHeight + 1
	if start < minH {
		start = minH
	}
	if start > t.headHeight {
		return
	}
	var targets []int64
	if t.cfg.SolidWitnessThreshold < 0 {
		target := t.headHeight - t.cfg.SolidFallbackDistance
		for h := start; h <= target; h++ {
			targets = append(targets, h)
		}
	} else {
		threshold := t.cfg.SolidWitnessThreshold
		// distinctAfter[h] = distinct witness keys in canonical
		// blocks (h, head]. Computed descending with a running set.
		distinctAfter := make(map[int64]int, t.headHeight-start+2)
		seen := make(map[string]struct{})
		for h := t.headHeight; h >= start; h-- {
			distinctAfter[h] = len(seen)
			if id, ok := t.canonicalByHeight[h]; ok {
				if n := t.all[id]; n != nil && n.witnessKey != "" {
					seen[n.witnessKey] = struct{}{}
				}
			}
		}
		for h := start; h <= t.headHeight; h++ {
			if distinctAfter[h] < threshold {
				break // fewer followers at higher heights: no later h qualifies
			}
			targets = append(targets, h)
		}
	}
	for _, h := range targets {
		id, ok := t.canonicalByHeight[h]
		if !ok {
			continue
		}
		n := t.all[id]
		t.solidHeight = h
		t.solidID = id
		t.hasSolid = true
		*events = append(*events, newBlockEvent(eventbus.BlockSolid, n))
	}
}

// pruneLocked drops tree/buffered nodes below the recent window. Nodes
// at or above the cutoff that anchor a retained fork branch keep their
// in-window ancestors; deeper reorgs than the window are not detected.
func (t *Tracker) pruneLocked() {
	if !t.hasHead {
		return
	}
	cutoff := t.headHeight - int64(t.cfg.RecentBlocks) + 1
	if cutoff <= 0 {
		return
	}
	changed := false
	for id, n := range t.all {
		if n.height < cutoff {
			delete(t.all, id)
			changed = true
		}
	}
	for id, n := range t.buffered {
		if n.height < cutoff {
			delete(t.buffered, id)
			t.stats.BufferedDropped++
			changed = true
		}
	}
	if changed {
		// Rebuild the parent index from what survived.
		t.bufferedByParent = make(map[tron.BlockID][]tron.BlockID, len(t.buffered))
		for id, n := range t.buffered {
			t.bufferedByParent[n.parent] = append(t.bufferedByParent[n.parent], id)
		}
		t.rebuildCanonicalLocked()
	}
	// Refresh monotonic counters mirror (heights are read live in Stats).
}

// Head returns the canonical head block.
func (t *Tracker) Head() (*core.Block, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.hasHead {
		return nil, false
	}
	if n := t.all[t.headID]; n != nil {
		return n.block, true
	}
	return nil, false
}

// Solid returns the current solid block, if one has been established
// and is still retained. After a reorg the canonical block at the
// solid height (a replacement) is served; solidHeight never regresses.
func (t *Tracker) Solid() (*core.Block, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.hasSolid {
		return nil, false
	}
	id, ok := t.canonicalByHeight[t.solidHeight]
	if !ok {
		return nil, false
	}
	n := t.all[id]
	if n == nil {
		return nil, false
	}
	return n.block, true
}

// BlockByNum returns the retained canonical block at height.
func (t *Tracker) BlockByNum(height int64) (*core.Block, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	id, ok := t.canonicalByHeight[height]
	if !ok {
		return nil, false
	}
	n := t.all[id]
	if n == nil {
		return nil, false
	}
	return n.block, true
}

// BlockByID returns the retained canonical block with the given ID.
// Fork (non-canonical) blocks are not served here; they become
// visible only if their branch wins.
func (t *Tracker) BlockByID(id tron.BlockID) (*core.Block, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := t.all[id]
	if n == nil {
		return nil, false
	}
	if canon, ok := t.canonicalByHeight[n.height]; !ok || canon != id {
		return nil, false
	}
	return n.block, true
}

// Stats returns a consistent snapshot.
func (t *Tracker) Stats() TrackerStats {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.stats
	s.HasHead = t.hasHead
	s.HeadHeight = t.headHeight
	s.HasSolid = t.hasSolid
	s.SolidHeight = t.solidHeight
	s.BufferedBlocks = len(t.buffered)
	s.CanonicalRetained = len(t.canonicalByHeight)
	return s
}

// advancedLocked records that the head moved up.
func (t *Tracker) advancedLocked() {
	t.highestSeen = max(t.highestSeen, t.headHeight)
	t.lastAdvance = time.Now()
}

// headState is what gap repair needs to know about the head.
type headState struct {
	hasHead     bool
	head        int64
	highest     int64 // >= head
	oldest      int64 // oldest retained canonical height
	lastAdvance time.Time
}

func (s headState) behind() bool { return s.hasHead && s.head < s.highest }

func (t *Tracker) headState() headState {
	t.mu.Lock()
	defer t.mu.Unlock()
	oldest, _ := t.minCanonicalHeightLocked()
	return headState{
		hasHead:     t.hasHead,
		head:        t.headHeight,
		highest:     t.highestSeen,
		oldest:      oldest,
		lastAdvance: t.lastAdvance,
	}
}

// isConnected reports whether id is retained in the tree, on any branch.
func (t *Tracker) isConnected(id tron.BlockID) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	_, ok := t.all[id]
	return ok
}

// summary returns up to maxSummary canonical ids, oldest first, from the
// oldest retained block to the head, spaced more densely near the head.
func (t *Tracker) summary() []tron.BlockID {
	t.mu.Lock()
	defer t.mu.Unlock()
	low, ok := t.minCanonicalHeightLocked()
	if !ok {
		return nil
	}
	var out []tron.BlockID
	// Halving the remaining distance each step (as java-tron does) yields
	// about log2(window) ids.
	for h := low; h <= t.headHeight && len(out) < maxSummary-1; h += (t.headHeight - h + 2) / 2 {
		if id, ok := t.canonicalByHeight[h]; ok {
			out = append(out, id)
		}
	}
	if len(out) == 0 || out[len(out)-1] != t.headID {
		out = append(out, t.headID)
	}
	return out
}
