package ethjsonrpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

func newFilterID(t *testing.T, h *Handler, method, params string) string {
	t.Helper()
	return resultString(t, callOK(t, h, method, params))
}

func changes[T any](t *testing.T, h *Handler, id string) []T {
	t.Helper()
	return decodeList[T](t, callOK(t, h, "eth_getFilterChanges", `["`+id+`"]`))
}

func decodeList[T any](t *testing.T, raw json.RawMessage) []T {
	t.Helper()
	var out []T
	if err := json.Unmarshal(raw, &out); err != nil || out == nil {
		t.Fatalf("result %s is not an array: %v", raw, err)
	}
	return out
}

func expectNotFound(t *testing.T, h *Handler, method, id string) {
	t.Helper()
	if e := expectError(t, h, method, `["`+id+`"]`, -32000); e.Message != "filter not found" {
		t.Fatalf("%s: message %q", method, e.Message)
	}
}

func blockEvent(typ eventbus.BlockEventType, n byte) eventbus.BlockEvent {
	return eventbus.BlockEvent{Type: typ, Height: int64(n), BlockID: tron.BlockID{31: n}}
}

// seededLog is the log of the block installed by seedBlockTxInfo.
func seededLog(fb *backend.FakeBackend, txID tron.TxID, blockID tron.BlockID) eventbus.ContractLogEvent {
	return backend.NewLogEvent(blockID, 1, txID, 0, fb.Infos[txID].Log[0])
}

func TestBlockFilter(t *testing.T) {
	fb := newFake(t)
	h := NewHandler(fb)
	id := newFilterID(t, h, "eth_newBlockFilter", `[]`)
	if got := changes[string](t, h, id); len(got) != 0 {
		t.Fatalf("before any block: %v", got)
	}
	fb.Bus.PublishBlock(blockEvent(eventbus.BlockNew, 1))
	fb.Bus.PublishBlock(blockEvent(eventbus.BlockSolid, 1))
	fb.Bus.PublishBlock(blockEvent(eventbus.BlockReorg, 2))
	fb.Bus.PublishBlock(blockEvent(eventbus.BlockNew, 2))
	fb.Bus.PublishBlock(blockEvent(eventbus.BlockNew, 2))
	hash := func(n byte) string { return "0x" + tron.BlockID{31: n}.Hex() }
	// The BlockReorg and BlockSolid events add nothing to the BlockNews.
	want := []string{hash(1), hash(2), hash(2)}
	if got := changes[string](t, h, id); !slices.Equal(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
	// Reorged out, then canonical again: reported again, within one poll and
	// across polls.
	for _, n := range []byte{3, 4, 3} {
		fb.Bus.PublishBlock(blockEvent(eventbus.BlockNew, n))
	}
	if got := changes[string](t, h, id); !slices.Equal(got, []string{hash(3), hash(4), hash(3)}) {
		t.Fatalf("re-adopted block: %v", got)
	}
	fb.Bus.PublishBlock(blockEvent(eventbus.BlockNew, 1))
	if got := changes[string](t, h, id); !slices.Equal(got, []string{hash(1)}) {
		t.Fatalf("re-adopted across polls: %v", got)
	}
	expectNotFound(t, h, "eth_getFilterLogs", id)
}

func TestPendingTxFilter(t *testing.T) {
	fb := newFake(t)
	h := NewHandler(fb)
	id := newFilterID(t, h, "eth_newPendingTransactionFilter", `[]`)
	fb.Bus.PublishPendingTx(eventbus.PendingTxEvent{TxID: tron.TxID{1}})
	fb.Bus.PublishPendingTx(eventbus.PendingTxEvent{TxID: tron.TxID{2}})
	want := []string{"0x" + tron.TxID{1}.Hex(), "0x" + tron.TxID{2}.Hex()}
	if got := changes[string](t, h, id); !slices.Equal(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
	if got := changes[string](t, h, id); len(got) != 0 {
		t.Fatalf("second poll: %v", got)
	}
}

func TestLogFilterChanges(t *testing.T) {
	fb := newFake(t)
	_, txID, blockID := seedBlockTxInfo(t, fb)
	h := NewHandler(fb)
	topic := topic1()
	match := fmt.Sprintf(`[{"address":%q,"topics":["0x%x"]}]`, contractEVM.Hex(), topic[:])
	id := newFilterID(t, h, "eth_newFilter", match)
	other := newFilterID(t, h, "eth_newFilter", `[{"address":"`+toEVM.Hex()+`"}]`)
	future := newFilterID(t, h, "eth_newFilter", `[{"fromBlock":"0x2"}]`)
	bounded := newFilterID(t, h, "eth_newFilter", `[{"fromBlock":"0x0","toBlock":"0x0"}]`)
	byHash := newFilterID(t, h, "eth_newFilter", `[{"blockHash":"0x`+blockID.Hex()+`"}]`)

	// Mined between two polls.
	if got := changes[ethLog](t, h, id); len(got) != 0 {
		t.Fatalf("first poll: %v", got)
	}
	ev := seededLog(fb, txID, blockID)
	fb.Bus.PublishLog(ev)
	got := changes[ethLog](t, h, id)
	if len(got) != 1 || got[0].Removed || got[0].BlockHash != "0x"+blockID.Hex() ||
		got[0].BlockTimestamp != hexQuantity(1_700_000_001) {
		t.Fatalf("got %+v", got)
	}
	for _, f := range []string{other, future, bounded} {
		if got := changes[ethLog](t, h, f); len(got) != 0 {
			t.Fatalf("filter %s: %+v", f, got)
		}
	}
	if got := changes[ethLog](t, h, byHash); len(got) != 1 {
		t.Fatalf("blockHash filter: %+v", got)
	}

	// A reorg removes the log, and its block is no longer known.
	gone := ev
	gone.BlockID, gone.Removed = tron.BlockID{31: 9}, true
	fb.Bus.PublishLog(gone)
	got = changes[ethLog](t, h, id)
	if len(got) != 1 || !got[0].Removed || got[0].BlockTimestamp != "0x0" {
		t.Fatalf("removed: %+v", got)
	}

	// A failed rendering keeps the events for the next poll.
	fb.Bus.PublishLog(ev)
	fb.Update(func() { fb.Fail["BlockByID"] = errors.New("boom") })
	expectError(t, h, "eth_getFilterChanges", `["`+id+`"]`, backend.JSONRPCError(errors.New("boom")).Code)
	fb.Bus.PublishLog(gone)
	fb.Update(func() { delete(fb.Fail, "BlockByID") })
	if got = changes[ethLog](t, h, id); len(got) != 1 || got[0].Removed {
		t.Fatalf("retry: %+v", got)
	}
	if got = changes[ethLog](t, h, id); len(got) != 1 || !got[0].Removed {
		t.Fatalf("after retry: %+v", got)
	}

	// A past fromBlock does not replay history.
	past := newFilterID(t, h, "eth_newFilter", `[{"fromBlock":"0x1"}]`)
	if got := changes[ethLog](t, h, past); len(got) != 0 {
		t.Fatalf("replayed: %+v", got)
	}
	expectError(t, h, "eth_newFilter", `[{"fromBlock":"0x2","toBlock":"0x1"}]`, -32602)
}

func TestGetFilterLogs(t *testing.T) {
	fb := newFake(t)
	_, txID, blockID := seedBlockTxInfo(t, fb)
	ev := seededLog(fb, txID, blockID)
	fb.Logs = []eventbus.ContractLogEvent{ev}
	h := NewHandler(fb)
	all := newFilterID(t, h, "eth_newFilter", `[{"fromBlock":"0x0"}]`)
	fromHead := newFilterID(t, h, "eth_newFilter", `[{}]`)
	fb.Bus.PublishLog(ev)

	// Same as eth_getLogs, and it does not consume pending changes.
	want := callOK(t, h, "eth_getLogs", `[{"fromBlock":"0x0"}]`)
	if got := callOK(t, h, "eth_getFilterLogs", `["`+all+`"]`); string(got) != string(want) {
		t.Fatalf("got %s want %s", got, want)
	}
	if got := changes[ethLog](t, h, all); len(got) != 1 {
		t.Fatalf("changes after getFilterLogs: %+v", got)
	}

	// Without a fromBlock, history starts at the creation head.
	fb.Update(func() {
		fb.Blocks = append(fb.Blocks, &core.Block{BlockHeader: &core.BlockHeader{RawData: &core.BlockHeaderRaw{Number: 2}}})
	})
	if got := decodeList[ethLog](t, callOK(t, h, "eth_getFilterLogs", `["`+fromHead+`"]`)); len(got) != 1 {
		t.Fatalf("from creation head: %+v", got)
	}
}

// noLogs is a backend without log subscriptions (follower).
type noLogs struct{ backend.Backend }

func (noLogs) SubscribeLogs(context.Context, eventbus.LogFilter) (*eventbus.LogSubscription, error) {
	return nil, backend.ErrAdminDisabled // any domain error must pass through
}

func TestNewFilterUnsupported(t *testing.T) {
	h := NewHandler(noLogs{newFake(t)})
	want := backend.JSONRPCError(backend.ErrAdminDisabled)
	got := expectError(t, h, "eth_newFilter", `[{}]`, want.Code)
	if got.Message != want.Message || len(h.filters.m) != 0 {
		t.Fatalf("got %+v, %d filters", got, len(h.filters.m))
	}
}

func TestFilterSlowConsumer(t *testing.T) {
	fb := newFake(t)
	h := NewHandler(fb)
	blocks := newFilterID(t, h, "eth_newBlockFilter", `[]`)
	txs := newFilterID(t, h, "eth_newPendingTransactionFilter", `[]`)
	logs := newFilterID(t, h, "eth_newFilter", `[{}]`)
	for range pendingFilterBuffer + 1 {
		fb.Bus.PublishBlock(blockEvent(eventbus.BlockNew, 1))
		fb.Bus.PublishPendingTx(eventbus.PendingTxEvent{TxID: tron.TxID{1}})
		fb.Bus.PublishLog(eventbus.ContractLogEvent{Height: 1})
	}
	for _, id := range []string{blocks, txs, logs} {
		e := expectError(t, h, "eth_getFilterChanges", `["`+id+`"]`, -32000)
		if !strings.Contains(e.Message, "slow") {
			t.Fatalf("message %q", e.Message)
		}
		expectNotFound(t, h, "eth_getFilterChanges", id)
	}
}

func TestFilterExpiryAndCap(t *testing.T) {
	fb := newFake(t)
	h := NewHandler(fb)
	now := time.Unix(1000, 0)
	h.filters.now = func() time.Time { return now }

	polled := newFilterID(t, h, "eth_newBlockFilter", `[]`)
	idle := newFilterID(t, h, "eth_newBlockFilter", `[]`)
	idleSub := h.filters.m[idle].sub
	for range maxFilters - 2 {
		newFilterID(t, h, "eth_newBlockFilter", `[]`)
	}
	e := expectError(t, h, "eth_newBlockFilter", `[]`, -32000)
	if !strings.Contains(e.Message, "exceed max filters") {
		t.Fatalf("message %q", e.Message)
	}

	now = now.Add(filterIdleTimeout - time.Second)
	changes[string](t, h, polled) // renews
	now = now.Add(time.Second)
	newFilterID(t, h, "eth_newBlockFilter", `[]`) // expired filters free slots
	expectNotFound(t, h, "eth_getFilterChanges", idle)
	select {
	case <-idleSub.Done():
	default:
		t.Fatal("expired subscription not closed")
	}
	changes[string](t, h, polled)
	now = now.Add(filterIdleTimeout)
	expectNotFound(t, h, "eth_getFilterChanges", polled)
}

// fakeTimers records the sweep timers a registry arms, to fire them by hand.
type fakeTimers struct{ armed []*fakeTimer }

type fakeTimer struct {
	d       time.Duration
	fire    func()
	stopped bool
}

func (t *fakeTimer) Stop() bool { t.stopped = true; return true }

func (ts *fakeTimers) after(d time.Duration, fn func()) stopper {
	t := &fakeTimer{d: d, fire: fn}
	ts.armed = append(ts.armed, t)
	return t
}

func TestFilterExpiryTimer(t *testing.T) {
	fb := newFake(t)
	h := NewHandler(fb)
	now := time.Unix(1000, 0)
	timers := &fakeTimers{}
	h.filters.now = func() time.Time { return now }
	h.filters.after = timers.after
	wantTimer := func(n int, d time.Duration) *fakeTimer {
		t.Helper()
		if len(timers.armed) != n || timers.armed[n-1].d != d || timers.armed[n-1].stopped {
			t.Fatalf("armed %d timers, last %+v; want %d, %s", len(timers.armed), timers.armed[len(timers.armed)-1], n, d)
		}
		return timers.armed[n-1]
	}

	first := newFilterID(t, h, "eth_newBlockFilter", `[]`)
	firstSub := h.filters.m[first].sub
	now = now.Add(time.Minute)
	second := newFilterID(t, h, "eth_newBlockFilter", `[]`)
	secondSub := h.filters.m[second].sub
	timer := wantTimer(1, filterIdleTimeout) // one timer for all filters

	// The timer alone releases an expired filter and re-arms for the next.
	now = now.Add(filterIdleTimeout - time.Minute)
	timer.fire()
	<-firstSub.Done()
	if _, ok := h.filters.m[first]; ok {
		t.Fatal("expired filter still installed")
	}
	timer = wantTimer(2, time.Minute)
	now = now.Add(time.Minute)
	timer.fire()
	<-secondSub.Done()
	if len(h.filters.m) != 0 || h.filters.timer != nil || len(timers.armed) != 2 {
		t.Fatalf("idle registry: %d filters, %d timers armed", len(h.filters.m), len(timers.armed))
	}

	// Uninstalling the last filter stops the timer; a stale firing is inert.
	id := newFilterID(t, h, "eth_newBlockFilter", `[]`)
	stale := wantTimer(3, filterIdleTimeout)
	callOK(t, h, "eth_uninstallFilter", `["`+id+`"]`)
	if !stale.stopped || h.filters.timer != nil {
		t.Fatal("timer not stopped on uninstall")
	}
	newFilterID(t, h, "eth_newBlockFilter", `[]`)
	last := wantTimer(4, filterIdleTimeout)
	stale.fire()
	wantTimer(4, filterIdleTimeout)

	h.Close()
	if !last.stopped || h.filters.timer != nil {
		t.Fatal("timer not stopped by Close")
	}
	last.fire()
	if len(timers.armed) != 4 {
		t.Fatal("re-armed after Close")
	}
}

// The default timer is a real one and is stopped by Close.
func TestFilterRealTimer(t *testing.T) {
	h := NewHandler(newFake(t))
	newFilterID(t, h, "eth_newBlockFilter", `[]`)
	timer, ok := h.filters.timer.(*time.Timer)
	if !ok {
		t.Fatalf("timer is %T", h.filters.timer)
	}
	h.Close()
	if timer.Stop() {
		t.Fatal("timer still pending after Close")
	}
}

func TestFilterUninstallAndClose(t *testing.T) {
	fb := newFake(t)
	h := NewHandler(fb)
	id := newFilterID(t, h, "eth_newBlockFilter", `[]`)
	sub := h.filters.m[id].sub
	for i, want := range []string{"true", "false"} {
		if got := callOK(t, h, "eth_uninstallFilter", `["`+id+`"]`); string(got) != want {
			t.Fatalf("uninstall %d: %s", i, got)
		}
	}
	<-sub.Done()
	expectNotFound(t, h, "eth_getFilterChanges", id)
	expectNotFound(t, h, "eth_getFilterLogs", "0x123")

	id = newFilterID(t, h, "eth_newBlockFilter", `[]`)
	sub = h.filters.m[id].sub
	h.Close()
	h.Close()
	<-sub.Done()
	expectNotFound(t, h, "eth_getFilterChanges", id)
	expectError(t, h, "eth_newBlockFilter", `[]`, -32000)
}

func TestFilterOutlivesRequestContext(t *testing.T) {
	fb := newFake(t)
	h := NewHandler(fb)
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest("POST", "/", strings.NewReader(
		`{"jsonrpc":"2.0","id":1,"method":"eth_newBlockFilter"}`)).WithContext(ctx)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	cancel()
	var resp rpcResp
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	fb.Bus.PublishBlock(blockEvent(eventbus.BlockNew, 1))
	if got := changes[string](t, h, resultString(t, resp.Result)); len(got) != 1 {
		t.Fatalf("got %v", got)
	}
}

func TestFilterConcurrency(t *testing.T) {
	fb := newFake(t)
	h := NewHandler(fb)
	id := newFilterID(t, h, "eth_newBlockFilter", `[]`)
	const total = 200 // below the subscription buffer

	var mu sync.Mutex
	seen := map[string]int{}
	poll := func() {
		var resp rpcResp
		_, body := doBody(t, h, `{"jsonrpc":"2.0","id":1,"method":"eth_getFilterChanges","params":["`+id+`"]}`)
		var got []string
		if json.Unmarshal(body, &resp) != nil || json.Unmarshal(resp.Result, &got) != nil {
			t.Errorf("poll: %s", body)
		}
		mu.Lock()
		defer mu.Unlock()
		for _, s := range got {
			seen[s]++
		}
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range total {
			fb.Bus.PublishBlock(blockEvent(eventbus.BlockNew, byte(i)))
		}
	}()
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 25 {
				poll()
				_, body := doBody(t, h, `{"jsonrpc":"2.0","id":1,"method":"eth_newPendingTransactionFilter"}`)
				var resp rpcResp
				var other string
				if json.Unmarshal(body, &resp) != nil || json.Unmarshal(resp.Result, &other) != nil {
					t.Errorf("new: %s", body)
				}
				doBody(t, h, `{"jsonrpc":"2.0","id":1,"method":"eth_uninstallFilter","params":["`+other+`"]}`)
			}
		}()
	}
	wg.Wait()
	poll()
	if len(seen) != total {
		t.Fatalf("saw %d blocks, want %d", len(seen), total)
	}
	for s, n := range seen {
		if n != 1 {
			t.Fatalf("%s delivered %d times", s, n)
		}
	}
}

func TestLogFilterInterrupted(t *testing.T) {
	fb := newFake(t)
	h := NewHandler(fb)
	id := newFilterID(t, h, "eth_newFilter", `[{}]`)
	fb.Bus.FailLogs(fmt.Errorf("%w: no receipts for block 7", eventbus.ErrLogsInterrupted))
	e := expectError(t, h, "eth_getFilterChanges", `["`+id+`"]`, -32000)
	if !strings.Contains(e.Message, "block 7") {
		t.Fatalf("message %q", e.Message)
	}
	expectNotFound(t, h, "eth_getFilterChanges", id)
}
