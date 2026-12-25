package engine

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/internal/follower"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

var genesisBlock = &core.Block{BlockHeader: &core.BlockHeader{RawData: &core.BlockHeaderRaw{Timestamp: 1}}}

// logUpstream is a fake java-tron Wallet service.
type logUpstream struct {
	mu     sync.Mutex
	blocks map[int64]*core.Block
	infos  map[int64][]*core.TransactionInfo
	calls  map[int64]int // receipt requests by height
	head   int64
	// script, if set, answers receipt requests; ok false falls through.
	script func(ctx context.Context, num int64, call int) (infos []*core.TransactionInfo, ok bool, err error)
}

func (u *logUpstream) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, errors.New("no streams")
}

func (u *logUpstream) Invoke(ctx context.Context, method string, args, reply any, _ ...grpc.CallOption) error {
	var out proto.Message
	u.mu.Lock()
	switch method {
	case api.Wallet_GetNowBlock_FullMethodName:
		out = u.blocks[u.head]
	case api.Wallet_GetBlockByNum_FullMethodName:
		if num := args.(*api.NumberMessage).Num; num == 0 {
			out = genesisBlock
		} else if b := u.blocks[num]; b != nil {
			out = b
		} else {
			out = &core.Block{}
		}
	case api.Wallet_GetTransactionInfoByBlockNum_FullMethodName:
		num := args.(*api.NumberMessage).Num
		u.calls[num]++
		call, script := u.calls[num], u.script
		list := &api.TransactionInfoList{TransactionInfo: u.infos[num]}
		if script != nil {
			u.mu.Unlock()
			infos, ok, err := script(ctx, num, call)
			if err != nil {
				return err
			}
			if ok {
				list.TransactionInfo = infos
			}
			u.mu.Lock()
		}
		out = list
	default:
		u.mu.Unlock()
		return fmt.Errorf("unexpected %s", method)
	}
	proto.Merge(reply.(proto.Message), out)
	u.mu.Unlock()
	return nil
}

func (u *logUpstream) requests() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	n := 0
	for _, c := range u.calls {
		n += c
	}
	return n
}

type logFixture struct {
	t    *testing.T
	bus  *eventbus.Bus
	up   *logUpstream
	node *FallbackBackend
}

func newLogFixture(t *testing.T) *logFixture {
	t.Helper()
	return newLogFixtureBus(t, eventbus.Config{})
}

func newLogFixtureBus(t *testing.T, cfg eventbus.Config) *logFixture {
	t.Helper()
	bus := eventbus.New(cfg)
	up := &logUpstream{blocks: map[int64]*core.Block{}, infos: map[int64][]*core.TransactionInfo{}, calls: map[int64]int{}}
	genesis, err := follower.ComputeBlockID(genesisBlock)
	if err != nil {
		t.Fatal(err)
	}
	node := WithUpstreams(NewFollower(follower.NewEngine(follower.Config{}, bus, nil), genesis), Upstreams{Full: up})
	node.logs.resolveTimeout = 2 * time.Second
	node.logs.minBackoff, node.logs.maxBackoff = time.Millisecond, 5*time.Millisecond
	t.Cleanup(func() { node.Close(); bus.Close() })
	return &logFixture{t, bus, up, node}
}

type testBlock struct {
	num   int64
	id    tron.BlockID
	block *core.Block
	infos []*core.TransactionInfo
}

// makeBlock builds a block of txs contract calls, the i-th emitting i%3+1
// logs. fork tells apart blocks, and their transactions, at one height.
func makeBlock(num int64, fork, txs int) testBlock {
	b := testBlock{num: num, block: &core.Block{BlockHeader: &core.BlockHeader{RawData: &core.BlockHeaderRaw{
		Number: num, Timestamp: 1000*num + int64(fork),
	}}}}
	for i := range txs {
		tx := &core.Transaction{RawData: &core.TransactionRaw{
			Timestamp: num*1000 + int64(fork*100+i),
			Contract:  []*core.Transaction_Contract{{Type: core.Transaction_Contract_TriggerSmartContract}},
		}}
		id, err := follower.TxIDOf(tx)
		if err != nil {
			panic(err)
		}
		info := &core.TransactionInfo{Id: id[:], BlockNumber: num, BlockTimeStamp: 1000*num + int64(fork)}
		for k := range i%3 + 1 {
			info.Log = append(info.Log, &core.TransactionInfo_Log{Address: make([]byte, 20), Data: []byte{byte(num), byte(fork), byte(i), byte(k)}})
		}
		b.block.Transactions = append(b.block.Transactions, tx)
		b.infos = append(b.infos, info)
	}
	id, err := follower.ComputeBlockID(b.block)
	if err != nil {
		panic(err)
	}
	b.id = id
	return b
}

// serve makes b the upstream's block at its height.
func (f *logFixture) serve(blocks ...testBlock) {
	f.up.mu.Lock()
	defer f.up.mu.Unlock()
	for _, b := range blocks {
		f.up.blocks[b.num], f.up.infos[b.num] = b.block, b.infos
		f.up.head = b.num
	}
}

func (f *logFixture) publish(blocks ...testBlock) {
	for _, b := range blocks {
		f.bus.PublishBlock(eventbus.BlockEvent{Type: eventbus.BlockNew, Height: b.num, BlockID: b.id, Block: b.block})
	}
}

// reorg announces the replacement of removed (ascending) by added.
func (f *logFixture) reorg(removed, added []testBlock) {
	ev := eventbus.BlockEvent{Type: eventbus.BlockReorg, Height: added[0].num, BlockID: added[0].id, Block: added[0].block}
	for _, b := range removed {
		ev.RemovedBlocks = append(ev.RemovedBlocks, b.block)
	}
	f.bus.PublishBlock(ev)
	f.publish(added...)
}

func (f *logFixture) subscribe(start int64) *eventbus.LogSubscription {
	f.t.Helper()
	sub, err := f.node.SubscribeLogs(context.Background(), eventbus.LogFilter{StartBlock: start})
	if err != nil {
		f.t.Fatal(err)
	}
	return sub
}

func take(t *testing.T, sub *eventbus.LogSubscription, n int) []eventbus.ContractLogEvent {
	t.Helper()
	var out []eventbus.ContractLogEvent
	timeout := time.After(5 * time.Second)
	for len(out) < n {
		select {
		case ev, ok := <-sub.C():
			if !ok {
				t.Fatalf("subscription ended after %d of %d logs: %v", len(out), n, sub.Err())
			}
			out = append(out, ev)
		case <-timeout:
			t.Fatalf("got %d of %d logs", len(out), n)
		}
	}
	return out
}

func silent(t *testing.T, sub *eventbus.LogSubscription) {
	t.Helper()
	select {
	case ev := <-sub.C():
		t.Fatalf("unexpected %+v (err %v)", ev, sub.Err())
	case <-time.After(50 * time.Millisecond):
	}
}

func ended(t *testing.T, sub *eventbus.LogSubscription, want error) {
	t.Helper()
	select {
	case <-sub.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("subscription still open")
	}
	if !errors.Is(sub.Err(), want) {
		t.Fatalf("err %v, want %v", sub.Err(), want)
	}
}

func logsOf(blocks ...testBlock) []eventbus.ContractLogEvent {
	var out []eventbus.ContractLogEvent
	for _, b := range blocks {
		out = append(out, backend.BlockLogs(b.id, b.num, b.infos)...)
	}
	return out
}

func removedOf(blocks ...testBlock) []eventbus.ContractLogEvent {
	out := logsOf(blocks...)
	slices.Reverse(out)
	for i := range out {
		out[i].Removed = true
	}
	return out
}

func equalLogs(t *testing.T, got, want []eventbus.ContractLogEvent) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got  %+v\nwant %+v", got, want)
	}
}

func eventually(t *testing.T, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !ok(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("condition not met")
		}
	}
}

func TestLogStreamMatchesGetLogs(t *testing.T) {
	f := newLogFixture(t)
	chain := []testBlock{makeBlock(1, 0, 3), makeBlock(2, 0, 0), makeBlock(3, 0, 5), makeBlock(4, 0, 1)}
	f.serve(chain...)
	// Block 1 answers last, yet is published first.
	f.up.script = func(_ context.Context, num int64, _ int) ([]*core.TransactionInfo, bool, error) {
		if num == 1 {
			time.Sleep(30 * time.Millisecond)
		}
		return nil, false, nil
	}
	sub := f.subscribe(0)
	f.publish(chain...)
	want, err := f.node.GetLogs(context.Background(), backend.LogQuery{FromBlock: 1, ToBlock: 4})
	if err != nil || len(want) == 0 {
		t.Fatalf("GetLogs: %d logs, %v", len(want), err)
	}
	equalLogs(t, take(t, sub, len(want)), want)
	silent(t, sub)
}

func TestLogStreamDemandAndSkip(t *testing.T) {
	f := newLogFixture(t)
	old := makeBlock(1, 0, 1)
	f.serve(old)
	f.publish(old)
	time.Sleep(30 * time.Millisecond)
	if n := f.up.requests(); n != 0 {
		t.Fatalf("%d requests without subscribers", n)
	}
	sub := f.subscribe(0)
	transfer := makeBlock(2, 0, 1)
	transfer.block.Transactions[0].RawData.Contract[0].Type = core.Transaction_Contract_TransferContract
	call := makeBlock(3, 0, 1)
	f.serve(call)
	f.publish(transfer, call)
	equalLogs(t, take(t, sub, 1), logsOf(call))
	if n := f.up.requests(); n != 1 {
		t.Fatalf("%d requests, want 1", n)
	}
	// The session outlives its subscribers, so replay stays gapless.
	sub.Close()
	next := makeBlock(4, 0, 1)
	f.serve(next)
	f.publish(next)
	eventually(t, func() bool { return f.up.requests() == 2 })
	eventually(t, func() bool {
		s := f.subscribe(1)
		defer s.Close()
		return len(s.C()) == 2
	})
}

func TestLogStreamRetriesUntilReceiptsMatch(t *testing.T) {
	f := newLogFixture(t)
	b, other := makeBlock(1, 0, 2), makeBlock(1, 1, 2)
	// Same transactions as b, from a competing block.
	twin := []*core.TransactionInfo{proto.Clone(b.infos[0]).(*core.TransactionInfo), proto.Clone(b.infos[1]).(*core.TransactionInfo)}
	twin[0].BlockTimeStamp++
	f.serve(b)
	f.up.script = func(_ context.Context, _ int64, call int) ([]*core.TransactionInfo, bool, error) {
		switch call {
		case 1:
			return nil, true, nil // not processed yet
		case 2:
			return b.infos[:1], true, nil
		case 3:
			return other.infos, true, nil
		case 4:
			return twin, true, nil
		case 5:
			return nil, false, errors.New("down")
		}
		return nil, false, nil
	}
	sub := f.subscribe(0)
	f.publish(b)
	equalLogs(t, take(t, sub, len(logsOf(b))), logsOf(b))
	if n := f.up.requests(); n != 6 {
		t.Fatalf("%d requests, want 6", n)
	}
}

func TestLogStreamUnresolvableBlock(t *testing.T) {
	f := newLogFixture(t)
	f.node.logs.resolveTimeout = 50 * time.Millisecond
	first, bad, later := makeBlock(1, 0, 1), makeBlock(2, 0, 1), makeBlock(3, 0, 1)
	f.serve(first, later)
	sub := f.subscribe(0)
	f.publish(first, bad, later)
	equalLogs(t, take(t, sub, 1), logsOf(first))
	ended(t, sub, eventbus.ErrLogsInterrupted)
	if errors.Is(sub.Err(), context.DeadlineExceeded) {
		t.Fatal("must not look like a clean end")
	}
	if ev, ok := <-sub.C(); ok {
		t.Fatalf("block after the gap: %+v", ev)
	}

	again := f.subscribe(0)
	silent(t, again)
	next := makeBlock(4, 0, 1)
	f.serve(next)
	f.publish(next)
	equalLogs(t, take(t, again, 1), logsOf(next))
	replay := f.subscribe(1)
	equalLogs(t, take(t, replay, 1), logsOf(next))
}

func TestLogStreamReorg(t *testing.T) {
	f := newLogFixture(t)
	a1, a2, a3 := makeBlock(1, 0, 1), makeBlock(2, 0, 2), makeBlock(3, 0, 2)
	b2, b3, b4 := makeBlock(2, 1, 1), makeBlock(3, 1, 2), makeBlock(4, 1, 1)
	f.serve(a1, a2, a3)
	sub := f.subscribe(0)
	f.publish(a1, a2, a3)
	equalLogs(t, take(t, sub, len(logsOf(a1, a2, a3))), logsOf(a1, a2, a3))
	f.serve(b2, b3, b4)
	f.reorg([]testBlock{a2, a3}, []testBlock{b2, b3, b4})
	want := append(removedOf(a2, a3), logsOf(b2, b3, b4)...)
	equalLogs(t, take(t, sub, len(want)), want)
	silent(t, sub)
	replay := f.subscribe(1)
	equalLogs(t, take(t, replay, len(logsOf(a1, b2, b3, b4))), logsOf(a1, b2, b3, b4))
	silent(t, replay)
}

func TestLogStreamReorgDuringFetch(t *testing.T) {
	f := newLogFixture(t)
	a1, a2, b2 := makeBlock(1, 0, 1), makeBlock(2, 0, 1), makeBlock(2, 1, 1)
	f.serve(a1, a2)
	entered, cancelled := make(chan struct{}), make(chan struct{})
	f.up.script = func(ctx context.Context, num int64, call int) ([]*core.TransactionInfo, bool, error) {
		if num == 2 && call == 1 {
			close(entered)
			<-ctx.Done()
			close(cancelled)
			return nil, false, ctx.Err()
		}
		return nil, false, nil
	}
	sub := f.subscribe(0)
	f.publish(a1, a2)
	equalLogs(t, take(t, sub, 1), logsOf(a1))
	<-entered
	f.serve(b2)
	f.reorg([]testBlock{a2}, []testBlock{b2})
	equalLogs(t, take(t, sub, 1), logsOf(b2))
	<-cancelled
	silent(t, sub)
}

func TestLogStreamReorgBeyondWindow(t *testing.T) {
	f := newLogFixture(t)
	f.node.logs.retain = 2
	chain := []testBlock{makeBlock(1, 0, 1), makeBlock(2, 0, 1), makeBlock(3, 0, 1)}
	f.serve(chain...)
	sub := f.subscribe(0)
	f.publish(chain...)
	take(t, sub, 3)
	f.reorg(chain, []testBlock{makeBlock(1, 1, 1)})
	ended(t, sub, eventbus.ErrLogsInterrupted)
}

func TestLogStreamBacklogAndGap(t *testing.T) {
	f := newLogFixture(t)
	f.node.logs.maxQueued = 2
	f.up.script = func(ctx context.Context, _ int64, _ int) ([]*core.TransactionInfo, bool, error) {
		<-ctx.Done()
		return nil, false, ctx.Err()
	}
	sub := f.subscribe(0)
	f.publish(makeBlock(1, 0, 1), makeBlock(2, 0, 1), makeBlock(3, 0, 1))
	ended(t, sub, eventbus.ErrLogsInterrupted)
	sub = f.subscribe(0)
	f.publish(makeBlock(5, 0, 1), makeBlock(7, 0, 1))
	ended(t, sub, eventbus.ErrLogsInterrupted)
}

func TestLogStreamStartBlockBeforeSession(t *testing.T) {
	f := newLogFixture(t)
	a1, a2, a3 := makeBlock(1, 0, 1), makeBlock(2, 0, 1), makeBlock(3, 0, 1)
	b3 := makeBlock(3, 1, 1)
	f.serve(a1, a2, b3)
	f.publish(a1, a2, a3)
	f.reorg([]testBlock{a3}, []testBlock{b3})
	sub := f.subscribe(2)
	equalLogs(t, take(t, sub, 2), logsOf(a2, b3))
	silent(t, sub)
	if n := f.up.requests(); n != 2 {
		t.Fatalf("%d requests: only heights from StartBlock, never orphans", n)
	}
}

func TestLogStreamSubscriptionBeforeWiring(t *testing.T) {
	f := newLogFixture(t)
	// pkg/gotron subscribes on the bus, possibly before the backend exists.
	f.bus.SetLogSubscribeHook(nil)
	sub, err := f.bus.SubscribeLogs(context.Background(), eventbus.LogFilter{})
	if err != nil {
		t.Fatal(err)
	}
	f.bus.SetLogSubscribeHook(f.node.logs.demand)
	b := makeBlock(1, 0, 1)
	f.serve(b)
	f.publish(b)
	equalLogs(t, take(t, sub, 1), logsOf(b))
}

func TestLogStreamClose(t *testing.T) {
	before := runtime.NumGoroutine()
	f := newLogFixture(t)
	entered := make(chan struct{})
	f.up.script = func(ctx context.Context, _ int64, _ int) ([]*core.TransactionInfo, bool, error) {
		close(entered)
		<-ctx.Done()
		return nil, false, ctx.Err()
	}
	sub := f.subscribe(0)
	f.publish(makeBlock(1, 0, 1))
	<-entered
	start := time.Now()
	f.node.Close()
	f.node.Close()
	if d := time.Since(start); d > time.Second {
		t.Fatalf("Close took %v", d)
	}
	ended(t, sub, eventbus.ErrBusClosed)
	if _, err := f.node.SubscribeLogs(context.Background(), eventbus.LogFilter{}); !errors.Is(err, eventbus.ErrBusClosed) {
		t.Fatalf("subscribe after Close: %v", err)
	}
	eventually(t, func() bool { return runtime.NumGoroutine() <= before })
}

func TestLogStreamNeedsUpstream(t *testing.T) {
	bus := eventbus.New(eventbus.Config{})
	defer bus.Close()
	node := WithUpstreams(NewFollower(follower.NewEngine(follower.Config{}, bus, nil), tron.BlockID{}), Upstreams{})
	defer node.Close()
	if _, err := node.SubscribeLogs(context.Background(), eventbus.LogFilter{}); !errors.Is(err, backend.ErrUnsupportedInFollowerMode) {
		t.Fatalf("err %v", err)
	}
}

// The block ring may be configured larger than the default block buffer.
func TestLogStreamLargeBlockRing(t *testing.T) {
	f := newLogFixtureBus(t, eventbus.Config{RecentBlocksCap: 1500})
	for num := range int64(1500) {
		f.publish(makeBlock(num+1, 0, 0))
	}
	b := makeBlock(1501, 0, 2)
	f.serve(b)
	sub := f.subscribe(1501)
	f.publish(b)
	want := logsOf(b)
	equalLogs(t, take(t, sub, len(want)), want)
}
