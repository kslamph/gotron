package follower

import (
	"context"
	"testing"
	"time"

	"github.com/kslamph/gotron/internal/eventbus"
)

// A head on a dead branch of at least RecentBlocks, while the real chain keeps
// arriving, must either reorg or show up as lag or a stall (the
// tracker does log each refused fork tip).
func TestDeadBranchFreezesHeadWithZeroLag(t *testing.T) {
	t.Skip("known defect, not fixed: remove this line to reproduce")
	ws := defaultWitnesses(4)
	cb := newChain(t, ws, testAnchor)
	const common, dead, total = 5, 12, 40
	canon := buildChain(t, cb, ws, total)
	orphaned := forkFrom(t, cb, canon[common-1], ws, dead)
	src := newFakeSource(canon)
	cfg := repairConfig(src)
	cfg.RecentBlocks = 8
	eng := NewEngine(cfg, eventbus.New(eventbus.Config{}), nil)
	if err := eng.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(eng.Stop)

	feed(t, eng, canon[:common]...)
	// Both branches grow together; ties keep the dead one as head.
	for i, b := range orphaned {
		feed(t, eng, b, canon[common+i])
	}
	feed(t, eng, canon[common+dead:]...) // the dead branch has stopped
	time.Sleep(500 * time.Millisecond)   // many repair graces

	s := eng.Stats()
	if s.HeadHeight != testAnchor+total-1 && s.HeadLag == 0 && !s.Stalled {
		t.Fatalf("head frozen at %d, chain at %d, yet HeadLag=0 Stalled=false; source calls=%d reorgs=%d",
			s.HeadHeight, testAnchor+total-1, src.callCount(), s.Reorgs)
	}
}
