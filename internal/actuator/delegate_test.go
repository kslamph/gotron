package actuator

import (
	"strings"
	"testing"

	"github.com/kslamph/gotron/pb/core"
	pkgcrypto "github.com/kslamph/gotron/pkg/crypto"

	"google.golang.org/protobuf/proto"
)

const day = int64(86_400_000)

// lockEnv has alice with 100 TRX staked for each resource.
type lockEnv struct {
	*testEnv
	now int64
}

func newLockEnv(t *testing.T) *lockEnv {
	t.Helper()
	e := &lockEnv{testEnv: newTestEnv(t, false), now: testTS}
	for _, r := range []core.ResourceCode{core.ResourceCode_BANDWIDTH, core.ResourceCode_ENERGY} {
		e.ok(t, aliceKey, &core.FreezeBalanceV2Contract{OwnerAddress: e.alice.Bytes(), FrozenBalance: 100_000_000, Resource: r})
	}
	return e
}

func (e *lockEnv) at(ms int64) {
	e.now = ms
	e.db.SetBlockTimestamp(ms)
}

func (e *lockEnv) send(key *pkgcrypto.PrivateKey, msg proto.Message) error {
	// The offset keeps repeated identical contracts from colliding.
	e.now++
	_, _, err := e.proc.Process(e.buildAt(key, msg, 0, 0, e.now))
	e.now--
	return err
}

func (e *lockEnv) ok(t *testing.T, key *pkgcrypto.PrivateKey, msg proto.Message) {
	t.Helper()
	if err := e.send(key, msg); err != nil {
		t.Fatal(err)
	}
}

func (e *lockEnv) delegate(res core.ResourceCode, trx int64, lock bool, period int64) error {
	return e.send(aliceKey, &core.DelegateResourceContract{OwnerAddress: e.alice.Bytes(), ReceiverAddress: e.bob.Bytes(),
		Balance: trx * 1_000_000, Resource: res, Lock: lock, LockPeriod: period})
}

func (e *lockEnv) undelegate(res core.ResourceCode, trx int64) error {
	return e.send(aliceKey, &core.UnDelegateResourceContract{OwnerAddress: e.alice.Bytes(), ReceiverAddress: e.bob.Bytes(),
		Balance: trx * 1_000_000, Resource: res})
}

func wantErr(t *testing.T, err error, part string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), part) {
		t.Fatalf("error %v, want %q", err, part)
	}
}

func mustNil(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

const (
	bwRes = core.ResourceCode_BANDWIDTH
	enRes = core.ResourceCode_ENERGY
)

func TestDelegateLockDefaultPeriod(t *testing.T) {
	e := newLockEnv(t)
	// java-tron's initial value, which disables lock_period.
	e.db.SetChainParameter("getMaxDelegateLockPeriod", defaultDelegateLockBlocks)
	wantErr(t, e.undelegate(enRes, 1), "delegated Resource does not exist")
	// Without the parameter gate lock_period is ignored, whatever it is.
	for _, period := range []int64{0, 100, -1} {
		mustNil(t, e.delegate(enRes, 10, true, period))
		_, locked, _ := e.db.DelegationV2Records(toTronAddr(e.alice), toTronAddr(e.bob))
		if locked.ExpireEnergy != testTS+3*day {
			t.Fatalf("period %d: expiry %d", period, locked.ExpireEnergy)
		}
	}
	wantErr(t, e.undelegate(enRes, 1), "insufficient delegateFrozenBalance(Energy), request=1000000, unlock_balance=0")
	e.at(testTS + 3*day)
	wantErr(t, e.undelegate(enRes, 1), "unlock_balance=0")
	e.at(testTS + 3*day + 1)
	mustNil(t, e.undelegate(enRes, 30))
	if got := e.db.ResourceV2(toTronAddr(e.alice), toTronAddr(e.bob), 1); got != 0 {
		t.Fatalf("left %d", got)
	}
}

func TestDelegateLockMixedAndIndependent(t *testing.T) {
	e := newLockEnv(t)
	mustNil(t, e.delegate(bwRes, 5, false, 0))
	mustNil(t, e.delegate(bwRes, 7, true, 0))
	mustNil(t, e.delegate(enRes, 9, false, 0))
	wantErr(t, e.undelegate(bwRes, 6), "insufficient delegatedFrozenBalance(BANDWIDTH), request=6000000, unlock_balance=5000000")
	mustNil(t, e.undelegate(bwRes, 5))
	mustNil(t, e.undelegate(enRes, 9))
	wantErr(t, e.undelegate(bwRes, 1), "unlock_balance=0")

	// Energy locked a day later expires a day later.
	e.at(testTS + day)
	mustNil(t, e.delegate(enRes, 4, true, 0))
	e.at(testTS + 3*day + 1)
	mustNil(t, e.undelegate(bwRes, 7))
	wantErr(t, e.undelegate(enRes, 4), "unlock_balance=0")
	e.at(testTS + 4*day + 1)
	mustNil(t, e.undelegate(enRes, 4))
}

func TestDelegateLockPeriodParameter(t *testing.T) {
	e := newLockEnv(t)
	const max = 864_000 // the default, as on mainnet: 30 days of blocks
	wantErr(t, e.delegate(enRes, 1, true, -1), "cannot exceed 864000")
	wantErr(t, e.delegate(enRes, 1, true, max+1), "cannot exceed 864000")
	mustNil(t, e.delegate(enRes, 1, false, max+1)) // ignored when unlocked
	mustNil(t, e.delegate(enRes, 10, true, 200))   // 600s
	_, locked, _ := e.db.DelegationV2Records(toTronAddr(e.alice), toTronAddr(e.bob))
	if locked.ExpireEnergy != testTS+600_000 {
		t.Fatalf("expiry %d", locked.ExpireEnergy)
	}
	// A new lock may end with the current one but not before it.
	e.at(testTS + 300_000)
	wantErr(t, e.delegate(enRes, 1, true, 99), "lock period for ENERGY this time cannot be less than the remaining time[300000ms]")
	mustNil(t, e.delegate(enRes, 1, true, 100))
	mustNil(t, e.delegate(bwRes, 1, true, 1)) // the other resource is independent
	mustNil(t, e.delegate(enRes, 1, true, 0)) // 0 is three days
	_, locked, _ = e.db.DelegationV2Records(toTronAddr(e.alice), toTronAddr(e.bob))
	if locked.Energy != 12_000_000 || locked.ExpireEnergy != testTS+300_000+3*day || locked.ExpireBandwidth != testTS+303_000 {
		t.Fatalf("locked %+v", locked)
	}
	// An expired lock is unlocked by the next delegation and does not
	// constrain its period.
	e.at(testTS + 10*day)
	mustNil(t, e.delegate(enRes, 1, true, 1))
	unlocked, locked, _ := e.db.DelegationV2Records(toTronAddr(e.alice), toTronAddr(e.bob))
	if unlocked.Energy != 13_000_000 || unlocked.Bandwidth != 1_000_000 || locked.Energy != 1_000_000 || locked.Bandwidth != 0 {
		t.Fatalf("records %+v %+v", unlocked, locked)
	}
}
