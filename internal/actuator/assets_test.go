package actuator

import (
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/kslamph/gotron/pb/core"
	pkgcrypto "github.com/kslamph/gotron/pkg/crypto"

	"google.golang.org/protobuf/proto"
)

const (
	saleStart = testTS + 1_000
	saleEnd   = testTS + 10_000
	goldID    = 1_000_001
)

// at processes msg in a block with timestamp ts.
func (e *testEnv) at(ts int64, k *pkgcrypto.PrivateKey, msg proto.Message) error {
	e.db.SetBlockTimestamp(ts)
	_, _, err := e.proc.Process(e.buildAt(k, msg, 0, 0, ts))
	return err
}

func (e *testEnv) must(t *testing.T, ts int64, k *pkgcrypto.PrivateKey, msg proto.Message) {
	t.Helper()
	if err := e.at(ts, k, msg); err != nil {
		t.Fatal(err)
	}
}

func (e *testEnv) goldIssue() *core.AssetIssueContract {
	return &core.AssetIssueContract{
		OwnerAddress: e.alice.Bytes(), Name: []byte("Gold"), Abbr: []byte("G"),
		TotalSupply: 1000, TrxNum: 7, Num: 3, StartTime: saleStart, EndTime: saleEnd, Url: []byte("u"),
		FrozenSupply: []*core.AssetIssueContract_FrozenSupply{
			{FrozenAmount: 100, FrozenDays: 1}, {FrozenAmount: 200, FrozenDays: 2},
		},
	}
}

func TestAssetIssueWithholdsFrozenSupply(t *testing.T) {
	e := newTestEnv(t, false)
	a := toTronAddr(e.alice)
	for _, c := range []struct {
		edit func(*core.AssetIssueContract)
		want string
	}{
		{func(m *core.AssetIssueContract) { m.TrxNum = 0 }, "trx_num"},
		{func(m *core.AssetIssueContract) { m.Num = 0 }, "num 0"},
		{func(m *core.AssetIssueContract) { m.FrozenSupply[0].FrozenAmount = 0 }, "greater than 0"},
		{func(m *core.AssetIssueContract) { m.FrozenSupply[1].FrozenAmount = 901 }, "cannot exceed"},
		{func(m *core.AssetIssueContract) { m.FrozenSupply[0].FrozenDays = 0 }, "duration"},
		{func(m *core.AssetIssueContract) { m.FrozenSupply[0].FrozenDays = 3653 }, "duration"},
		{func(m *core.AssetIssueContract) { m.StartTime = math.MaxInt64 - 1 }, "overflow"},
		{func(m *core.AssetIssueContract) {
			m.FrozenSupply = make([]*core.AssetIssueContract_FrozenSupply, 11)
		}, "too long"},
	} {
		m := e.goldIssue()
		c.edit(m)
		wantErr(t, e.at(testTS, aliceKey, m), c.want)
	}
	e.must(t, testTS, aliceKey, e.goldIssue())
	if got := e.db.GetTokenBalance(a, goldID); got != 700 {
		t.Fatalf("issuer balance %d, want 700", got)
	}
	// The bandwidth charge rewrites the account; the tranches survive it.
	acc := e.db.ExportAccountProto(a)
	if f := acc.FrozenSupply; len(f) != 2 || f[0].ExpireTime != saleStart+day || f[1].ExpireTime != saleStart+2*day {
		t.Fatalf("frozen supply %v", f)
	}
	wantErr(t, e.at(testTS, aliceKey, e.goldIssue()), "only issue one asset")
}

func TestParticipateAssetIssue(t *testing.T) {
	e := newTestEnv(t, false)
	e.must(t, testTS, aliceKey, e.goldIssue())
	a, b := toTronAddr(e.alice), toTronAddr(e.bob)
	msg := func(amount int64) *core.ParticipateAssetIssueContract {
		return &core.ParticipateAssetIssueContract{
			OwnerAddress: e.bob.Bytes(), ToAddress: e.alice.Bytes(), AssetName: []byte("1000001"), Amount: amount,
		}
	}
	wantErr(t, e.at(saleStart-1, bobKey, msg(10)), "valid period")
	wantErr(t, e.at(saleEnd, bobKey, msg(10)), "valid period")

	before := e.bal(e.alice)
	e.must(t, saleStart, bobKey, msg(10)) // floor(10*3/7) = 4
	if e.db.GetTokenBalance(b, goldID) != 4 || e.db.GetTokenBalance(a, goldID) != 696 || e.bal(e.alice) != before+10 {
		t.Fatalf("tokens %d/%d trx %d", e.db.GetTokenBalance(b, goldID), e.db.GetTokenBalance(a, goldID), e.bal(e.alice)-before)
	}
	e.must(t, saleEnd-1, bobKey, msg(3)) // floor(9/7) = 1
	if got := e.db.GetTokenBalance(b, goldID); got != 5 {
		t.Fatalf("tokens %d", got)
	}

	wantErr(t, e.at(saleStart, bobKey, msg(0)), "<= 0")
	wantErr(t, e.at(saleStart, bobKey, msg(2)), "can not process") // floor(6/7) = 0
	wantErr(t, e.at(saleStart, bobKey, msg(1_000_000_000_000)), "insufficient balance")
	wantErr(t, e.at(saleStart, bobKey, msg(10_000)), "asset balance") // more than the issuer holds
	for _, id := range []string{"1000009", "01000001", "Gold"} {
		m := msg(10)
		m.AssetName = []byte(id)
		wantErr(t, e.at(saleStart, bobKey, m), "asset not found")
	}
	m := msg(10)
	m.ToAddress = e.carol.Bytes()
	wantErr(t, e.at(saleStart, bobKey, m), "not issued by")
	m = msg(10)
	m.ToAddress = e.bob.Bytes()
	wantErr(t, e.at(saleStart, bobKey, m), "yourself")

	// amount*num overflows int64.
	e.db.SetBalance(b, math.MaxInt64/2)
	wantErr(t, e.at(saleStart, bobKey, msg(math.MaxInt64/3+1)), "overflow")
}

func TestUnfreezeAsset(t *testing.T) {
	e := newTestEnv(t, false)
	a := toTronAddr(e.alice)
	msg := &core.UnfreezeAssetContract{OwnerAddress: e.alice.Bytes()}
	wantErr(t, e.at(testTS, aliceKey, msg), "no frozen supply")
	e.must(t, testTS, aliceKey, e.goldIssue())
	wantErr(t, e.at(saleStart+day-1, aliceKey, msg), "not time")

	snap := e.db.Snapshot()
	e.must(t, saleStart+day, aliceKey, msg)
	if got := e.db.GetTokenBalance(a, goldID); got != 800 {
		t.Fatalf("balance %d", got)
	}
	e.db.RevertToSnapshot(snap)
	if e.db.GetTokenBalance(a, goldID) != 700 || len(e.db.ExportAccountProto(a).FrozenSupply) != 2 {
		t.Fatal("revert did not restore the frozen supply")
	}

	e.must(t, saleStart+day, aliceKey, msg)
	if f := e.db.ExportAccountProto(a).FrozenSupply; len(f) != 1 || f[0].FrozenBalance != 200 {
		t.Fatalf("frozen %v", f)
	}
	e.must(t, saleStart+2*day, aliceKey, msg)
	if e.db.GetTokenBalance(a, goldID) != 1000 || len(e.db.ExportAccountProto(a).FrozenSupply) != 0 {
		t.Fatalf("balance %d", e.db.GetTokenBalance(a, goldID))
	}
}

func TestUpdateAsset(t *testing.T) {
	e := newTestEnv(t, false)
	msg := func() *core.UpdateAssetContract {
		return &core.UpdateAssetContract{
			OwnerAddress: e.alice.Bytes(), Url: []byte("new"), Description: []byte("d"), NewLimit: 11, NewPublicLimit: 22,
		}
	}
	wantErr(t, e.at(testTS, aliceKey, msg()), "not issued any asset")
	e.must(t, testTS, aliceKey, e.goldIssue())
	for _, c := range []struct {
		edit func(*core.UpdateAssetContract)
		want string
	}{
		{func(m *core.UpdateAssetContract) { m.Url = nil }, "url"},
		{func(m *core.UpdateAssetContract) { m.Url = make([]byte, 257) }, "url"},
		{func(m *core.UpdateAssetContract) { m.Description = make([]byte, 201) }, "description"},
		{func(m *core.UpdateAssetContract) { m.NewLimit = -1 }, "FreeAssetNetLimit"},
		{func(m *core.UpdateAssetContract) { m.NewLimit = 57_600_000_000 }, "FreeAssetNetLimit"},
		{func(m *core.UpdateAssetContract) { m.NewPublicLimit = -1 }, "PublicFreeAssetNetLimit"},
		{func(m *core.UpdateAssetContract) { m.NewPublicLimit = 57_600_000_000 }, "PublicFreeAssetNetLimit"},
	} {
		m := msg()
		c.edit(m)
		wantErr(t, e.at(testTS, aliceKey, m), c.want)
	}
	m := msg()
	m.Url, m.Description, m.NewLimit = make([]byte, 256), nil, 57_600_000_000-1
	e.must(t, testTS, aliceKey, m)

	snap := e.db.Snapshot()
	e.must(t, testTS, aliceKey, msg())
	got, _ := e.db.ExportAssetIssueProto(goldID)
	if string(got.Url) != "new" || string(got.Description) != "d" || got.FreeAssetNetLimit != 11 || got.PublicFreeAssetNetLimit != 22 || got.TotalSupply != 1000 {
		t.Fatalf("asset %v", got)
	}
	e.db.RevertToSnapshot(snap)
	if got, _ := e.db.ExportAssetIssueProto(goldID); got.FreeAssetNetLimit != 57_600_000_000-1 {
		t.Fatalf("revert: %v", got)
	}
}

func TestSetAccountID(t *testing.T) {
	e := newTestEnv(t, false)
	msg := func(who []byte, id string) *core.SetAccountIdContract {
		return &core.SetAccountIdContract{OwnerAddress: who, AccountId: []byte(id)}
	}
	a, b := e.alice.Bytes(), e.bob.Bytes()
	for _, id := range []string{"", "short77", strings.Repeat("x", 33), "has space", "del\x7fchar", "nonascié"} {
		wantErr(t, e.at(testTS, aliceKey, msg(a, id)), "invalid accountId")
	}
	e.must(t, testTS, aliceKey, msg(a, "Alice!~0"))
	if got := e.db.ExportAccountProto(toTronAddr(e.alice)).AccountId; string(got) != "Alice!~0" {
		t.Fatalf("id %q", got)
	}
	if got, ok := e.db.AccountByID([]byte("aLICE!~0")); !ok || got != toTronAddr(e.alice) {
		t.Fatalf("lookup %x %v", got, ok)
	}
	wantErr(t, e.at(testTS, aliceKey, msg(a, "another-id")), "already set")
	wantErr(t, e.at(testTS, bobKey, msg(b, "ALICE!~0")), "has existed")
	e.must(t, testTS, bobKey, msg(b, strings.Repeat("b", 32)))
}

func TestWitnessUpdate(t *testing.T) {
	e := newTestEnv(t, false)
	msg := func(url string) *core.WitnessUpdateContract {
		return &core.WitnessUpdateContract{OwnerAddress: e.alice.Bytes(), UpdateUrl: []byte(url)}
	}
	wantErr(t, e.at(testTS, aliceKey, msg("u")), "does not exist")
	e.must(t, testTS, aliceKey, &core.WitnessCreateContract{OwnerAddress: e.alice.Bytes(), Url: []byte("old")})
	wantErr(t, e.at(testTS, aliceKey, msg("")), "url")
	wantErr(t, e.at(testTS, aliceKey, msg(strings.Repeat("u", 257))), "url")
	e.must(t, testTS, aliceKey, msg("new"))
	if !e.db.IsSRCandidate(toTronAddr(e.alice)) {
		t.Fatal("update dropped the candidacy")
	}
}

func TestParticipateAmountCannotWrapBalanceCheck(t *testing.T) {
	e := newTestEnv(t, false)
	m := e.goldIssue()
	m.TotalSupply, m.Num, m.TrxNum, m.FrozenSupply = 1<<40, 1, math.MaxInt32, nil
	e.must(t, testTS, aliceKey, m)
	a, b := toTronAddr(e.alice), toTronAddr(e.bob)
	e.db.SetBalance(a, 0)
	before := e.bal(e.bob)
	err := e.at(saleStart, bobKey, &core.ParticipateAssetIssueContract{
		OwnerAddress: e.bob.Bytes(), ToAddress: e.alice.Bytes(), AssetName: []byte("1000001"), Amount: math.MaxInt64,
	})
	if !errors.Is(err, ErrInsufficientBalance) {
		t.Fatalf("err = %v", err)
	}
	if e.bal(e.alice) != 0 || e.bal(e.bob) != before || e.db.GetTokenBalance(b, goldID) != 0 {
		t.Fatal("rejected participation changed balances")
	}
}
