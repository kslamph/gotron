package engine

import (
	"testing"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

func TestDelegatedResourceListsLockedSeparately(t *testing.T) {
	d := newDev(t, DevConfig{Premine: map[tron.Address]tron.SUN{alice.Address(): 100_000_000_000, bob.Address(): 1_000_000}})
	a, b := alice.Address(), bob.Address()
	do := func(ct core.Transaction_Contract_ContractType, msg *core.DelegateResourceContract) {
		t.Helper()
		mustAccept(t, d, sign(t, build(t, d, ct, msg, backend.BuildTxOpts{}), alice))
	}
	mustAccept(t, d, sign(t, build(t, d, core.Transaction_Contract_FreezeBalanceV2Contract, &core.FreezeBalanceV2Contract{
		OwnerAddress: a.Bytes(), FrozenBalance: 10_000_000, Resource: core.ResourceCode_ENERGY,
	}, backend.BuildTxOpts{}), alice))
	do(core.Transaction_Contract_DelegateResourceContract, &core.DelegateResourceContract{
		OwnerAddress: a.Bytes(), ReceiverAddress: b.Bytes(), Balance: 4_000_000, Resource: core.ResourceCode_ENERGY, Lock: true,
	})
	list, err := d.GetDelegatedResourceV2(ctx, a, b, false)
	if err != nil || len(list.DelegatedResource) != 1 {
		t.Fatalf("locked only: %v %v", list, err)
	}
	if idx, err := d.GetDelegatedResourceAccountIndexV2(ctx, b, false); err != nil || len(idx.FromAccounts) != 1 {
		t.Fatalf("index %v %v", idx, err)
	}
	do(core.Transaction_Contract_DelegateResourceContract, &core.DelegateResourceContract{
		OwnerAddress: a.Bytes(), ReceiverAddress: b.Bytes(), Balance: 1_000_000, Resource: core.ResourceCode_ENERGY,
	})
	list, err = d.GetDelegatedResourceV2(ctx, a, b, false)
	if err != nil || len(list.DelegatedResource) != 2 {
		t.Fatalf("both: %v %v", list, err)
	}
	u, l := list.DelegatedResource[0], list.DelegatedResource[1]
	if u.FrozenBalanceForEnergy != 1_000_000 || u.ExpireTimeForEnergy != 0 || u.ExpireTimeForBandwidth != 0 {
		t.Fatalf("unlocked %v", u)
	}
	if l.FrozenBalanceForEnergy != 4_000_000 || l.ExpireTimeForEnergy <= 3*86_400_000 || l.ExpireTimeForBandwidth != 0 {
		t.Fatalf("locked %v", l)
	}
}
