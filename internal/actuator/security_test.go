package actuator

import (
	"errors"
	"math"
	"testing"

	"github.com/kslamph/gotron/pb/core"
	pkgcrypto "github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"
)

// A key allowed only to transfer must not take over the account by labelling
// a permission update as a transfer.
func TestMislabelledContractIsRejected(t *testing.T) {
	e := newTestEnv(t, false)
	ops := make([]byte, 32)
	ops[0] = 1 << uint(core.Transaction_Contract_TransferContract)
	e.process(t, e.build(t, aliceKey, &core.AccountPermissionUpdateContract{
		OwnerAddress: e.alice.Bytes(),
		Actives: []*core.Permission{{
			Type: core.Permission_Active, Id: 2, PermissionName: "transfers",
			Threshold: 1, Operations: ops, Keys: permKeys(e.bob),
		}},
	}, 0, 0))

	tx := e.build(t, bobKey, &core.AccountPermissionUpdateContract{
		OwnerAddress: e.alice.Bytes(),
		Owner:        &core.Permission{Type: core.Permission_Owner, PermissionName: "owner", Threshold: 1, Keys: permKeys(e.bob)},
	}, 2, 0)
	tx.RawData.Contract[0].Type = core.Transaction_Contract_TransferContract
	sig, err := pkgcrypto.Sign(tron.Hash(TxIDOf(tx)), bobKey)
	if err != nil {
		t.Fatal(err)
	}
	tx.Signature = [][]byte{sig[:]}
	if err := e.processErr(tx); !errors.Is(err, ErrInvalidTx) {
		t.Fatalf("mislabelled permission update: %v", err)
	}
	if perms, _ := e.db.GetPermissions(toTronAddr(e.alice)); perms.Owner != nil && len(perms.Owner.Keys) == 1 &&
		perms.Owner.Keys[0].Address == toTronAddr(e.bob) {
		t.Fatal("account taken over")
	}
}

// Amount plus fees must not wrap around and pass the balance check. Paying to
// a new account adds a creation fee to the amount.
func TestAmountPlusFeesDoesNotOverflow(t *testing.T) {
	e := newTestEnv(t, false)
	before := e.bal(e.alice)
	tx := e.build(t, aliceKey, &core.TransferContract{
		OwnerAddress: e.alice.Bytes(), ToAddress: e.dave.Bytes(), Amount: math.MaxInt64}, 0, 0)
	if err := e.processErr(tx); !errors.Is(err, ErrInsufficientBalance) {
		t.Fatalf("err = %v", err)
	}
	if e.bal(e.alice) != before || e.bal(e.dave) != 0 {
		t.Fatalf("balances changed: alice %d dave %d", e.bal(e.alice), e.bal(e.dave))
	}
}
