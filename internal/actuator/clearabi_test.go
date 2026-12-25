package actuator

import (
	"testing"

	"github.com/kslamph/gotron/pb/core"
)

func TestClearABIRejections(t *testing.T) {
	e := newLockEnv(t)
	token := e.deployToken(t).addr
	wantErr(t, e.send(bobKey, &core.ClearABIContract{OwnerAddress: e.bob.Bytes(), ContractAddress: token.Bytes()}), "only contract origin")
	wantErr(t, e.send(aliceKey, &core.ClearABIContract{OwnerAddress: e.alice.Bytes(), ContractAddress: e.bob.Bytes()}), "")
	clear := &core.ClearABIContract{OwnerAddress: e.alice.Bytes(), ContractAddress: token.Bytes()}
	e.db.SetChainParameter("getAllowTvmConstantinople", 0)
	wantErr(t, e.send(aliceKey, clear), "ClearABIContract")
	if e.db.ABICleared(toTronAddr(token)) {
		t.Fatal("cleared by a rejected transaction")
	}
	e.db.SetChainParameter("getAllowTvmConstantinople", 1)
	mustNil(t, e.send(aliceKey, clear))
	if !e.db.ABICleared(toTronAddr(token)) {
		t.Fatal("not cleared")
	}
}
