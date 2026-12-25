package engine

import (
	"bytes"
	"testing"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/crypto"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

// The cases follow the check order of java-tron's
// Wallet.getTransactionApprovedList.
func TestApprovedListChecks(t *testing.T) {
	d := newDev(t, DevConfig{})
	carol, dave := testKey(0x33), testKey(0x44)
	// alice gets a second permission with two keys.
	ops := make([]byte, 32)
	ops[0] = 1 << core.Transaction_Contract_TransferContract
	key := func(k *crypto.PrivateKey) *core.Key { return &core.Key{Address: k.Address().Bytes(), Weight: 1} }
	mustAccept(t, d, sign(t, build(t, d, core.Transaction_Contract_AccountPermissionUpdateContract,
		&core.AccountPermissionUpdateContract{
			OwnerAddress: alice.Address().Bytes(),
			Owner:        &core.Permission{PermissionName: "owner", Threshold: 1, Keys: []*core.Key{key(alice)}},
			Actives: []*core.Permission{{Type: core.Permission_Active, PermissionName: "pair",
				Threshold: 2, Operations: ops, Keys: []*core.Key{key(alice), key(carol)}}},
		}, backend.BuildTxOpts{}), alice))

	tx := transfer(t, d, 1000, backend.BuildTxOpts{})
	pair := transfer(t, d, 1000, backend.BuildTxOpts{PermissionID: 2})
	absent := transfer(t, d, 1000, backend.BuildTxOpts{PermissionID: 7})
	missing := build(t, d, core.Transaction_Contract_TransferContract, &core.TransferContract{
		OwnerAddress: dave.Address().Bytes(), ToAddress: bob.Address().Bytes(), Amount: 1,
	}, backend.BuildTxOpts{})
	signed := func(tx *core.Transaction, keys ...*crypto.PrivateKey) *core.Transaction {
		return sign(t, proto.Clone(tx).(*core.Transaction), keys...)
	}
	with := func(tx *core.Transaction, sigs ...[]byte) *core.Transaction {
		tx.Signature = append(tx.Signature, sigs...)
		return tx
	}
	negative := proto.Clone(pair).(*core.Transaction)
	negative.RawData.Contract[0].Type = -1
	unrecoverable := make([]byte, 65)

	const (
		ok      = api.TransactionApprovedList_Result_SUCCESS
		format  = api.TransactionApprovedList_Result_SIGNATURE_FORMAT_ERROR
		compute = api.TransactionApprovedList_Result_COMPUTE_ADDRESS_ERROR
		other   = api.TransactionApprovedList_Result_OTHER_ERROR
	)
	for name, c := range map[string]struct {
		tx   *core.Transaction
		code api.TransactionApprovedList_ResultResponseCode
		n    int
		echo bool // the transaction is returned
	}{
		"unsigned":                 {signed(tx), ok, 0, true},
		"owner":                    {signed(tx, alice), ok, 1, true},
		"both keys":                {signed(pair, alice, carol), ok, 2, true},
		"six signatures":           {with(signed(tx), make([][]byte, 6)...), other, 0, false},
		"short signature":          {with(signed(missing), make([]byte, 64)), format, 0, false},
		"long signature":           {with(signed(tx), make([]byte, 69)), format, 0, false},
		"no account":               {signed(missing, dave), other, 0, true},
		"no account, unsigned":     {signed(missing), other, 0, true},
		"no account, bad address":  {with(signed(missing), unrecoverable), other, 0, true},
		"no permission":            {signed(absent, alice), other, 0, true},
		"negative contract type":   {signed(negative, alice), other, 0, true},
		"more signatures than key": {with(signed(tx, alice), unrecoverable), other, 0, true},
		"unrecoverable":            {with(signed(tx), unrecoverable), compute, 0, true},
		"unrecoverable after key":  {with(signed(pair, alice), unrecoverable), compute, 0, true},
		"stranger first":           {with(signed(pair, bob), unrecoverable), other, 0, true},
		"stranger":                 {signed(tx, bob), other, 0, true},
		"twice":                    {signed(pair, alice, alice), other, 0, true},
	} {
		l, err := d.GetTransactionApprovedList(ctx, c.tx)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if l.GetResult().GetCode() != c.code || len(l.ApprovedList) != c.n || (l.Transaction != nil) != c.echo {
			t.Errorf("%s: %s %q approved=%d transaction=%t", name, l.GetResult().GetCode(),
				l.GetResult().GetMessage(), len(l.ApprovedList), l.Transaction != nil)
		}
		if name == "owner" && c.n == len(l.ApprovedList) && !bytes.Equal(l.ApprovedList[0], alice.Address().Bytes()) {
			t.Errorf("%s: approved %x", name, l.ApprovedList[0])
		}
	}
}

// java-tron answers a transaction without exactly one contract in-band.
func TestSigningContractCount(t *testing.T) {
	d := newDev(t, DevConfig{})
	one := transfer(t, d, 1, backend.BuildTxOpts{}).RawData.Contract[0]
	two := &core.Transaction{RawData: &core.TransactionRaw{Contract: []*core.Transaction_Contract{one, one}}}
	const (
		tooMany = "Invalid transaction: contract size should be exactly 1, this is extend feature ,actual :2"
		none    = "Invalid transaction: no valid contract"
	)
	for name, c := range map[string]struct {
		tx      *core.Transaction
		format  bool // SIGNATURE_FORMAT_ERROR rather than OTHER_ERROR
		message string
		echo    bool // the transaction is returned
	}{
		"two contracts":                {two, false, tooMany, false},
		"two contracts, short":         {&core.Transaction{RawData: two.RawData, Signature: [][]byte{{1}}}, false, tooMany, false},
		"empty":                        {&core.Transaction{}, false, none, true},
		"no contract":                  {&core.Transaction{RawData: &core.TransactionRaw{}}, false, none, true},
		"no contract, six signatures":  {&core.Transaction{Signature: make([][]byte, 6)}, false, "too many signatures", false},
		"no contract, short signature": {&core.Transaction{Signature: [][]byte{{1}}}, true, "Signature size is 1", false},
	} {
		w, err := d.GetTransactionSignWeight(ctx, c.tx)
		if err != nil {
			t.Errorf("%s: sign weight: %v", name, err)
		} else {
			code := api.TransactionSignWeight_Result_OTHER_ERROR
			if c.format {
				code = api.TransactionSignWeight_Result_SIGNATURE_FORMAT_ERROR
			}
			if w.GetResult().GetCode() != code || w.GetResult().GetMessage() != c.message || (w.Transaction != nil) != c.echo {
				t.Errorf("%s: sign weight: %v", name, w)
			}
		}
		l, err := d.GetTransactionApprovedList(ctx, c.tx)
		if err != nil {
			t.Errorf("%s: approved list: %v", name, err)
		} else {
			code := api.TransactionApprovedList_Result_OTHER_ERROR
			if c.format {
				code = api.TransactionApprovedList_Result_SIGNATURE_FORMAT_ERROR
			}
			if l.GetResult().GetCode() != code || l.GetResult().GetMessage() != c.message || (l.Transaction != nil) != c.echo {
				t.Errorf("%s: approved list: %v", name, l)
			}
		}
	}
}

// An account that never updated its permissions, and a contract type the
// actuator does not execute.
func TestApprovedListDefaults(t *testing.T) {
	d := newDev(t, DevConfig{})
	brokerage := transfer(t, d, 1, backend.BuildTxOpts{})
	param, err := anypb.New(&core.UpdateBrokerageContract{OwnerAddress: alice.Address().Bytes(), Brokerage: 10})
	if err != nil {
		t.Fatal(err)
	}
	brokerage.RawData.Contract[0].Type = core.Transaction_Contract_UpdateBrokerageContract
	brokerage.RawData.Contract[0].Parameter = param
	for name, tx := range map[string]*core.Transaction{
		"default active permission": transfer(t, d, 1, backend.BuildTxOpts{PermissionID: 2}),
		"update brokerage":          brokerage,
	} {
		tx = sign(t, tx, alice)
		l, err := d.GetTransactionApprovedList(ctx, tx)
		if err != nil || l.GetResult().GetCode() != api.TransactionApprovedList_Result_SUCCESS || len(l.ApprovedList) != 1 {
			t.Errorf("%s: %v %v", name, l.GetResult(), err)
		}
	}
}
