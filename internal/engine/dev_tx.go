package engine

import (
	"context"
	"fmt"

	"github.com/kslamph/gotron/internal/actuator"
	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/state"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// buildOpts anchors zero fields to the head block and the chain clock.
func (d *DevBackend) buildOpts(opts backend.BuildTxOpts) (backend.BuildTxOpts, error) {
	n, id := d.chain.Head()
	head, err := d.chain.BlockByNum(n)
	if err != nil {
		return opts, notFound("head block %d", n)
	}
	if opts.RefBlockID.IsZero() {
		opts.RefBlockID = id
	}
	if opts.TimestampMs == 0 {
		// Automine steps block time faster than the clock under load, so
		// the clock alone can produce already-expired transactions.
		// A requested next timestamp counts too: a transaction built
		// before it would be expired in that block.
		opts.TimestampMs = max(d.chain.ClockMs(), head.GetBlockHeader().GetRawData().GetTimestamp(),
			d.chain.NextBlockTimestamp())
	}
	return opts, nil
}

// CreateTransaction builds an unsigned transaction. The contract is not
// validated against state until broadcast.
func (d *DevBackend) CreateTransaction(ctx context.Context, t core.Transaction_Contract_ContractType, msg proto.Message, opts backend.BuildTxOpts) (*core.Transaction, tron.TxID, error) {
	if err := ctx.Err(); err != nil {
		return nil, tron.TxID{}, err
	}
	opts, err := d.buildOpts(opts)
	if err != nil {
		return nil, tron.TxID{}, err
	}
	return backend.BuildTransaction(t, msg, opts)
}

// TriggerConstantContract simulates a call, or a deployment when
// req.ContractAddress is empty.
func (d *DevBackend) TriggerConstantContract(ctx context.Context, req *core.TriggerSmartContract, opts backend.CallOpts) (*backend.SimResult, error) {
	if req == nil {
		return nil, backend.Errorf(backend.ErrInvalidArgument, "nil request")
	}
	call := actuator.CallRequest{
		Input: req.GetData(), Value: req.GetCallValue(),
		TokenID: req.GetTokenId(), TokenValue: req.GetCallTokenValue(),
		Create: len(req.GetContractAddress()) == 0,
	}
	call.From[0] = tron.AddressPrefix
	var err error
	if len(req.GetOwnerAddress()) > 0 {
		if call.From, err = tron.AddressFromBytes(req.GetOwnerAddress()); err != nil {
			return nil, backend.Errorf(backend.ErrInvalidArgument, "owner address: %v", err)
		}
	}
	if !call.Create {
		if call.To, err = tron.AddressFromBytes(req.GetContractAddress()); err != nil {
			return nil, backend.Errorf(backend.ErrInvalidArgument, "contract address: %v", err)
		}
	}
	return query(d, ctx, func() (*backend.SimResult, error) {
		if err := d.checkSolidState(opts.Solid); err != nil {
			return nil, err
		}
		if !call.Create && !d.db.IsContract(stateAddr(call.To)) {
			return nil, backend.Errorf(backend.ErrContractValidate, "no contract or not a valid smart contract")
		}
		if opts.FeeLimit > 0 {
			call.EnergyLimit = max(opts.FeeLimit/d.energyFee(), 1)
		}
		data, used, logs, vmErr, vm, err := d.chain.SimulateCall(call)
		if err != nil {
			return nil, d.stateError(err)
		}
		var tx *core.Transaction
		if !call.Create {
			o, err := d.buildOpts(backend.BuildTxOpts{FeeLimit: max(opts.FeeLimit, 0)})
			if err != nil {
				return nil, err
			}
			if tx, _, err = backend.BuildTransaction(core.Transaction_Contract_TriggerSmartContract, req, o); err != nil {
				return nil, err
			}
		}
		var message string
		if vmErr != nil {
			message = vmErr.Error()
		}
		return backend.NewSimResult(tx, data, used, 0, logs, vm, message), nil
	})
}

// signing is the permission a transaction is checked against and who signed.
type signing struct {
	permission *core.Permission
	signers    []tron.Address
}

type signingError struct {
	code    api.TransactionSignWeight_ResultResponseCode
	message string
}

func recoverSigners(tx *core.Transaction) ([]tron.Address, *signingError) {
	hash := tron.Hash(actuator.TxIDOf(tx))
	seen := map[tron.Address]bool{}
	var out []tron.Address
	for _, sig := range tx.GetSignature() {
		if len(sig) < 65 || len(sig) > 68 {
			return nil, &signingError{api.TransactionSignWeight_Result_SIGNATURE_FORMAT_ERROR, "signature length"}
		}
		a, err := crypto.RecoverAddress(hash, sig[:65])
		if err != nil {
			return nil, &signingError{api.TransactionSignWeight_Result_COMPUTE_ADDRESS_ERROR, "cannot recover signer"}
		}
		if seen[a] {
			return nil, &signingError{api.TransactionSignWeight_Result_PERMISSION_ERROR, a.Base58() + " signed twice"}
		}
		seen[a] = true
		out = append(out, a)
	}
	return out, nil
}

func permissionProto(p state.PermissionExt) *core.Permission {
	out := &core.Permission{
		Type: core.Permission_PermissionType(p.Type), Id: p.ID, PermissionName: p.Name,
		Threshold: p.Threshold, Operations: p.Operations,
	}
	for _, k := range p.Keys {
		out.Keys = append(out.Keys, &core.Key{Address: tron.Address(k.Address).Bytes(), Weight: k.Weight})
	}
	return out
}

// permission selects the permission tx signs under, with the actuator's
// defaults for accounts that have none stored. Call with d.mu held.
func (d *DevBackend) permission(owner tron.Address, id int32, t core.Transaction_Contract_ContractType) (*core.Permission, *signingError) {
	bad := func(msg string) (*core.Permission, *signingError) {
		return nil, &signingError{api.TransactionSignWeight_Result_PERMISSION_ERROR, msg}
	}
	single := []state.PermissionKeyExt{{Address: stateAddr(owner), Weight: 1}}
	perms, ok := d.db.GetPermissions(stateAddr(owner))
	var p *core.Permission
	switch {
	case id == 0 && ok && perms.Owner != nil:
		return permissionProto(*perms.Owner), nil
	case id == 0:
		return permissionProto(state.PermissionExt{Name: "owner", Threshold: 1, Keys: single}), nil
	case id == 1 || id < 0:
		return bad("permission cannot sign this transaction")
	case ok:
		for _, a := range perms.Active {
			if a.ID == id {
				p = permissionProto(a)
			}
		}
	case id == 2:
		ops := make([]byte, 32)
		for i := range ops {
			ops[i] = 0xff
		}
		p = permissionProto(state.PermissionExt{Type: 2, ID: 2, Name: "active", Threshold: 1, Operations: ops, Keys: single})
	}
	if p == nil {
		return bad("permission not found")
	}
	if i := int(t) / 8; p.Type != core.Permission_Active || t < 0 || i >= len(p.Operations) || p.Operations[i]&(1<<(int(t)%8)) == 0 {
		return bad("permission does not allow " + t.String())
	}
	return p, nil
}

// inspect recovers the signers and permission of tx's single contract.
func (d *DevBackend) inspect(ctx context.Context, tx *core.Transaction) (signing, *signingError, error) {
	var out signing
	var fail *signingError
	c := tx.GetRawData().GetContract()[0]
	msg, err := c.GetParameter().UnmarshalNew()
	if err != nil {
		return out, nil, backend.Errorf(backend.ErrInvalidTransaction, "contract parameter: %v", err)
	}
	owner, err := actuator.OwnerOfMessage(msg)
	if err != nil {
		return out, nil, backend.Errorf(backend.ErrInvalidTransaction, "%v", err)
	}
	if out.signers, fail = recoverSigners(tx); fail != nil {
		return out, fail, nil
	}
	err = d.locked(ctx, func() error {
		out.permission, fail = d.permission(owner, c.GetPermissionId(), c.GetType())
		return nil
	})
	return out, fail, err
}

func extention(tx *core.Transaction) *api.TransactionExtention {
	return &api.TransactionExtention{
		Transaction: tx, Txid: actuator.TxIDOf(tx).Bytes(),
		Result: &api.Return{Result: true, Code: api.Return_SUCCESS},
	}
}

const noContract = "Invalid transaction: no valid contract"

// contractCountMessage is java-tron's CONTRACT_SIZE_NOT_EQUAL_TO_ONE.
func contractCountMessage(n int) string {
	return fmt.Sprintf("Invalid transaction: contract size should be exactly 1, this is extend feature ,actual :%d", n)
}

// signWeightWithoutContract answers a transaction of n != 1 contracts in the
// order of java-tron's Wallet.getTransactionSignWeight.
func signWeightWithoutContract(tx *core.Transaction, n int) *api.TransactionSignWeight {
	out := &api.TransactionSignWeight{Result: &api.TransactionSignWeight_Result{
		Code: api.TransactionSignWeight_Result_OTHER_ERROR,
	}}
	if n > 1 {
		out.Result.Message = contractCountMessage(n)
		return out
	}
	if len(tx.GetSignature()) > maxSignatures {
		out.Result.Message = "too many signatures"
		return out
	}
	if size, bad := badSignatureSize(tx); bad {
		out.Result.Code = api.TransactionSignWeight_Result_SIGNATURE_FORMAT_ERROR
		out.Result.Message = fmt.Sprintf("Signature size is %d", size)
		return out
	}
	out.Transaction = extention(tx)
	out.Result.Message = noContract
	return out
}

// badSignatureSize returns the size of the first signature java-tron's query
// APIs reject for its length.
func badSignatureSize(tx *core.Transaction) (int, bool) {
	for _, sig := range tx.GetSignature() {
		if len(sig) < 65 || len(sig) > 68 {
			return len(sig), true
		}
	}
	return 0, false
}

// GetTransactionSignWeight reports the signed weight against the threshold.
func (d *DevBackend) GetTransactionSignWeight(ctx context.Context, tx *core.Transaction) (*api.TransactionSignWeight, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if n := len(tx.GetRawData().GetContract()); n != 1 {
		return signWeightWithoutContract(tx, n), nil
	}
	s, fail, err := d.inspect(ctx, tx)
	if err != nil {
		return nil, err
	}
	out := &api.TransactionSignWeight{Permission: s.permission, Transaction: extention(tx)}
	if fail == nil {
		weights := map[string]int64{}
		for _, k := range s.permission.GetKeys() {
			weights[string(k.GetAddress())] = k.GetWeight()
		}
		for _, a := range s.signers {
			w, ok := weights[string(a.Bytes())]
			if !ok {
				fail = &signingError{api.TransactionSignWeight_Result_PERMISSION_ERROR, a.Base58() + " is not in the permission"}
				break
			}
			out.ApprovedList = append(out.ApprovedList, a.Bytes())
			out.CurrentWeight += w
		}
	}
	switch {
	case fail != nil:
		out.Result = &api.TransactionSignWeight_Result{Code: fail.code, Message: fail.message}
	case out.CurrentWeight >= s.permission.GetThreshold():
		out.Result = &api.TransactionSignWeight_Result{Code: api.TransactionSignWeight_Result_ENOUGH_PERMISSION}
	default:
		out.Result = &api.TransactionSignWeight_Result{Code: api.TransactionSignWeight_Result_NOT_ENOUGH_PERMISSION}
	}
	return out, nil
}

// maxSignatures is java-tron's TOTAL_SIGN_NUM default.
const maxSignatures = 5

type listFailure struct {
	code    api.TransactionApprovedList_ResultResponseCode
	message string
}

// GetTransactionApprovedList reports the recovered signers, checked in the
// order of java-tron's Wallet.getTransactionApprovedList.
func (d *DevBackend) GetTransactionApprovedList(ctx context.Context, tx *core.Transaction) (*api.TransactionApprovedList, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := &api.TransactionApprovedList{Result: &api.TransactionApprovedList_Result{}}
	reject := func(f *listFailure) (*api.TransactionApprovedList, error) {
		out.Result.Code, out.Result.Message = f.code, f.message
		return out, nil
	}
	n := len(tx.GetRawData().GetContract())
	if n > 1 {
		return reject(&listFailure{api.TransactionApprovedList_Result_OTHER_ERROR, contractCountMessage(n)})
	}
	if len(tx.GetSignature()) > maxSignatures {
		return reject(&listFailure{api.TransactionApprovedList_Result_OTHER_ERROR, "too many signatures"})
	}
	if size, bad := badSignatureSize(tx); bad {
		return reject(&listFailure{api.TransactionApprovedList_Result_SIGNATURE_FORMAT_ERROR,
			fmt.Sprintf("Signature size is %d", size)})
	}
	out.Transaction = extention(tx)
	if n == 0 {
		return reject(&listFailure{api.TransactionApprovedList_Result_OTHER_ERROR, noContract})
	}
	signers, fail, err := d.approvers(ctx, tx)
	if err != nil {
		return nil, err
	}
	if fail != nil {
		return reject(fail)
	}
	out.ApprovedList = signers
	out.Result.Code = api.TransactionApprovedList_Result_SUCCESS
	return out, nil
}

// ownerAddress reads the contract's owner_address by name, as java-tron does,
// so it also covers contract types the actuator does not execute.
func ownerAddress(c *core.Transaction_Contract) (tron.Address, bool) {
	msg, err := c.GetParameter().UnmarshalNew()
	if err != nil {
		return tron.Address{}, false
	}
	m := msg.ProtoReflect()
	f := m.Descriptor().Fields().ByName("owner_address")
	if f == nil || f.Kind() != protoreflect.BytesKind {
		return tron.Address{}, false
	}
	owner, err := tron.AddressFromBytes(m.Get(f).Bytes())
	return owner, err == nil
}

// approvers checks the owner account, its permission and then each signature
// of tx's single contract. Signature lengths must already be checked.
func (d *DevBackend) approvers(ctx context.Context, tx *core.Transaction) ([][]byte, *listFailure, error) {
	other := func(format string, args ...any) ([][]byte, *listFailure, error) {
		return nil, &listFailure{api.TransactionApprovedList_Result_OTHER_ERROR, fmt.Sprintf(format, args...)}, nil
	}
	const noAccount = "Account does not exist!"
	c := tx.GetRawData().GetContract()[0]
	// java-tron reads an undecodable owner as an empty address.
	owner, ok := ownerAddress(c)
	if !ok {
		return other(noAccount)
	}
	var permission *core.Permission
	var denied *signingError
	err := d.locked(ctx, func() error {
		if d.db.ExportAccountProto(stateAddr(owner)) == nil {
			denied = &signingError{message: noAccount}
			return nil
		}
		permission, denied = d.permission(owner, c.GetPermissionId(), c.GetType())
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	if denied != nil {
		return other("%s", denied.message)
	}
	sigs, keys := tx.GetSignature(), permission.GetKeys()
	if len(sigs) > len(keys) {
		return other("Signature count is %d more than key counts of permission : %d", len(sigs), len(keys))
	}
	weights := map[string]int64{}
	for _, k := range keys {
		weights[string(k.GetAddress())] = k.GetWeight()
	}
	hash := tron.Hash(actuator.TxIDOf(tx))
	seen := map[tron.Address]bool{}
	var out [][]byte
	for _, sig := range sigs {
		a, err := crypto.RecoverAddress(hash, sig[:65])
		if err != nil {
			return nil, &listFailure{api.TransactionApprovedList_Result_COMPUTE_ADDRESS_ERROR, "cannot recover signer"}, nil
		}
		if weights[string(a.Bytes())] == 0 {
			return other("%s is not in the permission", a.Base58())
		}
		if seen[a] {
			return other("%s signed twice", a.Base58())
		}
		seen[a] = true
		out = append(out, a.Bytes())
	}
	return out, nil, nil
}
