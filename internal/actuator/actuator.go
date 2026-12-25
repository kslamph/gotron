// Package actuator implements the TRON transaction pipeline: common
// pre-transaction checks (shape, size, fee_limit, expiration, TAPOS
// ref_block, multi-signature permission validation), bandwidth /
// multi-sign / memo fee billing, and the P0/P1/P2 contract actuators
// (transfers, accounts, permissions, smart contracts via the TVM,
// Stake 2.0, voting, TRC-10, proposals) over internal/state.
//
// Two-phase invariant (mirroring java-tron's Manager.processTransaction
// + AbstractActuator validate/execute split): Validate is read-only;
// Execute runs inside a StateDB snapshot taken after BeginTx, so a hard
// failure (validation-class error or StateDB.Error(), e.g. a remote
// fork fetch failure) reverts fees and effects cleanly and the caller
// must not mine a receipt. VM failures (REVERT / OUT_OF_ENERGY / ...)
// are soft: they produce a TransactionInfo receipt, revert only the VM
// snapshot (fees and used-energy billing stand).
//
// All amounts are integer SUN; no floating point anywhere.
package actuator

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/kslamph/gotron/internal/state"
	"github.com/kslamph/gotron/internal/tvm"
	"github.com/kslamph/gotron/pb/core"
	pkgcrypto "github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
)

var (
	ErrInvalidTx           = errors.New("actuator: invalid transaction")
	ErrExpiredTx           = errors.New("actuator: transaction expired")
	ErrBadRefBlock         = errors.New("actuator: ref block mismatch")
	ErrBadSignature        = errors.New("actuator: bad signature")
	ErrPermission          = errors.New("actuator: permission denied")
	ErrInsufficientBalance = errors.New("actuator: insufficient balance")
	ErrAccountNotFound     = errors.New("actuator: account not found")
	ErrContractNotFound    = errors.New("actuator: contract not found")
	ErrUnsupportedContract = errors.New("actuator: unsupported contract type")
	ErrInvalidContract     = errors.New("actuator: contract validation failed")
	ErrStateError          = errors.New("actuator: state error")
	ErrAssetNotFound       = errors.New("actuator: asset not found")
	ErrProposalNotFound    = errors.New("actuator: proposal not found")
)

// Config configures a Processor.
type Config struct {
	// SkipRefBlockCheck disables TAPOS ref_block validation (unit tests
	// that do not register reference blocks). Strict by default.
	SkipRefBlockCheck bool
	// NowMs supplies wall/chain time in milliseconds for the standalone
	// ValidateTx/Process entry points. Nil means StateDB block time.
	// Devchain injects its chain clock; mining paths pass the block
	// timestamp explicitly via ProcessAt.
	NowMs func() int64
	// TVMConfig overrides the TVM rule set. Nil means tvm.DefaultConfig.
	TVMConfig *tvm.Config
	// ZkSnark overrides the shielded-precompile verifier. Nil means
	// zksnark.DefaultVerifier() (disabled: shielded TRC-20 is not supported
	// in this release).
	ZkSnark tvm.ZkSnarkVerifier
	// ProposalApprovals is the number of witness approvals that applies
	// a proposal in devchain instant-apply mode (default 1). Java-tron
	// requires >2/3 of committee witnesses; the devchain has a single
	// witness by default, so 1 models that degenerate committee.
	ProposalApprovals int64
}

// Processor executes transactions against one StateDB. It is not safe
// for concurrent use (matching StateDB/TVM); devchain serializes all
// execution with its chain mutex.
type Processor struct {
	db  *state.StateDB
	cfg Config

	refBlocks map[tron.BlockID]struct{}

	proposalsSites map[int64]*proposal
	nextProposalID int64

	simCounter uint64
}

type proposal struct {
	ID        int64
	Proposer  tron.Address
	Params    map[int64]int64
	Approvals map[tron.Address]bool
	Deleted   bool
	Applied   bool
}

// ProposalsState is an opaque-ish snapshot of the proposal store for
// devchain Admin Snapshot/Revert.
type ProposalsState struct {
	NextID    int64
	Proposals map[int64]Proposal
}

// Proposal is one stored proposal (exported for snapshots).
type Proposal struct {
	ID        int64
	Proposer  tron.Address
	Params    map[int64]int64
	Approvals map[tron.Address]bool
	Deleted   bool
	Applied   bool
}

// NewProcessor binds a Processor to a StateDB.
func NewProcessor(db *state.StateDB, cfg Config) *Processor {
	if cfg.ProposalApprovals <= 0 {
		cfg.ProposalApprovals = 1
	}
	return &Processor{
		db:             db,
		cfg:            cfg,
		refBlocks:      map[tron.BlockID]struct{}{},
		proposalsSites: map[int64]*proposal{},
		nextProposalID: 1,
	}
}

// State returns the bound StateDB.
func (p *Processor) State() *state.StateDB { return p.db }

// RegisterRefBlock records a block ID usable as a TAPOS reference.
// Devchain registers the genesis/fork anchor and every mined block.
func (p *Processor) RegisterRefBlock(id tron.BlockID) {
	p.refBlocks[id] = struct{}{}
}

// ResetRefBlocks replaces the reference registry (devchain Revert).
func (p *Processor) ResetRefBlocks(ids []tron.BlockID) {
	p.refBlocks = make(map[tron.BlockID]struct{}, len(ids))
	for _, id := range ids {
		p.refBlocks[id] = struct{}{}
	}
}

// SnapshotProposals deep-copies the proposal store.
func (p *Processor) SnapshotProposals() ProposalsState {
	out := ProposalsState{NextID: p.nextProposalID, Proposals: make(map[int64]Proposal, len(p.proposalsSites))}
	for id, pr := range p.proposalsSites {
		cp := Proposal{ID: pr.ID, Proposer: pr.Proposer, Deleted: pr.Deleted, Applied: pr.Applied,
			Params: make(map[int64]int64, len(pr.Params)), Approvals: make(map[tron.Address]bool, len(pr.Approvals))}
		for k, v := range pr.Params {
			cp.Params[k] = v
		}
		for k := range pr.Approvals {
			cp.Approvals[k] = true
		}
		out.Proposals[id] = cp
	}
	return out
}

// RestoreProposals replaces the proposal store from a snapshot.
func (p *Processor) RestoreProposals(s ProposalsState) {
	p.nextProposalID = s.NextID
	if p.nextProposalID <= 0 {
		p.nextProposalID = 1
	}
	p.proposalsSites = make(map[int64]*proposal, len(s.Proposals))
	for id, pr := range s.Proposals {
		cp := &proposal{ID: pr.ID, Proposer: pr.Proposer, Deleted: pr.Deleted, Applied: pr.Applied,
			Params: make(map[int64]int64, len(pr.Params)), Approvals: make(map[tron.Address]bool, len(pr.Approvals))}
		for k, v := range pr.Params {
			cp.Params[k] = v
		}
		for k := range pr.Approvals {
			cp.Approvals[k] = true
		}
		p.proposalsSites[id] = cp
	}
}

// TxIDOf computes a transaction ID: SHA256 of marshaled raw_data.
func TxIDOf(tx *core.Transaction) tron.TxID {
	if tx == nil || tx.RawData == nil {
		return tron.TxID{}
	}
	b, err := proto.Marshal(tx.RawData)
	if err != nil {
		return tron.TxID{}
	}
	return tron.TxID(sha256.Sum256(b))
}

// SetReference sets ref_block_bytes / ref_block_hash exactly as
// java-tron TransactionCapsule.setReference(blockNum, blockHash):
// refBlockNum is the 8-byte big-endian height, ref_block_bytes its
// bytes [6:8] (equivalently blockID[6:8], since BlockID embeds the
// height in [0:8]), ref_block_hash is blockID[8:16]. Must be called
// before signing (it changes raw_data, hence the tx ID).
func SetReference(tx *core.Transaction, blockID tron.BlockID) {
	if tx == nil || tx.RawData == nil {
		return
	}
	var num [8]byte
	binary.BigEndian.PutUint64(num[:], blockID.Height())
	tx.RawData.RefBlockBytes = append(tx.RawData.RefBlockBytes[:0], num[6:8]...)
	tx.RawData.RefBlockHash = append(tx.RawData.RefBlockHash[:0], blockID[8:16]...)
}

// --- address conversion helpers ---

func toTronAddr(a tron.Address) state.TronAddr { return state.TronAddr(a) }
func toPubAddr(a state.TronAddr) tron.Address  { return tron.Address(a) }

func addrFromBytes(b []byte) (tron.Address, error) {
	return tron.AddressFromBytes(b)
}

// --- contract unpacking / owner extraction ---

func unpackContract(c *core.Transaction_Contract) (proto.Message, error) {
	if c == nil || c.Parameter == nil {
		return nil, fmt.Errorf("%w: missing contract parameter", ErrInvalidTx)
	}
	if m, err := c.Parameter.UnmarshalNew(); err == nil && m != nil {
		// Permissions are checked against c.Type, so the payload must be of
		// that type (java-tron's actuators check any.is(...)).
		if name := string(m.ProtoReflect().Descriptor().Name()); name != c.Type.String() {
			return nil, fmt.Errorf("%w: contract type %s carries a %s", ErrInvalidTx, c.Type, name)
		}
		return m, nil
	}
	var m proto.Message
	switch c.Type {
	case core.Transaction_Contract_AccountCreateContract:
		m = &core.AccountCreateContract{}
	case core.Transaction_Contract_TransferContract:
		m = &core.TransferContract{}
	case core.Transaction_Contract_TransferAssetContract:
		m = &core.TransferAssetContract{}
	case core.Transaction_Contract_VoteWitnessContract:
		m = &core.VoteWitnessContract{}
	case core.Transaction_Contract_WitnessCreateContract:
		m = &core.WitnessCreateContract{}
	case core.Transaction_Contract_AssetIssueContract:
		m = &core.AssetIssueContract{}
	case core.Transaction_Contract_AccountUpdateContract:
		m = &core.AccountUpdateContract{}
	case core.Transaction_Contract_FreezeBalanceContract:
		m = &core.FreezeBalanceContract{}
	case core.Transaction_Contract_UnfreezeBalanceContract:
		m = &core.UnfreezeBalanceContract{}
	case core.Transaction_Contract_WithdrawBalanceContract:
		m = &core.WithdrawBalanceContract{}
	case core.Transaction_Contract_CreateSmartContract:
		m = &core.CreateSmartContract{}
	case core.Transaction_Contract_TriggerSmartContract:
		m = &core.TriggerSmartContract{}
	case core.Transaction_Contract_ClearABIContract:
		m = &core.ClearABIContract{}
	case core.Transaction_Contract_UpdateSettingContract:
		m = &core.UpdateSettingContract{}
	case core.Transaction_Contract_UpdateEnergyLimitContract:
		m = &core.UpdateEnergyLimitContract{}
	case core.Transaction_Contract_AccountPermissionUpdateContract:
		m = &core.AccountPermissionUpdateContract{}
	case core.Transaction_Contract_FreezeBalanceV2Contract:
		m = &core.FreezeBalanceV2Contract{}
	case core.Transaction_Contract_UnfreezeBalanceV2Contract:
		m = &core.UnfreezeBalanceV2Contract{}
	case core.Transaction_Contract_WithdrawExpireUnfreezeContract:
		m = &core.WithdrawExpireUnfreezeContract{}
	case core.Transaction_Contract_DelegateResourceContract:
		m = &core.DelegateResourceContract{}
	case core.Transaction_Contract_UnDelegateResourceContract:
		m = &core.UnDelegateResourceContract{}
	case core.Transaction_Contract_CancelAllUnfreezeV2Contract:
		m = &core.CancelAllUnfreezeV2Contract{}
	case core.Transaction_Contract_ProposalCreateContract:
		m = &core.ProposalCreateContract{}
	case core.Transaction_Contract_ProposalApproveContract:
		m = &core.ProposalApproveContract{}
	case core.Transaction_Contract_ProposalDeleteContract:
		m = &core.ProposalDeleteContract{}
	case core.Transaction_Contract_ParticipateAssetIssueContract:
		m = &core.ParticipateAssetIssueContract{}
	case core.Transaction_Contract_UnfreezeAssetContract:
		m = &core.UnfreezeAssetContract{}
	case core.Transaction_Contract_UpdateAssetContract:
		m = &core.UpdateAssetContract{}
	case core.Transaction_Contract_SetAccountIdContract:
		m = &core.SetAccountIdContract{}
	case core.Transaction_Contract_WitnessUpdateContract:
		m = &core.WitnessUpdateContract{}
	default:
		return nil, fmt.Errorf("%w: contract type %s", ErrUnsupportedContract, c.Type.String())
	}
	if err := proto.Unmarshal(c.Parameter.Value, m); err != nil {
		return nil, fmt.Errorf("%w: unpack %s: %v", ErrInvalidTx, c.Type.String(), err)
	}
	return m, nil
}

// OwnerOfMessage extracts the owner address from a concrete contract
// message (used by devchain BuildUnsignedTx when opts.Owner is zero).
func OwnerOfMessage(msg proto.Message) (tron.Address, error) {
	var b []byte
	switch m := msg.(type) {
	case *core.TransferContract:
		b = m.OwnerAddress
	case *core.TransferAssetContract:
		b = m.OwnerAddress
	case *core.AccountCreateContract:
		b = m.OwnerAddress
	case *core.AccountUpdateContract:
		b = m.OwnerAddress
	case *core.AccountPermissionUpdateContract:
		b = m.OwnerAddress
	case *core.CreateSmartContract:
		b = m.OwnerAddress
	case *core.TriggerSmartContract:
		b = m.OwnerAddress
	case *core.FreezeBalanceV2Contract:
		b = m.OwnerAddress
	case *core.UnfreezeBalanceV2Contract:
		b = m.OwnerAddress
	case *core.WithdrawExpireUnfreezeContract:
		b = m.OwnerAddress
	case *core.CancelAllUnfreezeV2Contract:
		b = m.OwnerAddress
	case *core.DelegateResourceContract:
		b = m.OwnerAddress
	case *core.UnDelegateResourceContract:
		b = m.OwnerAddress
	case *core.FreezeBalanceContract:
		b = m.OwnerAddress
	case *core.UnfreezeBalanceContract:
		b = m.OwnerAddress
	case *core.VoteWitnessContract:
		b = m.OwnerAddress
	case *core.WithdrawBalanceContract:
		b = m.OwnerAddress
	case *core.WitnessCreateContract:
		b = m.OwnerAddress
	case *core.AssetIssueContract:
		b = m.OwnerAddress
	case *core.ProposalCreateContract:
		b = m.OwnerAddress
	case *core.ProposalApproveContract:
		b = m.OwnerAddress
	case *core.ProposalDeleteContract:
		b = m.OwnerAddress
	case *core.UpdateSettingContract:
		b = m.OwnerAddress
	case *core.UpdateEnergyLimitContract:
		b = m.OwnerAddress
	case *core.ClearABIContract:
		b = m.OwnerAddress
	case *core.ParticipateAssetIssueContract:
		b = m.OwnerAddress
	case *core.UnfreezeAssetContract:
		b = m.OwnerAddress
	case *core.UpdateAssetContract:
		b = m.OwnerAddress
	case *core.SetAccountIdContract:
		b = m.OwnerAddress
	case *core.WitnessUpdateContract:
		b = m.OwnerAddress
	default:
		return tron.Address{}, fmt.Errorf("%w: no owner in %T", ErrInvalidContract, msg)
	}
	return addrFromBytes(b)
}

type prechecked struct {
	tx       *core.Transaction
	txID     tron.TxID
	owner    tron.Address
	ctype    core.Transaction_Contract_ContractType
	msg      proto.Message
	contract *core.Transaction_Contract
	local    bool // built by this node, unsigned: see local.go
}

func (p *Processor) nowMs() int64 {
	if p.cfg.NowMs != nil {
		return p.cfg.NowMs()
	}
	return p.db.BlockTimestamp()
}

// ValidateTx runs the common pre-checks (shape, size, fee_limit,
// expiration against the processor clock, TAPOS ref_block unless
// skipped, and multi-signature permission validation). It mutates
// nothing. Devchain Broadcast admission uses it; ProcessAt re-runs it
// against the mining block timestamp.
func (p *Processor) ValidateTx(tx *core.Transaction) error {
	_, err := p.validateTx(tx, p.nowMs(), false)
	return err
}

func (p *Processor) validateTx(tx *core.Transaction, nowMs int64, local bool) (*prechecked, error) {
	if tx == nil || tx.RawData == nil {
		return nil, fmt.Errorf("%w: missing raw_data", ErrInvalidTx)
	}
	raw := tx.RawData
	if len(raw.Contract) != 1 {
		return nil, fmt.Errorf("%w: %d contracts, TRON allows exactly 1", ErrInvalidTx, len(raw.Contract))
	}
	size := proto.Size(tx)
	if local {
		size += LocalSignatureSize
	}
	if size > int(p.maxTxSize()) {
		return nil, fmt.Errorf("%w: transaction size %d > %d", ErrInvalidTx, size, p.maxTxSize())
	}
	c := raw.Contract[0]
	msg, err := unpackContract(c)
	if err != nil {
		return nil, err
	}
	owner, err := OwnerOfMessage(msg)
	if err != nil {
		return nil, err
	}
	if raw.FeeLimit < 0 || raw.FeeLimit > p.maxFeeLimit() {
		return nil, fmt.Errorf("%w: fee_limit %d out of [0,%d]", ErrInvalidTx, raw.FeeLimit, p.maxFeeLimit())
	}
	if raw.Expiration <= nowMs {
		return nil, fmt.Errorf("%w: expiration %d <= now %d", ErrExpiredTx, raw.Expiration, nowMs)
	}
	if !p.cfg.SkipRefBlockCheck {
		if err := p.checkRefBlock(raw); err != nil {
			return nil, err
		}
	}
	pre := &prechecked{tx: tx, txID: TxIDOf(tx), owner: owner, ctype: c.Type, msg: msg, contract: c, local: local}
	if err := p.validateSignatures(pre); err != nil {
		return nil, err
	}
	return pre, nil
}

func (p *Processor) checkRefBlock(raw *core.TransactionRaw) error {
	if len(raw.RefBlockBytes) != 2 || len(raw.RefBlockHash) != 8 {
		return fmt.Errorf("%w: ref_block_bytes/hash lengths %d/%d", ErrBadRefBlock, len(raw.RefBlockBytes), len(raw.RefBlockHash))
	}
	for id := range p.refBlocks {
		if id[6] == raw.RefBlockBytes[0] && id[7] == raw.RefBlockBytes[1] &&
			string(id[8:16]) == string(raw.RefBlockHash) {
			return nil
		}
	}
	// Fork-anchor / pre-genesis convenience: a reference to the current
	// StateDB block context is also accepted when it was never
	// registered explicitly (e.g. standalone processor over a fork DB).
	cur := state.Hash(p.db.BlockHash(p.db.BlockNumber()))
	if len(p.refBlocks) == 0 && p.db.BlockNumber() > 0 {
		if cur[6] == raw.RefBlockBytes[0] && cur[7] == raw.RefBlockBytes[1] &&
			string(cur[8:16]) == string(raw.RefBlockHash) {
			return nil
		}
	}
	return fmt.Errorf("%w: bytes %x hash %x not in reference window (%d blocks)", ErrBadRefBlock, raw.RefBlockBytes, raw.RefBlockHash, len(p.refBlocks))
}

func defaultOwnerPerm(owner tron.Address) *state.PermissionExt {
	return &state.PermissionExt{
		Type: 0, ID: 0, Name: "owner", Threshold: 1,
		Keys: []state.PermissionKeyExt{{Address: toTronAddr(owner), Weight: 1}},
	}
}

func defaultActivePerm(owner tron.Address) *state.PermissionExt {
	ops := make([]byte, 32)
	for i := range ops {
		ops[i] = 0xff
	}
	return &state.PermissionExt{
		Type: 2, ID: 2, Name: "active", Threshold: 1, Operations: ops,
		Keys: []state.PermissionKeyExt{{Address: toTronAddr(owner), Weight: 1}},
	}
}

// permissionFor selects the signing permission for permID, mirroring
// java-tron TransactionCapsule.validateSignature: absent accounts get
// synthesized default owner/active permissions; witness permission
// (id 1) is rejected for normal transactions.
func (p *Processor) permissionFor(owner tron.Address, permID int32) (*state.PermissionExt, error) {
	if permID == 1 {
		return nil, fmt.Errorf("%w: witness permission cannot sign normal transactions", ErrPermission)
	}
	if permID < 0 {
		return nil, fmt.Errorf("%w: negative permission_id %d", ErrPermission, permID)
	}
	perms, ok := p.db.GetPermissions(toTronAddr(owner))
	if permID == 0 {
		if ok && perms.Owner != nil {
			return perms.Owner, nil
		}
		return defaultOwnerPerm(owner), nil
	}
	// Active permission.
	if ok {
		for i := range perms.Active {
			if perms.Active[i].ID == permID {
				return &perms.Active[i], nil
			}
		}
		return nil, fmt.Errorf("%w: active permission %d not found", ErrPermission, permID)
	}
	if permID == 2 {
		return defaultActivePerm(owner), nil
	}
	return nil, fmt.Errorf("%w: active permission %d not found", ErrPermission, permID)
}

func operationAllowed(ops []byte, ct core.Transaction_Contract_ContractType) bool {
	t := int32(ct)
	idx := t / 8
	if idx < 0 || int(idx) >= len(ops) {
		return false
	}
	return ops[idx]&(1<<uint(t%8)) != 0
}

func (p *Processor) validateSignatures(pre *prechecked) error {
	raw := pre.tx.RawData
	permID := pre.contract.PermissionId
	perm, err := p.permissionFor(pre.owner, permID)
	if err != nil {
		return err
	}
	if permID != 0 {
		if perm.Type != 2 {
			return fmt.Errorf("%w: permission %d type %d is not Active", ErrPermission, permID, perm.Type)
		}
		if !operationAllowed(perm.Operations, pre.ctype) {
			return fmt.Errorf("%w: permission %d operations deny %s", ErrPermission, permID, pre.ctype.String())
		}
	}
	sigs := pre.tx.Signature
	if pre.local {
		if len(sigs) != 0 {
			return fmt.Errorf("%w: a local transaction carries no signature", ErrBadSignature)
		}
		return nil
	}
	if len(sigs) == 0 {
		return fmt.Errorf("%w: no signatures", ErrBadSignature)
	}
	if len(sigs) > len(perm.Keys) {
		return fmt.Errorf("%w: %d signatures > %d permission keys", ErrBadSignature, len(sigs), len(perm.Keys))
	}
	weights := make(map[tron.Address]int64, len(perm.Keys))
	for _, k := range perm.Keys {
		weights[toPubAddr(k.Address)] = k.Weight
	}
	seen := make(map[tron.Address]struct{}, len(sigs))
	var total int64
	hash := tron.Hash(pre.txID)
	for _, sig := range sigs {
		if len(sig) < 65 || len(sig) > 68 {
			return fmt.Errorf("%w: signature length %d, want 65..68", ErrBadSignature, len(sig))
		}
		signer, err := pkgcrypto.RecoverAddress(hash, sig[:65])
		if err != nil {
			return fmt.Errorf("%w: %v", ErrBadSignature, err)
		}
		if _, dup := seen[signer]; dup {
			return fmt.Errorf("%w: signer %s signed twice", ErrBadSignature, signer.Base58())
		}
		seen[signer] = struct{}{}
		w, ok := weights[signer]
		if !ok {
			return fmt.Errorf("%w: signer %s not in permission %d", ErrPermission, signer.Base58(), permID)
		}
		total += w
	}
	if len(raw.Auths) > 0 {
		// Auths (pre-approved list) are advisory in java-tron ordering;
		// weight from signatures alone is authoritative here.
		_ = raw.Auths
	}
	if total < perm.Threshold {
		return fmt.Errorf("%w: weight %d < threshold %d", ErrPermission, total, perm.Threshold)
	}
	return nil
}

// --- process entry points ---

// Process validates and executes a transaction at the StateDB's
// current block context.
func (p *Processor) Process(tx *core.Transaction) (*core.TransactionInfo, *core.Transaction_Result, error) {
	return p.ProcessAt(tx, p.db.BlockTimestamp(), int64(p.db.BlockNumber()))
}

// ProcessAt validates and executes tx as if included in the block
// (blockTsMs, blockNum). nowMs for expiration/ref checks is blockTsMs.
// On hard failure it returns a nil info/ret and a non-nil error (the
// transaction must not be mined). On VM soft failure it returns a
// FAILED info/ret receipt and a nil error.
func (p *Processor) ProcessAt(tx *core.Transaction, blockTsMs int64, blockNum int64) (*core.TransactionInfo, *core.Transaction_Result, error) {
	return p.processAt(tx, blockTsMs, blockNum, false)
}

func (p *Processor) processAt(tx *core.Transaction, blockTsMs int64, blockNum int64, local bool) (*core.TransactionInfo, *core.Transaction_Result, error) {
	pre, err := p.validateTx(tx, blockTsMs, local)
	if err != nil {
		return nil, nil, err
	}
	plan := p.computeFeePlan(pre)
	if err := p.validateContract(pre, plan); err != nil {
		return nil, nil, err
	}
	db := p.db
	db.BeginTx(state.Hash(pre.txID), blockTsMs)
	snap := db.Snapshot()
	// Pre-actuator fees: bandwidth burn/stake, multi-sign, memo.
	p.db.AddBalance(toTronAddr(pre.owner), -(plan.netFee + plan.multiFee + plan.memoFee))
	if plan.netUsage > 0 {
		p.consumeBandwidth(pre.owner, plan.netUsage)
	}
	outcome, err := p.executeContract(pre, plan)
	if err != nil {
		db.RevertToSnapshot(snap)
		db.EndTx()
		db.ClearError()
		return nil, nil, err
	}
	if serr := db.Error(); serr != nil {
		db.RevertToSnapshot(snap)
		db.EndTx()
		db.ClearError()
		return nil, nil, fmt.Errorf("%w: %v", ErrStateError, serr)
	}
	logs := outcome.logs
	_ = logs
	db.EndTx()
	db.ClearError()
	totalFee := plan.netFee + plan.multiFee + plan.memoFee + outcome.fee + outcome.energyFeeBurn
	info := &core.TransactionInfo{
		Id:                     pre.txID.Bytes(),
		Fee:                    totalFee,
		BlockNumber:            blockNum,
		BlockTimeStamp:         blockTsMs,
		ContractResult:         outcome.contractResults,
		ContractAddress:        outcome.contractAddress,
		Result:                 core.TransactionInfoCode(outcome.resultCode),
		ResMessage:             outcome.resMessage,
		AssetIssueID:           outcome.assetIssueID,
		WithdrawAmount:         outcome.withdrawAmount,
		UnfreezeAmount:         outcome.unfreezeAmount,
		WithdrawExpireAmount:   outcome.withdrawExpireAmount,
		CancelUnfreezeV2Amount: outcome.cancelUnfreeze,
		Log:                    outcome.logs,
		Receipt: &core.ResourceReceipt{
			EnergyUsage:        outcome.energyUsage,
			EnergyFee:          outcome.energyFeeBurn,
			OriginEnergyUsage:  outcome.originEnergyUsage,
			EnergyUsageTotal:   outcome.energyUsage + outcome.originEnergyUsage,
			NetUsage:           plan.netUsage,
			NetFee:             plan.netFee,
			Result:             outcome.contractResult,
			EnergyPenaltyTotal: outcome.energyPenalty,
		},
	}
	ret := &core.Transaction_Result{
		Fee:                    totalFee,
		Ret:                    outcome.resultCode,
		ContractRet:            outcome.contractResult,
		AssetIssueID:           outcome.assetIssueID,
		WithdrawAmount:         outcome.withdrawAmount,
		UnfreezeAmount:         outcome.unfreezeAmount,
		WithdrawExpireAmount:   outcome.withdrawExpireAmount,
		CancelUnfreezeV2Amount: outcome.cancelUnfreeze,
	}
	return info, ret, nil
}
