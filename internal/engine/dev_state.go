package engine

import (
	"context"
	"sort"
	"strconv"

	"github.com/kslamph/gotron/internal/actuator"
	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/state"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/encoding/protojson"
)

const (
	resourceBandwidth = 0
	resourceEnergy    = 1
	sunPerTRX         = 1_000_000
	// java-tron's brokerage when a witness never set one.
	defaultBrokerage = 20
	// First TRC-10 ID; the actuator assigns them sequentially.
	firstAssetID = 1_000_001
)

func stateAddr(a tron.Address) state.TronAddr { return state.TronAddr(a) }

func query[T any](d *DevBackend, ctx context.Context, fn func() (T, error)) (T, error) {
	var out T
	err := d.locked(ctx, func() (err error) {
		out, err = fn()
		return err
	})
	if err != nil {
		var zero T
		return zero, err
	}
	return out, nil
}

// account returns the stored account. Call with d.mu held.
func (d *DevBackend) account(addr tron.Address) (*core.Account, error) {
	a := d.db.ExportAccountProto(stateAddr(addr))
	if a == nil {
		return nil, notFound("account %s", addr.Base58())
	}
	return a, nil
}

func (d *DevBackend) param(def int64, keys ...string) int64 {
	params := d.db.ChainParameters()
	for _, k := range keys {
		if v, ok := params[k]; ok {
			return v
		}
	}
	return def
}

func hasAnyParam(params map[string]int64, keys ...string) bool {
	for _, k := range keys {
		if _, ok := params[k]; ok {
			return true
		}
	}
	return false
}

// GetAccount returns an account. No historical state is kept, so solid reads
// are refused while solidity trails the head.
func (d *DevBackend) GetAccount(ctx context.Context, addr tron.Address, solid bool) (*core.Account, error) {
	return query(d, ctx, func() (*core.Account, error) {
		if err := d.checkSolidState(solid); err != nil {
			return nil, err
		}
		return d.account(addr)
	})
}

// GetAccountByID returns the account holding id. A fork knows only the ids set
// on it.
func (d *DevBackend) GetAccountByID(ctx context.Context, id []byte, solid bool) (*core.Account, error) {
	return query(d, ctx, func() (*core.Account, error) {
		if err := d.checkSolidState(solid); err != nil {
			return nil, err
		}
		addr, ok := d.db.AccountByID(id)
		if !ok {
			if err := d.localOnly("account ids"); err != nil {
				return nil, err
			}
			return nil, notFound("account id %q", id)
		}
		return d.account(tron.Address(addr))
	})
}

func (d *DevBackend) checkSolidState(solid bool) error {
	if solid && int64(d.chain.SolidHeight()) < d.headHeight() {
		return notFound("solid state is unavailable while blocks are unsolidified")
	}
	return nil
}

// ChainParameters lists the chain parameters in key order. Parameters
// the actuator charges with built-in defaults are reported at those
// defaults when unset — java-tron always reports its full dynamic
// property set, and priced-read clients (GetEnergyPrices /
// GetBandwidthPrices / GetMemoFee, ChainParamsOf-style fee reads)
// treat a missing entry as bad metadata rather than a zero price.
func (d *DevBackend) ChainParameters(ctx context.Context) ([]*core.ChainParameters_ChainParameter, error) {
	return query(d, ctx, func() ([]*core.ChainParameters_ChainParameter, error) {
		return d.chainParameters(), nil
	})
}

// PriceHistory holds only the current price, stamped with the head's time.
func (d *DevBackend) PriceHistory(ctx context.Context, kind backend.PriceKind, solid bool) (string, error) {
	return query(d, ctx, func() (string, error) {
		if err := d.checkSolidState(solid); err != nil {
			return "", err
		}
		return backend.FormatPrices(d.chainParameters(), kind.ParamKeys(), func() (*core.Block, error) {
			return d.NowBlock(ctx, false) // does not take d.mu
		})
	})
}

// chainParameters is ChainParameters with d.mu held.
func (d *DevBackend) chainParameters() []*core.ChainParameters_ChainParameter {
	params := d.db.ChainParameters()
	if _, ok := params["getEnergyFee"]; !ok {
		params["getEnergyFee"] = d.energyFee()
	}
	// Bandwidth per-byte fee: the actuator's transactionFee default.
	if !hasAnyParam(params, "getBandwidthFee", "bandwidthFee", "getTransactionFee") {
		params["getTransactionFee"] = d.param(1000, "TRANSACTION_FEE", "transactionFee", "getTransactionFee")
	}
	if !hasAnyParam(params, "getMemoFee", "memoFee", "MEMO_FEE") {
		params["getMemoFee"] = d.param(1000, "MEMO_FEE", "memoFee", "getMemoFee")
	}
	if !hasAnyParam(params, "getUpdateAccountPermissionFee", "UPDATE_ACCOUNT_PERMISSION_FEE", "updateAccountPermissionFee") {
		params["getUpdateAccountPermissionFee"] = d.param(100_000_000, "UPDATE_ACCOUNT_PERMISSION_FEE", "updateAccountPermissionFee", "getUpdateAccountPermissionFee")
	}
	if !hasAnyParam(params, "getMultiSignFee", "MULTI_SIGN_FEE", "multiSignFee") {
		params["getMultiSignFee"] = d.param(1_000_000, "MULTI_SIGN_FEE", "multiSignFee", "getMultiSignFee")
	}
	if !hasAnyParam(params, "getUnfreezeDelayDays", "unfreezeDelayDays", "UNFREEZE_DELAY_DAYS") {
		params["getUnfreezeDelayDays"] = d.param(14, "unfreezeDelayDays", "getUnfreezeDelayDays", "UNFREEZE_DELAY_DAYS")
	}
	keys := make([]string, 0, len(params))
	for k := range params {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]*core.ChainParameters_ChainParameter, len(keys))
	for i, k := range keys {
		out[i] = &core.ChainParameters_ChainParameter{Key: k, Value: params[k]}
	}
	return out
}

// energyFee mirrors the actuator's price of one energy unit.
func (d *DevBackend) energyFee() int64 {
	if v := d.param(0, "energyFee", "ENERGY_FEE", "getEnergyFee"); v > 0 {
		return v
	}
	if v := d.db.EnergyFee(); v > 0 {
		return v
	}
	return 100
}

type resources struct {
	netLimit, netUsed, energyLimit, energyUsed int64
}

// resources follows the actuator's per-TRX model, so limits match what is
// charged.
func (d *DevBackend) resources(addr tron.Address, a *core.Account) resources {
	s := stateAddr(addr)
	return resources{
		netLimit:    d.db.TotalResource(s, resourceBandwidth) / sunPerTRX * d.param(1000, "bandwidthPerTRX", "BANDWIDTH_PER_TRX"),
		netUsed:     a.GetNetUsage(),
		energyLimit: d.db.TotalResource(s, resourceEnergy) / sunPerTRX * d.param(100, "energyPerTRX", "ENERGY_PER_TRX"),
		energyUsed:  a.GetAccountResource().GetEnergyUsage(),
	}
}

// GetAccountResource reports staked bandwidth and energy.
func (d *DevBackend) GetAccountResource(ctx context.Context, addr tron.Address) (*api.AccountResourceMessage, error) {
	return query(d, ctx, func() (*api.AccountResourceMessage, error) {
		a, err := d.account(addr)
		if err != nil {
			return nil, err
		}
		r := d.resources(addr, a)
		var votes int64
		for _, v := range a.GetVotes() {
			votes += v.GetVoteCount()
		}
		net, energy, _ := d.db.TotalWeights()
		s := stateAddr(addr)
		return &api.AccountResourceMessage{
			NetLimit: r.netLimit, NetUsed: r.netUsed,
			EnergyLimit: r.energyLimit, EnergyUsed: r.energyUsed,
			TronPowerUsed:  votes,
			TronPowerLimit: (d.db.TotalResource(s, resourceBandwidth) + d.db.TotalResource(s, resourceEnergy)) / sunPerTRX,
			TotalNetWeight: net, TotalEnergyWeight: energy,
		}, nil
	})
}

// GetAccountNet reports staked bandwidth.
func (d *DevBackend) GetAccountNet(ctx context.Context, addr tron.Address) (*api.AccountNetMessage, error) {
	return query(d, ctx, func() (*api.AccountNetMessage, error) {
		a, err := d.account(addr)
		if err != nil {
			return nil, err
		}
		r := d.resources(addr, a)
		return &api.AccountNetMessage{NetLimit: r.netLimit, NetUsed: r.netUsed}, nil
	})
}

// GetDelegatedResourceV2 returns the Stake 2.0 delegation from -> to.
func (d *DevBackend) GetDelegatedResourceV2(ctx context.Context, from, to tron.Address, solid bool) (*api.DelegatedResourceList, error) {
	return query(d, ctx, func() (*api.DelegatedResourceList, error) {
		if err := d.checkSolidState(solid); err != nil {
			return nil, err
		}
		if d.mode == backend.ModeFork {
			if _, _, ok := d.db.DelegationV2Of(stateAddr(from), stateAddr(to)); !ok {
				return nil, d.localOnly("delegations")
			}
		}
		// java getDelegatedResourceV2: the unlocked entry, then the locked
		// one with its expiries, each only if non-empty.
		out := &api.DelegatedResourceList{}
		unlocked, locked, _ := d.db.DelegationV2Records(stateAddr(from), stateAddr(to))
		for _, r := range []state.DelegationAmounts{unlocked, locked} {
			if r == (state.DelegationAmounts{}) {
				continue
			}
			out.DelegatedResource = append(out.DelegatedResource, &core.DelegatedResource{
				From: from.Bytes(), To: to.Bytes(),
				FrozenBalanceForBandwidth: r.Bandwidth, FrozenBalanceForEnergy: r.Energy,
				ExpireTimeForBandwidth: r.ExpireBandwidth, ExpireTimeForEnergy: r.ExpireEnergy,
			})
		}
		return out, nil
	})
}

// forEachTx visits successful mined transactions in order. The state has no
// enumerators, so listings are derived from the chain, which Revert rewinds.
func (d *DevBackend) forEachTx(ctx context.Context, fn func(contract *core.Transaction_Contract)) error {
	return d.forEachBlock(ctx, func(b *core.Block) {
		for _, tx := range b.GetTransactions() {
			if c := tx.GetRawData().GetContract(); len(c) == 1 {
				fn(c[0])
			}
		}
	})
}

func (d *DevBackend) forEachBlock(ctx context.Context, fn func(*core.Block)) error {
	for n, head := d.first, d.headHeight(); n <= head; n++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		b, err := d.chain.BlockByNum(uint64(n))
		if err != nil {
			return err
		}
		fn(b)
	}
	return nil
}

// GetDelegatedResourceAccountIndexV2 lists delegation counterparties.
func (d *DevBackend) GetDelegatedResourceAccountIndexV2(ctx context.Context, addr tron.Address, solid bool) (*core.DelegatedResourceAccountIndex, error) {
	if err := d.localOnly("delegation indexes"); err != nil {
		return nil, err
	}
	return query(d, ctx, func() (*core.DelegatedResourceAccountIndex, error) {
		if err := d.checkSolidState(solid); err != nil {
			return nil, err
		}
		out := &core.DelegatedResourceAccountIndex{Account: addr.Bytes()}
		seen := map[[2]tron.Address]bool{}
		err := d.forEachTx(ctx, func(c *core.Transaction_Contract) {
			m := new(core.DelegateResourceContract)
			if c.GetType() != core.Transaction_Contract_DelegateResourceContract || c.GetParameter().UnmarshalTo(m) != nil {
				return
			}
			from, err1 := tron.AddressFromBytes(m.GetOwnerAddress())
			to, err2 := tron.AddressFromBytes(m.GetReceiverAddress())
			if err1 != nil || err2 != nil || from != addr && to != addr || seen[[2]tron.Address{from, to}] {
				return
			}
			seen[[2]tron.Address{from, to}] = true
			if bw, energy, ok := d.db.DelegationV2Of(stateAddr(from), stateAddr(to)); !ok || bw == 0 && energy == 0 {
				return
			}
			if from == addr {
				out.ToAccounts = append(out.ToAccounts, to.Bytes())
			} else {
				out.FromAccounts = append(out.FromAccounts, from.Bytes())
			}
		})
		return out, err
	})
}

// GetCanDelegatedMaxSize returns the delegatable stake in SUN.
func (d *DevBackend) GetCanDelegatedMaxSize(ctx context.Context, addr tron.Address, resourceType int32, solid bool) (int64, error) {
	if resourceType != resourceBandwidth && resourceType != resourceEnergy {
		return 0, backend.Errorf(backend.ErrInvalidArgument, "resource type %d", resourceType)
	}
	return query(d, ctx, func() (int64, error) {
		if err := d.checkSolidState(solid); err != nil {
			return 0, err
		}
		if _, err := d.account(addr); err != nil {
			return 0, err
		}
		return d.db.DelegatableResource(stateAddr(addr), int64(resourceType)), nil
	})
}

// GetAvailableUnfreezeCount returns the free unfreeze slots.
func (d *DevBackend) GetAvailableUnfreezeCount(ctx context.Context, addr tron.Address, solid bool) (int64, error) {
	return query(d, ctx, func() (int64, error) {
		if err := d.checkSolidState(solid); err != nil {
			return 0, err
		}
		if _, err := d.account(addr); err != nil {
			return 0, err
		}
		return d.db.AvailableUnfreezeV2Size(stateAddr(addr)), nil
	})
}

// GetCanWithdrawUnfreezeAmount returns the SUN withdrawable at timestampMs
// (0 = the chain clock).
func (d *DevBackend) GetCanWithdrawUnfreezeAmount(ctx context.Context, addr tron.Address, timestampMs int64, solid bool) (int64, error) {
	return query(d, ctx, func() (int64, error) {
		if err := d.checkSolidState(solid); err != nil {
			return 0, err
		}
		if _, err := d.account(addr); err != nil {
			return 0, err
		}
		if timestampMs <= 0 {
			timestampMs = d.chain.ClockMs()
		}
		return d.db.ExpireUnfreezeBalanceV2(stateAddr(addr), timestampMs), nil
	})
}

// contract builds the deployment record. Call with d.mu held.
func (d *DevBackend) contract(addr tron.Address) (*core.SmartContract, error) {
	s := stateAddr(addr)
	var sc *core.SmartContract
	if d.db.IsContract(s) {
		sc = d.db.ExportSmartContractProto(s)
	}
	if sc == nil {
		return nil, notFound("contract %s", addr.Base58())
	}
	if d.db.ABICleared(s) {
		// java stores an empty ABI in AbiStore.
		sc.Abi = &core.SmartContract_ABI{}
		return sc, nil
	}
	// The state export omits the ABI: take it from the local deployment
	// transaction, else from the remote record.
	if len(sc.TrxHash) == len(tron.TxID{}) {
		if tx, ok := d.chain.TransactionByID(tron.TxID(sc.TrxHash)); ok {
			m := new(core.CreateSmartContract)
			if c := tx.GetRawData().GetContract(); len(c) == 1 && c[0].GetParameter().UnmarshalTo(m) == nil {
				sc.Abi = m.GetNewContract().GetAbi()
				return sc, nil
			}
		}
	}
	if raw := d.db.ContractABIRaw(s); len(raw) > 0 {
		abi := new(core.SmartContract_ABI)
		if (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(raw, abi) == nil {
			sc.Abi = abi
		}
	}
	return sc, nil
}

// GetContract returns a deployment record.
func (d *DevBackend) GetContract(ctx context.Context, addr tron.Address) (*core.SmartContract, error) {
	return query(d, ctx, func() (*core.SmartContract, error) { return d.contract(addr) })
}

// GetContractInfo adds the runtime code.
func (d *DevBackend) GetContractInfo(ctx context.Context, addr tron.Address) (*core.SmartContractDataWrapper, error) {
	return query(d, ctx, func() (*core.SmartContractDataWrapper, error) {
		sc, err := d.contract(addr)
		if err != nil {
			return nil, err
		}
		return &core.SmartContractDataWrapper{SmartContract: sc, Runtimecode: d.db.GetCode(stateAddr(addr))}, nil
	})
}

// GetStorageAt returns a storage word of a contract.
func (d *DevBackend) GetStorageAt(ctx context.Context, addr tron.Address, slot tron.Hash) (tron.Hash, error) {
	return query(d, ctx, func() (tron.Hash, error) {
		s := stateAddr(addr)
		if !d.db.IsContract(s) {
			return tron.Hash{}, notFound("contract %s", addr.Base58())
		}
		v, _ := d.db.GetState(s, state.Hash(slot))
		return tron.Hash(v), nil
	})
}

// GetAssetIssueByID returns a TRC-10 token.
func (d *DevBackend) GetAssetIssueByID(ctx context.Context, id string, solid bool) (*core.AssetIssueContract, error) {
	n, err := strconv.ParseInt(id, 10, 64)
	if err != nil {
		return nil, backend.Errorf(backend.ErrInvalidArgument, "asset id %q", id)
	}
	return query(d, ctx, func() (*core.AssetIssueContract, error) {
		if err := d.checkSolidState(solid); err != nil {
			return nil, err
		}
		a, ok := d.db.ExportAssetIssueProto(n)
		if !ok {
			return nil, notFound("asset %s", id)
		}
		return a, nil
	})
}

// ListAssetIssues lists the TRC-10 tokens issued on a devnet.
func (d *DevBackend) ListAssetIssues(ctx context.Context, solid bool) ([]*core.AssetIssueContract, error) {
	if err := d.localOnly("asset lists"); err != nil {
		return nil, err
	}
	return query(d, ctx, func() ([]*core.AssetIssueContract, error) {
		if err := d.checkSolidState(solid); err != nil {
			return nil, err
		}
		out := []*core.AssetIssueContract{}
		for id := int64(firstAssetID); ; id++ {
			a, ok := d.db.ExportAssetIssueProto(id)
			if !ok {
				return out, nil
			}
			out = append(out, a)
		}
	})
}

type witnessURL struct{ owner, url []byte }

// witnessURLOf returns the URL a WitnessCreate or WitnessUpdate contract sets.
func witnessURLOf(c *core.Transaction_Contract) (witnessURL, bool) {
	switch c.GetType() {
	case core.Transaction_Contract_WitnessCreateContract:
		m := new(core.WitnessCreateContract)
		if c.GetParameter().UnmarshalTo(m) == nil {
			return witnessURL{m.GetOwnerAddress(), m.GetUrl()}, true
		}
	case core.Transaction_Contract_WitnessUpdateContract:
		m := new(core.WitnessUpdateContract)
		if c.GetParameter().UnmarshalTo(m) == nil {
			return witnessURL{m.GetOwnerAddress(), m.GetUpdateUrl()}, true
		}
	}
	return witnessURL{}, false
}

// ListWitnesses lists the dev witness and locally created ones.
func (d *DevBackend) ListWitnesses(ctx context.Context, solid bool) ([]*core.Witness, error) {
	if err := d.localOnly("witness lists"); err != nil {
		return nil, err
	}
	return query(d, ctx, func() ([]*core.Witness, error) {
		if err := d.checkSolidState(solid); err != nil {
			return nil, err
		}
		urls := map[tron.Address]string{d.witness: ""}
		order := []tron.Address{d.witness}
		var changes []witnessURL
		err := d.forEachBlock(ctx, func(b *core.Block) {
			// Signers from before a change of witness key.
			a, err := tron.AddressFromBytes(b.GetBlockHeader().GetRawData().GetWitnessAddress())
			if _, ok := urls[a]; err == nil && !ok {
				urls[a] = ""
				order = append(order, a)
			}
			for _, tx := range b.GetTransactions() {
				c := tx.GetRawData().GetContract()
				if len(c) != 1 {
					continue
				}
				if u, ok := witnessURLOf(c[0]); ok {
					changes = append(changes, u)
				}
			}
		})
		if err != nil {
			return nil, err
		}
		for _, u := range changes {
			a, err := tron.AddressFromBytes(u.owner)
			if err != nil {
				continue
			}
			if _, ok := urls[a]; !ok {
				order = append(order, a)
			}
			urls[a] = string(u.url)
		}
		out := []*core.Witness{}
		for _, a := range order {
			if !d.db.IsSRCandidate(stateAddr(a)) {
				continue // the transaction failed
			}
			out = append(out, &core.Witness{
				Address: a.Bytes(), Url: urls[a], IsJobs: a == d.witness,
				VoteCount: d.db.ReceivedVoteCount(stateAddr(a)),
			})
		}
		return out, nil
	})
}

func proposalProto(p actuator.Proposal) *core.Proposal {
	out := &core.Proposal{
		ProposalId: p.ID, ProposerAddress: p.Proposer.Bytes(), Parameters: p.Params,
		State: core.Proposal_PENDING,
	}
	switch {
	case p.Applied:
		out.State = core.Proposal_APPROVED
	case p.Deleted:
		out.State = core.Proposal_CANCELED
	}
	for a := range p.Approvals {
		out.Approvals = append(out.Approvals, a.Bytes())
	}
	sort.Slice(out.Approvals, func(i, j int) bool { return string(out.Approvals[i]) < string(out.Approvals[j]) })
	return out
}

// ListProposals lists the proposals made on a devnet.
func (d *DevBackend) ListProposals(ctx context.Context) ([]*core.Proposal, error) {
	if err := d.localOnly("proposals"); err != nil {
		return nil, err
	}
	return query(d, ctx, func() ([]*core.Proposal, error) {
		all := d.proc.SnapshotProposals().Proposals
		out := make([]*core.Proposal, 0, len(all))
		for _, p := range all {
			out = append(out, proposalProto(p))
		}
		sort.Slice(out, func(i, j int) bool { return out[i].ProposalId < out[j].ProposalId })
		return out, nil
	})
}

// GetProposalByID returns a locally made proposal.
func (d *DevBackend) GetProposalByID(ctx context.Context, id int64) (*core.Proposal, error) {
	return query(d, ctx, func() (*core.Proposal, error) {
		p, ok := d.proc.SnapshotProposals().Proposals[id]
		if !ok {
			if err := d.localOnly("proposals"); err != nil {
				return nil, err
			}
			return nil, notFound("proposal %d", id)
		}
		return proposalProto(p), nil
	})
}

// GetReward returns the unwithdrawn reward.
func (d *DevBackend) GetReward(ctx context.Context, addr tron.Address, solid bool) (int64, error) {
	return query(d, ctx, func() (int64, error) {
		if err := d.checkSolidState(solid); err != nil {
			return 0, err
		}
		return d.db.RewardBalance(stateAddr(addr)), nil
	})
}

// GetBrokerage returns java-tron's default: no dev-chain contract changes it.
func (d *DevBackend) GetBrokerage(ctx context.Context, _ tron.Address, solid bool) (int64, error) {
	if err := d.localOnly("brokerage"); err != nil {
		return 0, err
	}
	return query(d, ctx, func() (int64, error) {
		if err := d.checkSolidState(solid); err != nil {
			return 0, err
		}
		return defaultBrokerage, nil
	})
}
