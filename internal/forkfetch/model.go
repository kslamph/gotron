package forkfetch

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"maps"
	"slices"
)

// The models follow java-tron's protobuf JSON: omitted fields are proto defaults
// (zero numbers, "Normal" account type, BANDWIDTH resource type).

// Int64Map decodes java-tron's [{"key":k,"value":v}] rendering of proto maps.
type Int64Map map[string]int64

func (m *Int64Map) UnmarshalJSON(data []byte) error {
	var entries []struct {
		Key   string `json:"key"`
		Value int64  `json:"value"`
	}
	if err := json.Unmarshal(data, &entries); err != nil {
		return err
	}
	out := make(Int64Map, len(entries))
	for _, e := range entries {
		out[e.Key] = e.Value
	}
	*m = out
	return nil
}

type Frozen struct {
	FrozenBalance int64 `json:"frozen_balance"`
	ExpireTime    int64 `json:"expire_time"`
}

// FreezeV2 is a Stake 2.0 frozen amount. Type "" means BANDWIDTH.
type FreezeV2 struct {
	Type   string `json:"type"`
	Amount int64  `json:"amount"`
}

type UnfreezeV2 struct {
	Type       string `json:"type"`
	Amount     int64  `json:"unfreeze_amount"`
	ExpireTime int64  `json:"unfreeze_expire_time"`
}

type Vote struct {
	Address Address `json:"vote_address"`
	Count   int64   `json:"vote_count"`
}

type PermissionKey struct {
	Address Address `json:"address"`
	Weight  int64   `json:"weight"`
}

type Permission struct {
	Type       string          `json:"type"` // "" Owner, "Witness", "Active"
	ID         int32           `json:"id"`
	Name       string          `json:"permission_name"`
	Threshold  int64           `json:"threshold"`
	ParentID   int32           `json:"parent_id"`
	Operations HexBytes        `json:"operations"`
	Keys       []PermissionKey `json:"keys"`
}

// AccountResource holds energy state. LatestConsumeTimeForEnergy is in ms, see Account.
type AccountResource struct {
	EnergyUsage                int64  `json:"energy_usage"`
	FrozenForEnergy            Frozen `json:"frozen_balance_for_energy"`
	LatestConsumeTimeForEnergy int64  `json:"latest_consume_time_for_energy"`
	AcquiredDelegatedV1        int64  `json:"acquired_delegated_frozen_balance_for_energy"`
	DelegatedV1                int64  `json:"delegated_frozen_balance_for_energy"`
	DelegatedV2                int64  `json:"delegated_frozenV2_balance_for_energy"`
	AcquiredDelegatedV2        int64  `json:"acquired_delegated_frozenV2_balance_for_energy"`
	EnergyWindowSize           int64  `json:"energy_window_size"`
	EnergyWindowOptimized      bool   `json:"energy_window_optimized"`
}

// Account is /wallet/getaccount's view, which is not the raw stored record:
// java-tron has already decayed the usage counters (and resized the windows) to
// the head at fetch time, without advancing latest_consume_*, which it converts
// from slot numbers into milliseconds (genesisTimestamp + 3000*slot). Decaying
// the usage again from those times would count the decay twice.
type Account struct {
	Address   Address  `json:"address"`
	Type      string   `json:"type"` // "" Normal, "AssetIssue", "Contract"
	Name      HexBytes `json:"account_name"`
	AccountID HexBytes `json:"account_id"`
	Balance   int64    `json:"balance"`
	Asset     Int64Map `json:"asset"`
	AssetV2   Int64Map `json:"assetV2"` // TRC-10 balances by token id

	CreateTime          int64 `json:"create_time"`
	LatestOperationTime int64 `json:"latest_opration_time"` // sic
	Allowance           int64 `json:"allowance"`
	LatestWithdrawTime  int64 `json:"latest_withdraw_time"`
	IsWitness           bool  `json:"is_witness"`
	IsCommittee         bool  `json:"is_committee"`

	NetUsage              int64 `json:"net_usage"`
	FreeNetUsage          int64 `json:"free_net_usage"`
	LatestConsumeTime     int64 `json:"latest_consume_time"`
	LatestConsumeFreeTime int64 `json:"latest_consume_free_time"`
	NetWindowSize         int64 `json:"net_window_size"`
	NetWindowOptimized    bool  `json:"net_window_optimized"`

	FrozenV1                     []Frozen        `json:"frozen"`
	AcquiredDelegatedBandwidthV1 int64           `json:"acquired_delegated_frozen_balance_for_bandwidth"`
	DelegatedBandwidthV1         int64           `json:"delegated_frozen_balance_for_bandwidth"`
	FrozenV2                     []FreezeV2      `json:"frozenV2"`
	UnfrozenV2                   []UnfreezeV2    `json:"unfrozenV2"`
	DelegatedBandwidthV2         int64           `json:"delegated_frozenV2_balance_for_bandwidth"`
	AcquiredDelegatedBandwidthV2 int64           `json:"acquired_delegated_frozenV2_balance_for_bandwidth"`
	Votes                        []Vote          `json:"votes"`
	Resource                     AccountResource `json:"account_resource"`

	OwnerPermission   *Permission  `json:"owner_permission"`
	WitnessPermission *Permission  `json:"witness_permission"`
	ActivePermissions []Permission `json:"active_permission"`

	// Raw is the untouched upstream JSON, for fields not modelled here.
	Raw json.RawMessage `json:"-"`
}

// ContractState is the dynamic-energy-model state, caught up to the current cycle.
type ContractState struct {
	EnergyUsage  int64 `json:"energy_usage"`
	EnergyFactor int64 `json:"energy_factor"`
	UpdateCycle  int64 `json:"update_cycle"`
}

// Contract is /wallet/getcontractinfo. CreationCode is the deploy-time init code;
// RuntimeCode is what the TVM executes.
type Contract struct {
	Address                    Address
	OriginAddress              Address
	Name                       string
	ABI                        json.RawMessage
	CreationCode               []byte
	RuntimeCode                []byte
	CodeHash                   Hash
	TrxHash                    Hash // non-zero for contracts created by a contract
	Version                    int32
	CallValue                  int64
	ConsumeUserResourcePercent int64
	OriginEnergyLimit          int64
	State                      ContractState
}

type AssetIssue struct {
	ID                      string   `json:"id"`
	OwnerAddress            Address  `json:"owner_address"`
	Name                    HexBytes `json:"name"`
	Abbr                    HexBytes `json:"abbr"`
	TotalSupply             int64    `json:"total_supply"`
	Precision               int32    `json:"precision"`
	TrxNum                  int64    `json:"trx_num"`
	Num                     int64    `json:"num"`
	StartTime               int64    `json:"start_time"`
	EndTime                 int64    `json:"end_time"`
	FreeAssetNetLimit       int64    `json:"free_asset_net_limit"`
	PublicFreeAssetNetLimit int64    `json:"public_free_asset_net_limit"`

	Raw json.RawMessage `json:"-"`
}

// ChainParameters maps getchainparameters keys to values.
type ChainParameters map[string]int64

type BlockHeader struct {
	Number         uint64
	ID             Hash
	ParentID       Hash
	Timestamp      int64 // ms
	WitnessAddress Address
	Version        int32
	TxTrieRoot     Hash
}

// RefBlockBytes is the TAPOS ref_block_bytes for a transaction referencing this block.
func (b BlockHeader) RefBlockBytes() [2]byte {
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], b.Number)
	return [2]byte(n[6:8])
}

// RefBlockHash is the TAPOS ref_block_hash: bytes 8..16 of the block id.
func (b BlockHeader) RefBlockHash() [8]byte { return [8]byte(b.ID[8:16]) }

// Clones keep callers from mutating cached values.

func (p Permission) clone() Permission {
	p.Operations = bytes.Clone(p.Operations)
	p.Keys = slices.Clone(p.Keys)
	return p
}

func clonePermission(p *Permission) *Permission {
	if p == nil {
		return nil
	}
	c := p.clone()
	return &c
}

func (a *Account) clone() *Account {
	c := *a
	c.Name = bytes.Clone(a.Name)
	c.AccountID = bytes.Clone(a.AccountID)
	c.Asset = maps.Clone(a.Asset)
	c.AssetV2 = maps.Clone(a.AssetV2)
	c.FrozenV1 = slices.Clone(a.FrozenV1)
	c.FrozenV2 = slices.Clone(a.FrozenV2)
	c.UnfrozenV2 = slices.Clone(a.UnfrozenV2)
	c.Votes = slices.Clone(a.Votes)
	c.OwnerPermission = clonePermission(a.OwnerPermission)
	c.WitnessPermission = clonePermission(a.WitnessPermission)
	c.ActivePermissions = slices.Clone(a.ActivePermissions)
	for i, p := range c.ActivePermissions {
		c.ActivePermissions[i] = p.clone()
	}
	c.Raw = bytes.Clone(a.Raw)
	return &c
}

func (c *Contract) clone() *Contract {
	out := *c
	out.ABI = bytes.Clone(c.ABI)
	out.CreationCode = bytes.Clone(c.CreationCode)
	out.RuntimeCode = bytes.Clone(c.RuntimeCode)
	return &out
}

func (a *AssetIssue) clone() *AssetIssue {
	out := *a
	out.Name = bytes.Clone(a.Name)
	out.Abbr = bytes.Clone(a.Abbr)
	out.Raw = bytes.Clone(a.Raw)
	return &out
}
