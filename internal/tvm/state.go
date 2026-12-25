package tvm

// ResourceType is the TRON resource code used by the staking opcodes.
type ResourceType int

const (
	ResourceBandwidth ResourceType = 0
	ResourceEnergy    ResourceType = 1
	ResourceTronPower ResourceType = 2
	// ResourceUnrecognized is passed through so StateDB can reject it.
	ResourceUnrecognized ResourceType = -1
)

// Vote is one VOTEWITNESS entry.
type Vote struct {
	Witness TronAddr
	Count   int64
}

// Permission is an account permission used by the ValidateMultiSign precompile.
type Permission struct {
	Threshold int64
	Keys      []PermissionKey
}

// PermissionKey is one weighted signer of a Permission.
type PermissionKey struct {
	Address TronAddr
	Weight  int64
}

// ContractMeta is the contract record written at creation.
type ContractMeta struct {
	Origin TronAddr
	// TrxHash is the root transaction ID for CREATE2 contracts and nil
	// otherwise. java-tron mixes it into the storage row keys.
	TrxHash *Hash
	// Version 1 marks EVM-compatible contracts (Config.CompatibleEVM only).
	Version int
}

// AccountState covers accounts and TRX balances in SUN.
type AccountState interface {
	// Exist reports whether the account record exists, even if empty.
	Exist(TronAddr) bool
	// CreateAccount creates an empty normal account.
	CreateAccount(TronAddr)
	GetBalance(TronAddr) int64
	// AddBalance applies a signed delta. The VM checks sufficiency first.
	AddBalance(TronAddr, int64)
	GetPermission(addr TronAddr, id int32) (Permission, bool)
}

// ContractState covers code and storage.
type ContractState interface {
	// IsContract reports whether a contract record exists. It is true during
	// the constructor, before any code is saved.
	IsContract(TronAddr) bool
	// CreateContract writes the contract record, creating the account or
	// converting an existing non-contract account to a contract account.
	CreateContract(TronAddr, ContractMeta)
	ContractVersion(TronAddr) int
	GetCode(TronAddr) []byte
	SetCode(TronAddr, []byte)
	// GetCodeHash returns keccak256 of the code of an existing account.
	GetCodeHash(TronAddr) Hash

	// GetState returns exists=false only if the slot has no row. A slot
	// written with zero earlier in the same transaction exists: SSTORE
	// energy depends on the difference.
	GetState(TronAddr, Hash) (value Hash, exists bool)
	SetState(TronAddr, Hash, Hash)
	GetTransientState(TronAddr, Hash) Hash
	SetTransientState(TronAddr, Hash, Hash)

	// CanSelfDestruct reports whether no delegated or frozen resources block
	// SELFDESTRUCT (java canSuicide / canSuicide2).
	CanSelfDestruct(TronAddr) bool
	// SelfDestruct performs java suicide/suicide2: reward and vote cleanup,
	// TRX and TRC-10 transfer (burned to the black hole if beneficiary ==
	// owner), freeze/delegation inheritance and the deletion mark. Whether the
	// account is really deleted depends on whether it was created in this
	// transaction, which the state tracks. withdrawn is the expired V2
	// unfreeze balance paid out; a non-nil error is a transfer failure.
	SelfDestruct(owner, beneficiary TronAddr) (withdrawn int64, err error)
}

// TokenState covers TRC-10 assets, identified by numeric token ID.
type TokenState interface {
	TokenExists(id int64) bool
	GetTokenBalance(TronAddr, int64) int64
	AddTokenBalance(TronAddr, int64, int64)
}

// StakingState backs opcodes 0xd5-0xdf. A returned error means validation
// failed: the VM rolls the call back and pushes 0. Implementations must
// journal their writes under Snapshot. There is no v1 Freeze: with Stake 2.0
// active, FREEZE pushes 0 without touching state.
type StakingState interface {
	Unfreeze(owner, receiver TronAddr, res ResourceType) error
	// FreezeExpireTime returns milliseconds, 0 if nothing is frozen.
	FreezeExpireTime(owner, target TronAddr, res ResourceType) int64

	FreezeBalanceV2(owner TronAddr, amount int64, res ResourceType) error
	// UnfreezeBalanceV2 and CancelAllUnfreezeV2 return the expired balance
	// they withdrew as a side effect; it consumes an internal-tx nonce.
	UnfreezeBalanceV2(owner TronAddr, amount int64, res ResourceType) (withdrawn int64, err error)
	CancelAllUnfreezeV2(owner TronAddr) (withdrawn int64, err error)
	WithdrawExpireUnfreeze(owner TronAddr) (int64, error)
	DelegateResource(owner, receiver TronAddr, amount int64, res ResourceType) error
	UnDelegateResource(owner, receiver TronAddr, amount int64, res ResourceType) error

	VoteWitness(owner TronAddr, votes []Vote) error
	WithdrawReward(owner TronAddr) (int64, error)
}

// ResourceQuery backs precompiles 0x1000005-0x1000015. Times are milliseconds
// and resource types are the raw integers from calldata.
type ResourceQuery interface {
	RewardBalance(TronAddr) int64
	IsSRCandidate(TronAddr) bool
	VoteCount(voter, witness TronAddr) int64
	UsedVoteCount(TronAddr) int64
	ReceivedVoteCount(TronAddr) int64
	// TotalVoteCount is the account's TRON power in whole votes.
	TotalVoteCount(TronAddr) int64

	AvailableUnfreezeV2Size(TronAddr) int64
	UnfreezableBalanceV2(addr TronAddr, typ int64) int64
	ExpireUnfreezeBalanceV2(addr TronAddr, timeMs int64) int64
	DelegatableResource(addr TronAddr, typ int64) int64
	ResourceV2(from, to TronAddr, typ int64) int64
	CheckUnDelegateResource(addr TronAddr, amount, typ int64) (clean, dirty, restoreTime int64)
	ResourceUsage(addr TronAddr, typ int64) (used, restoreTime int64)
	TotalResource(addr TronAddr, typ int64) int64
	TotalDelegatedResource(addr TronAddr, typ int64) int64
	TotalAcquiredResource(addr TronAddr, typ int64) int64
}

// EnergyModel holds the dynamic energy model state.
type EnergyModel interface {
	// EnergyFactor catches the contract up to the current cycle and returns
	// 10000 + its penalty factor.
	EnergyFactor(TronAddr) int64
	AddEnergyUsage(TronAddr, int64)
}

// StateDB is everything the VM reads and writes.
type StateDB interface {
	AccountState
	ContractState
	TokenState
	StakingState
	ResourceQuery
	EnergyModel

	Snapshot() int
	RevertToSnapshot(int)
	AddLog(Log)
	// Error returns the first backend failure (database, remote fetch). The VM
	// discards the execution if it is non-nil.
	Error() error
}

// ChainContext provides block and chain data.
type ChainContext interface {
	BlockNumber() uint64
	// BlockTimestamp is in milliseconds.
	BlockTimestamp() int64
	// Coinbase is the block's witness address.
	Coinbase() TronAddr
	// BlockHash returns the block ID, zero if unknown.
	BlockHash(number uint64) Hash
	// ChainID is the value of CHAINID: the last 4 bytes of the genesis block ID.
	ChainID() uint64
	// EnergyFee is SUN per energy (BASEFEE).
	EnergyFee() int64
	// ChainParameter serves precompile 0x100000b (java ChainParameterEnum
	// codes 1-5); unknown codes return 0.
	ChainParameter(code int64) int64
}

// ZkSnarkVerifier implements precompiles 0x1000001-0x1000004. Each method gets
// the raw calldata; ok=false fails the call and burns its energy.
type ZkSnarkVerifier interface {
	VerifyMintProof(input []byte) (output []byte, ok bool)
	VerifyTransferProof(input []byte) (output []byte, ok bool)
	VerifyBurnProof(input []byte) (output []byte, ok bool)
	MerkleHash(input []byte) (output []byte, ok bool)
}

// Config selects the rules whose activation differs between networks.
type Config struct {
	// Osaka enables CLZ, P256Verify, TIP-7883 ModExp pricing and the stricter
	// signature precompile checks.
	Osaka bool
	// SelfDestructRestriction enables java's suicide2 and pricing.
	SelfDestructRestriction bool
	// DynamicEnergy applies per-contract energy penalties.
	DynamicEnergy bool
	// CompatibleEVM enables version-1 contract behaviour (63/64 rule and a
	// non-zero GASPRICE). Not enabled on mainnet.
	CompatibleEVM bool
	// ZkSnark may be nil, in which case the shielded precompiles fail.
	ZkSnark ZkSnarkVerifier
}

// DefaultConfig is the latest mainnet rule set.
func DefaultConfig() Config {
	return Config{Osaka: true, SelfDestructRestriction: true, DynamicEnergy: true}
}
