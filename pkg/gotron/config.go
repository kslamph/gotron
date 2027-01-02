package gotron

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"strings"
	"time"

	"github.com/kslamph/gotron/internal/p2p"
	"github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"

	"gopkg.in/yaml.v3"
)

// Network presets.
const (
	NetworkMainnet = "mainnet"
	NetworkNile    = "nile"
	NetworkShasta  = "shasta"
	NetworkCustom  = "custom"
)

// Mining strategies.
const (
	MiningAutomine = "automine"
	MiningInterval = "interval"
	MiningManual   = "manual"
)

// Witness modes of P2PConfig.WitnessMode.
const (
	// WitnessAuto is WitnessSignerPolicy when a fallback full node gRPC
	// upstream exists, else WitnessRecoveredOnly with a warning.
	WitnessAuto = ""
	// WitnessSignerPolicy accepts blocks signed by the active witnesses the
	// fallback full node upstream reports.
	WitnessSignerPolicy = "signer_policy"
	// WitnessAllowlist accepts the signers of P2PConfig.WitnessAllowlist.
	WitnessAllowlist = "allowlist"
	// WitnessRecoveredOnly accepts any recoverable signature: block signers
	// are not authenticated.
	WitnessRecoveredOnly = "recovered_only"
	// WitnessStrict requires the signer to be the header's witness address.
	// It does not check that the witness is real.
	WitnessStrict = "strict"
)

// Config configures a Node; the YAML form is gotron.yaml.
type Config struct {
	Mode Mode `yaml:"mode"`
	// DataDir persists the devnet chain and state: a restart continues the
	// same chain. Snapshots are unavailable, and a directory written before
	// chain persistence is refused.
	DataDir string `yaml:"data_dir"`
	// Network is the network a follower joins. shasta and custom have no
	// built-in parameters: set them under p2p.
	Network  string         `yaml:"network"`
	RPC      RPCConfig      `yaml:"rpc"`
	Miner    MinerConfig    `yaml:"miner"`
	Fork     ForkConfig     `yaml:"fork"`
	P2P      P2PConfig      `yaml:"p2p"`
	Fallback FallbackConfig `yaml:"fallback"`
	Events   EventsConfig   `yaml:"events"`
}

// EventsConfig sizes the replay rings of the event bus; 0 means the default.
type EventsConfig struct {
	RecentBlocks int `yaml:"recent_blocks"`
	RecentLogs   int `yaml:"recent_logs"`
}

// RPCConfig holds gateway listen addresses. An empty address disables that
// gateway; the Node opens no socket for it. DefaultConfig leaves every
// address empty (pure in-process embedded mode); DefaultServerConfig fills
// in the standard local ports the gotron CLI serves on.
type RPCConfig struct {
	GRPC         string `yaml:"grpc"`
	GRPCSolidity string `yaml:"grpc_solidity"`
	HTTP         string `yaml:"http"`
	JSONRPC      string `yaml:"jsonrpc"`
	// DisableAdmin turns off every admin surface (Node.Admin, the gRPC
	// AdminService, and the evm_*/anvil_*/tron_* JSON-RPC dev methods),
	// which answer ErrAdminDisabled. Set it whenever a devnet/fork node is
	// reachable by anyone but the operator.
	DisableAdmin bool `yaml:"disable_admin"`
	// Limits bounds what clients of the network listeners can hold or send.
	Limits LimitsConfig `yaml:"limits"`
}

// LimitsConfig bounds the use of the network listeners; in-process use
// (InProcessGRPC, direct SDK calls) is not limited. For every field 0 means
// the default and a negative value is an error. There is no "unlimited"
// value except RequestsPerSecond 0; set a large number instead.
//
// All totals are shared by all clients: they bound the node's resources, but
// one client can use up a whole total.
type LimitsConfig struct {
	// MaxStreams is the number of concurrent gRPC streaming calls
	// (subscriptions, BroadcastStream) over all listeners. Default 256.
	MaxStreams int `yaml:"max_streams"`
	// MaxStreamsPerConn is the gRPC MaxConcurrentStreams of one connection,
	// unary calls included; clients queue calls above it. Default 128.
	MaxStreamsPerConn int `yaml:"max_streams_per_conn"`
	// MaxConnections is the number of open connections per listener; further
	// ones are closed on accept. Default 1024.
	MaxConnections int `yaml:"max_connections"`
	// RequestsPerSecond is the request rate per client IP over HTTP,
	// JSON-RPC (each batch entry counts) and unary gRPC. Default 0, which is
	// unlimited. The client IP is the TCP peer address and X-Forwarded-For
	// is ignored, so all clients behind a proxy share one rate.
	RequestsPerSecond int `yaml:"requests_per_second"`
	// Burst is how many requests a client may send at once when
	// RequestsPerSecond is set. Default: RequestsPerSecond.
	Burst int `yaml:"burst"`
	// MaxConcurrentRequests is the number of HTTP, JSON-RPC and unary gRPC
	// requests in progress over all listeners. Default 1024.
	MaxConcurrentRequests int `yaml:"max_concurrent_requests"`
}

// Defaults of LimitsConfig.
const (
	defaultMaxStreams            = 256
	defaultMaxStreamsPerConn     = 128
	defaultMaxConnections        = 1024
	defaultMaxConcurrentRequests = 1024
)

// withDefaults replaces zero fields by their defaults.
func (l LimitsConfig) withDefaults() LimitsConfig {
	def := func(v *int, d int) {
		if *v == 0 {
			*v = d
		}
	}
	def(&l.MaxStreams, defaultMaxStreams)
	def(&l.MaxStreamsPerConn, defaultMaxStreamsPerConn)
	def(&l.MaxConnections, defaultMaxConnections)
	def(&l.MaxConcurrentRequests, defaultMaxConcurrentRequests)
	def(&l.Burst, l.RequestsPerSecond)
	return l
}

func (l LimitsConfig) validate() error {
	for _, f := range []struct {
		name string
		v    int
	}{
		{"max_streams", l.MaxStreams},
		{"max_streams_per_conn", l.MaxStreamsPerConn},
		{"max_connections", l.MaxConnections},
		{"requests_per_second", l.RequestsPerSecond},
		{"burst", l.Burst},
		{"max_concurrent_requests", l.MaxConcurrentRequests},
	} {
		if f.v < 0 {
			return fmt.Errorf("negative rpc.limits.%s", f.name)
		}
	}
	if uint64(l.MaxStreamsPerConn) > math.MaxUint32 {
		return errors.New("rpc.limits.max_streams_per_conn is too large")
	}
	return nil
}

// MinerConfig configures devnet and fork block production.
type MinerConfig struct {
	Strategy      string        `yaml:"strategy"` // automine, interval, manual
	BlockInterval time.Duration `yaml:"block_interval"`
	SolidLag      uint64        `yaml:"solid_lag"`
	// WitnessKey is a hex private key that signs blocks; empty uses a
	// published development key.
	WitnessKey         string `yaml:"witness_key"`
	GenesisTimestampMs int64  `yaml:"genesis_timestamp_ms"`
	EnergyFee          int64  `yaml:"energy_fee"`
	SkipRefBlockCheck  bool   `yaml:"skip_ref_block_check"`
	// Premine maps a Base58 or 41-prefixed hex address to SUN.
	Premine map[string]tron.SUN `yaml:"premine"`
	// UnlockedAccounts (same address forms) may send unsigned transactions
	// with eth_sendTransaction and are listed by eth_accounts. Anyone who
	// can reach the JSON-RPC port can then spend from them, unless
	// rpc.disable_admin is set. The gotron CLI fills in its dev accounts.
	UnlockedAccounts []string         `yaml:"unlocked_accounts"`
	ChainParameters  map[string]int64 `yaml:"chain_parameters"`
}

// ForkConfig names the chain a fork reads from.
type ForkConfig struct {
	HTTPURL    string `yaml:"http_url"`    // java-tron HTTP API
	JSONRPCURL string `yaml:"jsonrpc_url"` // needed to read contract storage
	// BlockNumber is the pinned block; 0 means the head. State is always
	// read at the upstream's latest, so an older block also needs
	// AllowLatestState.
	BlockNumber      uint64        `yaml:"block_number"`
	AllowLatestState bool          `yaml:"allow_latest_state"`
	Timeout          time.Duration `yaml:"timeout"`
	// APIKeyEnv names an environment variable holding a TRON-PRO-API-KEY.
	APIKeyEnv string `yaml:"api_key_env"`
}

// P2PConfig configures the follower's network.
type P2PConfig struct {
	// SeedNodes replace the preset's seeds. They are always dialled, even
	// when private or loopback.
	SeedNodes []string `yaml:"seed_nodes"`
	NetworkID int32    `yaml:"network_id"`
	GenesisID string   `yaml:"genesis_id"`
	MaxPeers  int      `yaml:"max_peers"`
	// DisableDiscovery connects to the seeds only.
	DisableDiscovery bool `yaml:"disable_discovery"`
	// AllowPrivateDiscovered permits private and loopback addresses learned
	// from DNS or UDP discovery.
	AllowPrivateDiscovered bool `yaml:"allow_private_discovered"`
	// SolidThreshold is the distinct witnesses that make a block solid;
	// 0 means 19.
	SolidThreshold int `yaml:"solid_threshold"`
	// WitnessMode selects which block signers are accepted: "" (auto),
	// signer_policy, allowlist, recovered_only or strict.
	WitnessMode string `yaml:"witness_mode"`
	// WitnessAllowlist holds the accepted signer addresses of the allowlist
	// mode, Base58 or 41-prefixed hex. These are the keys that sign blocks,
	// which differ from the witness accounts that delegate signing.
	WitnessAllowlist []string `yaml:"witness_allowlist"`
	// RecentBlocks is the canonical window kept for queries and reorgs; 0
	// means 256. A window not larger than SolidThreshold (19 by default)
	// never turns a block solid, and one of 3 or less disables the
	// comparison of blocks with the fallback upstream.
	RecentBlocks int `yaml:"recent_blocks"`
	// MaxBufferedBlocks bounds blocks waiting for a parent.
	MaxBufferedBlocks int `yaml:"max_buffered_blocks"`
	// TxWorkers verifies pending transactions; 0 means GOMAXPROCS.
	TxWorkers int `yaml:"tx_workers"`
	// TxQueue bounds pending transactions awaiting verification.
	TxQueue int `yaml:"tx_queue"`
}

// FallbackConfig names java-tron upstreams for a follower. Each must serve
// the followed chain; block 0 is checked before any data is used.
type FallbackConfig struct {
	GRPC string `yaml:"grpc"` // Wallet, host:port
	// GRPCNodes lists several Wallet nodes to use instead of GRPC, each as
	// grpcs://host:port (TLS), grpc://host:port (plaintext) or host:port
	// (as TLS below says). Calls go to the node expected to answer first within its rate
	// limit, and move to another when one fails.
	GRPCNodes []string `yaml:"grpc_nodes"`
	// GRPCNodeInterval is the least time between two calls to one of
	// GRPCNodes; 0 means 350ms, which suits public nodes that allow 3
	// requests per second. Lower it for nodes without such a limit.
	GRPCNodeInterval time.Duration `yaml:"grpc_node_interval"`

	GRPCSolidity string `yaml:"grpc_solidity"` // WalletSolidity, host:port
	JSONRPC      string `yaml:"jsonrpc"`       // URL, for contract storage
	TLS          bool   `yaml:"tls"`           // for gRPC upstreams without a scheme
	// APIKeyEnv names an environment variable holding a TRON-PRO-API-KEY.
	// It is sent only to a fallback upstream whose host is trongrid.io or a
	// subdomain of it, each upstream checked separately; for any other
	// upstream the key is withheld and a startup log line names the field.
	APIKeyEnv string `yaml:"api_key_env"`
}

// hasFull reports whether a Wallet upstream is configured.
func (f FallbackConfig) hasFull() bool { return f.GRPC != "" || len(f.GRPCNodes) > 0 }

// node splits an entry of GRPCNodes into its host:port and whether to use TLS.
// Its error does not repeat the entry, which may embed a credential.
func (f FallbackConfig) node(entry string) (addr string, useTLS bool, err error) {
	addr, useTLS = entry, f.TLS
	if scheme, rest, ok := strings.Cut(entry, "://"); ok {
		switch strings.ToLower(scheme) {
		case "grpcs":
			useTLS = true
		case "grpc":
			useTLS = false
		default:
			return "", false, errors.New("want grpcs://, grpc:// or no scheme")
		}
		addr = rest
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil || host == "" || port == "" || strings.ContainsAny(addr, "/@?#") {
		return "", false, errors.New("want host:port")
	}
	return addr, useTLS, nil
}

func (f FallbackConfig) validate() error {
	if f.GRPC != "" && len(f.GRPCNodes) > 0 {
		return errors.New("fallback.grpc and fallback.grpc_nodes are both set; use one")
	}
	if f.GRPCNodeInterval < 0 {
		return errors.New("negative fallback.grpc_node_interval")
	}
	seen := map[string]bool{}
	for i, entry := range f.GRPCNodes {
		addr, _, err := f.node(entry)
		if err != nil {
			return fmt.Errorf("fallback.grpc_nodes[%d]: %w", i, err)
		}
		if seen[addr] {
			return fmt.Errorf("fallback.grpc_nodes[%d] is a duplicate", i)
		}
		seen[addr] = true
	}
	return nil
}

// DefaultConfig returns the defaults for mode. RPC addresses are left
// empty: an embedded Node opens no listening sockets (use InProcessGRPC
// or set Config.RPC addresses explicitly, "127.0.0.1:0" for an ephemeral
// port). This keeps parallel embedded nodes free of port conflicts.
func DefaultConfig(mode Mode) Config {
	c := Config{
		Mode:  mode,
		Miner: MinerConfig{Strategy: MiningAutomine, BlockInterval: 3 * time.Second},
		P2P:   P2PConfig{MaxPeers: 8},
	}
	if mode == ModeFollower {
		c.Network = NetworkMainnet
	}
	return c
}

// DefaultServerConfig is DefaultConfig plus the standard local gateway
// ports (gRPC 50051, solidity gRPC 50052, HTTP REST 8090, Ethereum
// JSON-RPC 8545 on loopback). The gotron CLI starts from these defaults;
// LoadConfigFile layers a YAML file over them.
func DefaultServerConfig(mode Mode) Config {
	c := DefaultConfig(mode)
	c.RPC = RPCConfig{
		GRPC: "127.0.0.1:50051", GRPCSolidity: "127.0.0.1:50052",
		HTTP: "127.0.0.1:8090", JSONRPC: "127.0.0.1:8545",
		Limits: LimitsConfig{}.withDefaults(),
	}
	return c
}

// LoadConfigFile reads a YAML file over DefaultServerConfig of its mode
// (devnet when unset; i.e. the standard local gateway ports apply unless
// the YAML sets them, including to "") and validates it. Unknown keys are
// errors.
func LoadConfigFile(path string) (Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("gotron: read config: %w", err)
	}
	var head struct {
		Mode Mode `yaml:"mode"`
	}
	if err := yaml.Unmarshal(raw, &head); err != nil {
		return Config{}, fmt.Errorf("gotron: config %s: %w", path, err)
	}
	if head.Mode == "" {
		head.Mode = ModeDevNet
	}
	c := DefaultServerConfig(head.Mode)
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&c); err != nil && !errors.Is(err, io.EOF) {
		return Config{}, fmt.Errorf("gotron: config %s: %w", path, err)
	}
	return c, c.Validate()
}

// Validate checks the configuration as it stands, without options that may
// supply a fork upstream, a transport or a fallback connection.
func (c Config) Validate() error { return c.validate(false, false, false) }

func (c Config) validate(haveForkUpstream, haveTransport, haveFullUpstream bool) error {
	bad := func(format string, args ...any) error {
		return fmt.Errorf("gotron: config: "+format, args...)
	}
	switch c.Network {
	case "", NetworkMainnet, NetworkNile, NetworkShasta, NetworkCustom:
	default:
		return bad("network %q", c.Network)
	}
	if c.Events.RecentBlocks < 0 || c.Events.RecentLogs < 0 {
		return bad("negative events.recent_blocks or events.recent_logs")
	}
	if err := c.RPC.Limits.validate(); err != nil {
		return bad("%v", err)
	}
	switch c.Mode {
	case ModeDevNet, ModeFork:
		switch c.Miner.Strategy {
		case "", MiningAutomine, MiningInterval, MiningManual:
		default:
			return bad("miner.strategy %q", c.Miner.Strategy)
		}
		if c.Miner.BlockInterval < 0 || c.Miner.EnergyFee < 0 {
			return bad("negative miner.block_interval or miner.energy_fee")
		}
		if _, err := c.premine(); err != nil {
			return bad("%v", err)
		}
		if _, err := c.unlockedAccounts(); err != nil {
			return bad("%v", err)
		}
		for k, v := range c.Miner.ChainParameters {
			if v < 0 {
				return bad("miner.chain_parameters %q=%d: negative values would mint fees", k, v)
			}
		}
		if _, err := c.witnessKey(); err != nil {
			return bad("%v", err)
		}
		if c.Mode == ModeFork {
			if c.Fork.HTTPURL == "" && !haveForkUpstream {
				return bad("fork.http_url is required")
			}
			if c.DataDir != "" {
				return bad("data_dir is not supported in fork mode")
			}
		}
	case ModeFollower:
		n, err := c.network()
		if err != nil {
			return bad("%v", err)
		}
		if n.Genesis.IsZero() {
			return bad("network %q needs p2p.genesis_id", c.Network)
		}
		if !haveTransport && (n.ID == 0 || len(n.Seeds) == 0) {
			return bad("network %q needs p2p.network_id and p2p.seed_nodes", c.Network)
		}
		for _, s := range c.P2P.SeedNodes {
			if _, _, err := net.SplitHostPort(s); err != nil {
				return bad("p2p.seed_nodes %q: want host:port", s)
			}
		}
		p := c.P2P
		if p.MaxPeers < 0 {
			return bad("negative p2p.max_peers")
		}
		if p.RecentBlocks < 0 || p.MaxBufferedBlocks < 0 || p.TxWorkers < 0 || p.TxQueue < 0 {
			return bad("negative p2p.recent_blocks, max_buffered_blocks, tx_workers or tx_queue")
		}
		if err := c.Fallback.validate(); err != nil {
			return bad("%v", err)
		}
		switch p.WitnessMode {
		case WitnessAuto, WitnessRecoveredOnly, WitnessStrict:
		case WitnessSignerPolicy:
			if !c.Fallback.hasFull() && !haveFullUpstream {
				return bad("p2p.witness_mode signer_policy needs fallback.grpc or fallback.grpc_nodes")
			}
		case WitnessAllowlist:
			if _, err := c.witnessAllowlist(); err != nil {
				return bad("%v", err)
			}
		default:
			return bad("p2p.witness_mode %q", p.WitnessMode)
		}
	default:
		return bad("mode %q", c.Mode)
	}
	return nil
}

// network resolves the preset and p2p overrides.
func (c Config) network() (p2p.Network, error) {
	var n p2p.Network
	switch c.Network {
	case NetworkMainnet:
		n = p2p.Mainnet()
	case NetworkNile:
		n = p2p.Nile()
	default:
		n.Name = c.Network
	}
	if c.P2P.NetworkID != 0 {
		n.ID = c.P2P.NetworkID
	}
	if c.P2P.GenesisID != "" {
		id, err := tron.ParseBlockIDHex(c.P2P.GenesisID)
		if err != nil {
			return n, fmt.Errorf("p2p.genesis_id: %w", err)
		}
		n.Genesis = id
	}
	if len(c.P2P.SeedNodes) > 0 {
		n.Seeds = c.P2P.SeedNodes
	}
	return n, nil
}

func (c Config) witnessAllowlist() (map[Address]struct{}, error) {
	if len(c.P2P.WitnessAllowlist) == 0 {
		return nil, errors.New("p2p.witness_mode allowlist needs p2p.witness_allowlist")
	}
	out := make(map[Address]struct{}, len(c.P2P.WitnessAllowlist))
	for _, s := range c.P2P.WitnessAllowlist {
		a, err := parseAddress(s)
		if err != nil {
			return nil, fmt.Errorf("p2p.witness_allowlist %q: not an address", s)
		}
		out[a] = struct{}{}
	}
	return out, nil
}

func parseAddress(s string) (Address, error) {
	if a, err := tron.ParseBase58(s); err == nil {
		return a, nil
	}
	return tron.ParseHex(s)
}

func (c Config) premine() (map[Address]tron.SUN, error) {
	if len(c.Miner.Premine) == 0 {
		return nil, nil
	}
	out := make(map[Address]tron.SUN, len(c.Miner.Premine))
	for s, v := range c.Miner.Premine {
		a, err := parseAddress(s)
		if err != nil || v < 0 {
			return nil, fmt.Errorf("miner.premine %q: want an address and a non-negative amount", s)
		}
		if _, dup := out[a]; dup {
			return nil, fmt.Errorf("miner.premine: %s listed twice", a.Base58())
		}
		out[a] = v
	}
	return out, nil
}

func (c Config) unlockedAccounts() ([]Address, error) {
	out := make([]Address, 0, len(c.Miner.UnlockedAccounts))
	for _, s := range c.Miner.UnlockedAccounts {
		a, err := parseAddress(s)
		if err != nil {
			return nil, fmt.Errorf("miner.unlocked_accounts %q: not an address", s)
		}
		out = append(out, a)
	}
	return out, nil
}

func (c Config) witnessKey() (*crypto.PrivateKey, error) {
	if c.Miner.WitnessKey == "" {
		return nil, nil
	}
	b, err := hex.DecodeString(strings.TrimPrefix(c.Miner.WitnessKey, "0x"))
	if err != nil {
		return nil, errors.New("miner.witness_key is not hex") // never echo the key
	}
	k, err := crypto.PrivateKeyFromBytes(b)
	if err != nil {
		return nil, errors.New("miner.witness_key is not a private key")
	}
	return k, nil
}
