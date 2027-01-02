package main

import (
	"flag"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/kslamph/gotron/pkg/gotron"

	"gopkg.in/yaml.v3"
)

// cliOptions holds every command-line flag. String flags default to ""
// meaning "unset": buildConfig only applies flags the user actually
// passed (tracked through flag.FlagSet.Visit), so an explicit -grpc ""
// disables a listener while omitting -grpc keeps the YAML/default value.
type cliOptions struct {
	configPath      string
	mode            string
	network         string
	dataDir         string
	grpc            string
	grpcSolidity    string
	httpAddr        string
	jsonrpcAddr     string
	noRPC           bool
	noAdmin         bool
	mine            string
	blockInterval   time.Duration
	forkHTTP        string
	forkJSONRPC     string
	forkBlock       uint64
	forkAllowLatest bool
	seed            string
	fallbackGRPC    string
	printDefault    bool
	printVersion    bool
}

func registerFlags(fs *flag.FlagSet, o *cliOptions) {
	fs.StringVar(&o.configPath, "config", "", "path to a YAML config file (flags override it)")
	fs.StringVar(&o.mode, "mode", "", "mode: devnet|fork|follower (default devnet)")
	fs.StringVar(&o.network, "network", "", "network: mainnet|nile|shasta|custom")
	fs.StringVar(&o.dataDir, "datadir", "", "directory persisting the devnet chain; a restart continues it")
	fs.StringVar(&o.grpc, "grpc", "", `main gRPC listen address (default 127.0.0.1:50051; pass "" to disable)`)
	fs.StringVar(&o.grpcSolidity, "grpc-solidity", "", `dedicated WalletSolidity gRPC listen address (default 127.0.0.1:50052; pass "" to disable)`)
	fs.StringVar(&o.httpAddr, "http", "", `TRON HTTP REST listen address (default 127.0.0.1:8090; pass "" to disable)`)
	fs.StringVar(&o.jsonrpcAddr, "jsonrpc", "", `Ethereum JSON-RPC listen address (default 127.0.0.1:8545; pass "" to disable)`)
	fs.BoolVar(&o.noRPC, "no-rpc", false, "disable all network listeners")
	fs.BoolVar(&o.noAdmin, "no-admin", false, "disable admin surfaces (AdminService, evm_*/anvil_* JSON-RPC)")
	fs.StringVar(&o.mine, "mine", "", "mining strategy: automine|interval|manual")
	fs.DurationVar(&o.blockInterval, "block-interval", 0, "block interval for interval mining (e.g. 3s)")
	fs.StringVar(&o.forkHTTP, "fork-http", "", "fork mode: java-tron HTTP API URL of the upstream chain")
	fs.StringVar(&o.forkJSONRPC, "fork-jsonrpc", "", "fork mode: Ethereum JSON-RPC URL of the upstream chain (contract storage)")
	fs.Uint64Var(&o.forkBlock, "fork-block", 0, "fork mode: pinned upstream block number (0 = head)")
	fs.BoolVar(&o.forkAllowLatest, "fork-allow-latest", false, "fork mode: allow reading latest upstream state for an older pinned block")
	fs.StringVar(&o.seed, "seed", "", "follower mode: seed nodes, comma-separated ip:port list")
	fs.StringVar(&o.fallbackGRPC, "fallback-grpc", "", "follower mode: java-tron Wallet gRPC upstream host:port")
	fs.BoolVar(&o.printDefault, "print-default-config", false, "print a sample YAML config and exit")
	fs.BoolVar(&o.printVersion, "version", false, "print version and exit")
}

// buildConfig resolves the effective configuration: YAML file if -config
// was given, otherwise DefaultServerConfig for the chosen mode; then
// every explicitly passed flag overrides. In devnet mode without a
// configured premine it seeds the deterministic funded dev accounts.
func buildConfig(fs *flag.FlagSet, o *cliOptions) (gotron.Config, []devAccount, error) {
	visited := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { visited[f.Name] = true })
	has := func(name string) bool { return visited[name] }

	var cfg gotron.Config
	if o.configPath != "" {
		c, err := gotron.LoadConfigFile(o.configPath)
		if err != nil {
			return cfg, nil, err
		}
		cfg = c
	} else {
		mode := gotron.ModeDevNet
		if o.mode != "" {
			mode = gotron.Mode(o.mode)
		}
		cfg = gotron.DefaultServerConfig(mode)
	}

	if has("mode") {
		cfg.Mode = gotron.Mode(o.mode)
	}
	if has("network") {
		cfg.Network = o.network
	}
	if has("datadir") {
		cfg.DataDir = o.dataDir
	}
	if o.noRPC {
		// Only the listeners: disable_admin and limits must survive for a
		// listener flag that follows.
		cfg.RPC.GRPC, cfg.RPC.GRPCSolidity, cfg.RPC.HTTP, cfg.RPC.JSONRPC = "", "", "", ""
	}
	if has("no-admin") {
		cfg.RPC.DisableAdmin = o.noAdmin
	}
	if has("grpc") {
		cfg.RPC.GRPC = o.grpc
	}
	if has("grpc-solidity") {
		cfg.RPC.GRPCSolidity = o.grpcSolidity
	}
	if has("http") {
		cfg.RPC.HTTP = o.httpAddr
	}
	if has("jsonrpc") {
		cfg.RPC.JSONRPC = o.jsonrpcAddr
	}
	if has("mine") {
		cfg.Miner.Strategy = o.mine
	}
	if has("block-interval") {
		cfg.Miner.BlockInterval = o.blockInterval
	}
	if has("fork-http") {
		cfg.Fork.HTTPURL = o.forkHTTP
	}
	if has("fork-jsonrpc") {
		cfg.Fork.JSONRPCURL = o.forkJSONRPC
	}
	if has("fork-block") {
		cfg.Fork.BlockNumber = o.forkBlock
	}
	if has("fork-allow-latest") {
		cfg.Fork.AllowLatestState = o.forkAllowLatest
	}
	if has("seed") {
		cfg.P2P.SeedNodes = splitSeeds(o.seed)
	}
	if has("fallback-grpc") {
		cfg.Fallback.GRPC, cfg.Fallback.GRPCNodes = o.fallbackGRPC, nil
	}

	accounts := applyDevPremine(&cfg)
	if err := cfg.Validate(); err != nil {
		return cfg, nil, err
	}
	return cfg, accounts, nil
}

func splitSeeds(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// printSampleConfig writes the `-print-default-config` YAML: a complete
// devnet server configuration that can be saved and passed to -config.
func printSampleConfig(w io.Writer) error {
	if _, err := io.WriteString(w, "# gotron configuration (devnet server defaults).\n"+
		"# Save as gotron.yaml and run: gotron -config gotron.yaml\n"+
		"# Empty rpc addresses disable that listener; flags override this file.\n"); err != nil {
		return err
	}
	b, err := yaml.Marshal(gotron.DefaultServerConfig(gotron.ModeDevNet))
	if err != nil {
		return fmt.Errorf("gotron: marshal sample config: %w", err)
	}
	_, err = w.Write(b)
	return err
}
