// Command gotron runs a gotron node: a local TRON devnet, a fork of a
// live network, or a stateless P2P follower, serving the TRON gRPC, HTTP
// REST and Ethereum JSON-RPC gateways. See the root README.md.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
	"time"

	"github.com/kslamph/gotron/internal/zksnark"
	"github.com/kslamph/gotron/pkg/gotron"
)

// version is settable at build time with -ldflags "-X main.version=v1.2.3".
var version string

// resolveVersion picks the reported version: the ldflags value, else the
// module version recorded in the build info, else "dev".
func resolveVersion(ldflags string, info *debug.BuildInfo) string {
	if ldflags != "" {
		return ldflags
	}
	if info != nil && info.Main.Version != "" && info.Main.Version != "(devel)" {
		return info.Main.Version
	}
	return "dev"
}

func buildVersion() string {
	info, _ := debug.ReadBuildInfo()
	return resolveVersion(version, info)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

// run parses args, starts the node, prints the startup banner and blocks
// until ctx ends (SIGINT/SIGTERM in main), then shuts the node down
// gracefully. Exit codes: 0 clean/help/version/sample, 2 usage or config
// errors, 1 startup/shutdown failures.
func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	var opts cliOptions
	fs := flag.NewFlagSet("gotron", flag.ContinueOnError)
	fs.SetOutput(stderr)
	registerFlags(fs, &opts)
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "Usage: gotron [flags]")
		fmt.Fprintln(fs.Output(), "Run a TRON devnet, fork or follower node. Flags override YAML config values.")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "gotron: unexpected argument %q\n", fs.Arg(0))
		return 2
	}
	if opts.printVersion {
		fmt.Fprintf(stdout, "gotron %s\n", buildVersion())
		return 0
	}
	if opts.printDefault {
		if err := printSampleConfig(stdout); err != nil {
			fmt.Fprintf(stderr, "gotron: %v\n", err)
			return 1
		}
		return 0
	}

	cfg, accounts, err := buildConfig(fs, &opts)
	if err != nil {
		fmt.Fprintf(stderr, "gotron: %v\n", err)
		return 2
	}
	node, err := gotron.New(cfg, gotron.WithLogger(func(format string, args ...any) {
		fmt.Fprintf(stderr, "gotron: "+format+"\n", args...)
	}))
	if err != nil {
		fmt.Fprintf(stderr, "gotron: %v\n", err)
		return 2
	}
	if err := node.Start(ctx); err != nil {
		fmt.Fprintf(stderr, "gotron: start: %v\n", err)
		return 1
	}
	printBanner(stdout, cfg, node, accounts)

	<-ctx.Done()
	fmt.Fprintln(stdout, "shutting down...")
	stopCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := node.Stop(stopCtx); err != nil {
		fmt.Fprintf(stderr, "gotron: stop: %v\n", err)
		return 1
	}
	return 0
}

func printBanner(w io.Writer, cfg gotron.Config, node *gotron.Node, accounts []devAccount) {
	network := cfg.Network
	if network == "" {
		network = "(local)"
	}
	ffi := "disabled (shielded TRC-20 is not supported in this release)"
	if zksnark.FFIEnabled {
		ffi = "enabled"
	}
	fmt.Fprintf(w, "gotron %s\n", buildVersion())
	fmt.Fprintf(w, "mode:                 %s\n", cfg.Mode)
	fmt.Fprintf(w, "network:              %s\n", network)
	fmt.Fprintf(w, "chain ID:             %d\n", node.ChainID())
	fmt.Fprintf(w, "gRPC:                 %s\n", addrOr(node.GRPCAddr(), cfg.RPC.GRPC))
	fmt.Fprintf(w, "WalletSolidity gRPC:  %s\n", addrOr(node.SolidityGRPCAddr(), cfg.RPC.GRPCSolidity))
	fmt.Fprintf(w, "HTTP REST:            %s\n", addrOr(node.HTTPAddr(), cfg.RPC.HTTP))
	fmt.Fprintf(w, "Ethereum JSON-RPC:    %s\n", addrOr(node.JSONRPCAddr(), cfg.RPC.JSONRPC))
	fmt.Fprintf(w, "zksnark FFI:          %s\n", ffi)
	if len(accounts) > 0 {
		fmt.Fprintln(w, "funded dev accounts (deterministic and public — never use on mainnet):")
		for _, a := range accounts {
			fmt.Fprintf(w, "  (%d) %s  %s  key=%s  balance=%d TRX\n",
				a.Index, a.Address.Base58(), a.Address.EVM().Hex(), a.PrivateKeyHex, tronToTRX(devAccountBalanceSUN))
		}
	}
}

func addrOr(bound, configured string) string {
	if bound != "" {
		return bound
	}
	if configured != "" {
		return configured
	}
	return "disabled"
}
