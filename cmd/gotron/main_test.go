package main

import (
	"bytes"
	"context"
	"flag"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/gotron"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func parseFlags(t *testing.T, args ...string) (*flag.FlagSet, *cliOptions) {
	t.Helper()
	var o cliOptions
	fs := flag.NewFlagSet("gotron", flag.ContinueOnError)
	fs.SetOutput(new(bytes.Buffer))
	registerFlags(fs, &o)
	if err := fs.Parse(args); err != nil {
		t.Fatal(err)
	}
	return fs, &o
}

func build(t *testing.T, args ...string) (gotron.Config, []devAccount) {
	t.Helper()
	fs, o := parseFlags(t, args...)
	cfg, accounts, err := buildConfig(fs, o)
	if err != nil {
		t.Fatal(err)
	}
	return cfg, accounts
}

func TestPrintDefaultConfigAndVersion(t *testing.T) {
	var out, errs bytes.Buffer
	if code := run(context.Background(), []string{"-print-default-config"}, &out, &errs); code != 0 {
		t.Fatalf("print-default-config code=%d errs=%s", code, errs.String())
	}
	s := out.String()
	for _, want := range []string{"mode: devnet", "127.0.0.1:50051", "127.0.0.1:50052", "127.0.0.1:8090", "127.0.0.1:8545",
		"witness_mode:", "witness_allowlist:", "max_buffered_blocks:", "tx_workers:", "tx_queue:",
		"events:", "recent_blocks:", "recent_logs:",
		"limits:", "max_streams: 256", "max_streams_per_conn: 128", "max_connections: 1024",
		"requests_per_second: 0", "burst: 0", "max_concurrent_requests: 1024"} {
		if !strings.Contains(s, want) {
			t.Fatalf("sample config missing %q:\n%s", want, s)
		}
	}
	// The sample must load as a valid config file.
	path := filepath.Join(t.TempDir(), "gotron.yaml")
	if err := os.WriteFile(path, out.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := gotron.LoadConfigFile(path); err != nil {
		t.Fatalf("sample config does not load: %v", err)
	}

	out.Reset()
	if code := run(context.Background(), []string{"-version"}, &out, &errs); code != 0 || !strings.Contains(out.String(), "gotron "+buildVersion()) {
		t.Fatalf("version code=%d out=%q", code, out.String())
	}
}

func TestFlagOverridesYAML(t *testing.T) {
	custom := devAccounts()[0]
	yamlCfg := "mode: devnet\n" +
		"rpc: {grpc: \"127.0.0.1:1111\", http: \"127.0.0.1:2222\", jsonrpc: \"\"}\n" +
		"miner:\n  strategy: interval\n  block_interval: 500ms\n  premine: {" + custom.Address.Base58() + ": 5}\n"
	path := filepath.Join(t.TempDir(), "gotron.yaml")
	if err := os.WriteFile(path, []byte(yamlCfg), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, accounts := build(t, "-config", path, "-grpc", "", "-http", "127.0.0.1:3333", "-mine", "manual", "-block-interval", "2s")
	if cfg.RPC.GRPC != "" {
		t.Fatalf("explicit -grpc \"\" must disable, got %q", cfg.RPC.GRPC)
	}
	if cfg.RPC.HTTP != "127.0.0.1:3333" {
		t.Fatalf("flag http must override yaml 2222, got %q", cfg.RPC.HTTP)
	}
	if cfg.RPC.JSONRPC != "" {
		t.Fatalf("yaml empty jsonrpc must stay disabled, got %q", cfg.RPC.JSONRPC)
	}
	if cfg.RPC.GRPCSolidity != "127.0.0.1:50052" {
		t.Fatalf("untouched solidity keeps server default, got %q", cfg.RPC.GRPCSolidity)
	}
	if cfg.Miner.Strategy != "manual" || cfg.Miner.BlockInterval != 2*time.Second {
		t.Fatalf("miner overrides: %+v", cfg.Miner)
	}
	if accounts != nil || len(cfg.Miner.Premine) != 1 || len(cfg.Miner.UnlockedAccounts) != 0 {
		t.Fatalf("yaml premine must suppress dev accounts: accounts=%v premine=%v", accounts, cfg.Miner.Premine)
	}

	// -no-rpc clears every listener; later explicit rpc flags still win.
	cfg, _ = build(t, "-config", path, "-no-rpc")
	if r := cfg.RPC; r.GRPC+r.GRPCSolidity+r.HTTP+r.JSONRPC != "" {
		t.Fatalf("-no-rpc RPC=%+v", cfg.RPC)
	}
	cfg, _ = build(t, "-config", path, "-no-rpc", "-jsonrpc", "127.0.0.1:9999")
	if cfg.RPC.JSONRPC != "127.0.0.1:9999" || cfg.RPC.GRPC != "" {
		t.Fatalf("-no-rpc + explicit jsonrpc: %+v", cfg.RPC)
	}
}

// P2-13: -no-admin sets RPC.DisableAdmin (and an explicit =false overrides
// a YAML disable_admin:true).
func TestNoAdminFlag(t *testing.T) {
	cfg, _ := build(t, "-no-admin")
	if !cfg.RPC.DisableAdmin {
		t.Fatal("-no-admin did not set DisableAdmin")
	}
	path := filepath.Join(t.TempDir(), "gotron.yaml")
	yamlCfg := "mode: devnet\nrpc: {disable_admin: true}\n"
	if err := os.WriteFile(path, []byte(yamlCfg), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, _ = build(t, "-config", path)
	if !cfg.RPC.DisableAdmin {
		t.Fatal("yaml disable_admin:true not loaded")
	}
	cfg, _ = build(t, "-config", path, "-no-admin=false")
	if cfg.RPC.DisableAdmin {
		t.Fatal("explicit -no-admin=false must override yaml true")
	}
}

func TestNoConfigDefaultsAndDevAccounts(t *testing.T) {
	cfg, accounts := build(t)
	if cfg.Mode != gotron.ModeDevNet {
		t.Fatalf("mode=%s", cfg.Mode)
	}
	if cfg.RPC.GRPC != "127.0.0.1:50051" || cfg.RPC.HTTP != "127.0.0.1:8090" || cfg.RPC.JSONRPC != "127.0.0.1:8545" {
		t.Fatalf("server rpc defaults: %+v", cfg.RPC)
	}
	if len(cfg.Miner.UnlockedAccounts) != devAccountCount || cfg.Miner.UnlockedAccounts[0] != accounts[0].Address.Base58() {
		t.Fatalf("unlocked accounts: %v", cfg.Miner.UnlockedAccounts)
	}
	if len(accounts) != devAccountCount || len(cfg.Miner.Premine) != devAccountCount {
		t.Fatalf("accounts=%d premine=%d", len(accounts), len(cfg.Miner.Premine))
	}
	again := devAccounts()
	for i := range accounts {
		if accounts[i].Address != again[i].Address || accounts[i].PrivateKeyHex != again[i].PrivateKeyHex {
			t.Fatalf("account %d not deterministic", i)
		}
		if cfg.Miner.Premine[accounts[i].Address.Base58()] != devAccountBalanceSUN {
			t.Fatalf("account %d premine mismatch", i)
		}
	}
	seen := map[string]bool{}
	for _, a := range accounts {
		if seen[a.Address.Base58()] {
			t.Fatalf("duplicate dev account %s", a.Address)
		}
		seen[a.Address.Base58()] = true
	}

	// Disabling the only listener keeps dev accounts; fork mode gets none.
	cfg, accounts = build(t, "-grpc", "", "-http", "", "-jsonrpc", "", "-grpc-solidity", "")
	if len(accounts) != devAccountCount {
		t.Fatalf("no-rpc devnet accounts=%d", len(accounts))
	}
	cfg, accounts = build(t, "-mode", "fork", "-fork-http", "http://127.0.0.1:1", "-fork-jsonrpc", "http://127.0.0.1:2")
	if cfg.Mode != gotron.ModeFork || accounts != nil || len(cfg.Miner.Premine) != 0 {
		t.Fatalf("fork: mode=%s accounts=%v premine=%v", cfg.Mode, accounts, cfg.Miner.Premine)
	}
}

func TestRunUsageErrors(t *testing.T) {
	var out, errs bytes.Buffer
	if code := run(context.Background(), []string{"-nope"}, &out, &errs); code != 2 {
		t.Fatalf("bad flag code=%d", code)
	}
	out.Reset()
	errs.Reset()
	if code := run(context.Background(), []string{"positional"}, &out, &errs); code != 2 {
		t.Fatalf("positional code=%d", code)
	}
	if code := run(context.Background(), []string{"-config", "/nonexistent/gotron.yaml"}, &out, &errs); code != 2 {
		t.Fatalf("missing config code=%d", code)
	}
	if code := run(context.Background(), []string{"-mode", "bogus"}, &out, &errs); code != 2 {
		t.Fatalf("bad mode code=%d errs=%s", code, errs.String())
	}
}

func TestDevnetRunAndSignalShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	out := &syncBuffer{}
	var errs bytes.Buffer
	done := make(chan int, 1)
	go func() {
		done <- run(ctx, []string{
			"-grpc", "127.0.0.1:0", "-grpc-solidity", "",
			"-http", "127.0.0.1:0", "-jsonrpc", "127.0.0.1:0",
		}, out, &errs)
	}()

	deadline := time.Now().Add(15 * time.Second)
	grpcAddr := ""
	for time.Now().Before(deadline) {
		select {
		case code := <-done:
			t.Fatalf("run exited early code=%d out=%s errs=%s", code, out.String(), errs.String())
		default:
		}
		s := out.String()
		if strings.Contains(s, "funded dev accounts") {
			for _, line := range strings.Split(s, "\n") {
				if strings.HasPrefix(line, "gRPC:") {
					grpcAddr = strings.TrimSpace(strings.TrimPrefix(line, "gRPC:"))
				}
			}
			if grpcAddr != "" {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if grpcAddr == "" {
		cancel()
		t.Fatalf("no banner/grpc addr; out=%s errs=%s", out.String(), errs.String())
	}
	if !strings.Contains(out.String(), "chain ID:") || !strings.Contains(out.String(), "zksnark FFI:") {
		t.Fatalf("banner incomplete:\n%s", out.String())
	}

	// The CLI node is live: first dev account carries its premine.
	acct := devAccounts()[0]
	conn, err := grpc.NewClient("passthrough:///"+grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	got, err := api.NewWalletClient(conn).GetAccount(context.Background(), &core.Account{Address: acct.Address.Bytes()})
	_ = conn.Close()
	if err != nil {
		t.Fatalf("cli wallet getaccount: %v", err)
	}
	if got.GetBalance() != int64(devAccountBalanceSUN) {
		t.Fatalf("dev account balance=%d want %d", got.GetBalance(), devAccountBalanceSUN)
	}
	if !strings.Contains(out.String(), acct.Address.Base58()) || !strings.Contains(out.String(), acct.PrivateKeyHex) {
		t.Fatalf("banner missing dev account:\n%s", out.String())
	}

	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("shutdown code=%d errs=%s", code, errs.String())
		}
	case <-time.After(15 * time.Second):
		t.Fatal("run did not exit after cancel")
	}
	if !strings.Contains(out.String(), "shutting down") {
		t.Fatalf("no shutdown line:\n%s", out.String())
	}
}

// Clearing the listeners must not turn admin back on or drop the limits.
func TestNoRPCKeepsSafetySettings(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gotron.yaml")
	if err := os.WriteFile(path, []byte("rpc:\n  disable_admin: true\n  limits:\n    max_streams: 7\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, _ := build(t, "-config", path, "-no-rpc", "-jsonrpc", "127.0.0.1:9999")
	if !cfg.RPC.DisableAdmin || cfg.RPC.Limits.MaxStreams != 7 {
		t.Fatalf("%+v", cfg.RPC)
	}
}

func TestResolveVersion(t *testing.T) {
	info := func(v string) *debug.BuildInfo { return &debug.BuildInfo{Main: debug.Module{Version: v}} }
	for _, c := range []struct {
		ldflags string
		info    *debug.BuildInfo
		want    string
	}{
		{"v9.9.9", info("v1.0.0"), "v9.9.9"},
		{"", info("v1.0.0"), "v1.0.0"},
		{"", info("(devel)"), "dev"},
		{"", info(""), "dev"},
		{"", nil, "dev"},
	} {
		if got := resolveVersion(c.ldflags, c.info); got != c.want {
			t.Errorf("resolveVersion(%q, %+v) = %q, want %q", c.ldflags, c.info, got, c.want)
		}
	}
}
