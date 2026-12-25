package gotron

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func load(t *testing.T, yaml string) (Config, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "gotron.yaml")
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	return LoadConfigFile(path)
}

func TestLoadConfigModes(t *testing.T) {
	dev, err := load(t, `
mode: devnet
data_dir: /tmp/gotron
rpc: {grpc: "127.0.0.1:1", jsonrpc: "127.0.0.1:2"}
miner:
  strategy: interval
  block_interval: 500ms
  premine:
    `+aliceKey.Address().Base58()+`: 1000000
    "`+bobKey.Address().Hex()+`": 2
  chain_parameters: {getEnergyFee: 420}
`)
	if err != nil {
		t.Fatal(err)
	}
	p, err := dev.premine()
	if err != nil || p[aliceKey.Address()] != 1_000_000 || p[bobKey.Address()] != 2 {
		t.Fatalf("premine %v %v", p, err)
	}
	if dev.Miner.BlockInterval != 500*time.Millisecond || dev.RPC.HTTP != "127.0.0.1:8090" || dev.RPC.GRPC != "127.0.0.1:1" {
		t.Fatalf("%+v", dev)
	}

	fork, err := load(t, `
mode: fork
fork:
  http_url: https://nile.trongrid.io
  jsonrpc_url: https://nile.trongrid.io/jsonrpc
  api_key_env: TRON_API_KEY
  timeout: 20s
`)
	if err != nil || fork.Fork.Timeout != 20*time.Second || fork.Miner.Strategy != MiningAutomine {
		t.Fatalf("%+v %v", fork.Fork, err)
	}

	f, err := load(t, `
mode: follower
network: nile
p2p: {max_peers: 4, seed_nodes: ["127.0.0.1:18889"]}
fallback: {grpc: "127.0.0.1:50051", grpc_solidity: "127.0.0.1:50061"}
`)
	if err != nil {
		t.Fatal(err)
	}
	n, err := f.network()
	if err != nil || n.Name != "nile" || len(n.Seeds) != 1 || n.ID != 201910292 || f.P2P.MaxPeers != 4 {
		t.Fatalf("%+v %v", n, err)
	}

	if c, err := load(t, "mode: follower\n"); err != nil || c.Network != NetworkMainnet {
		t.Fatalf("follower default: %+v %v", c, err)
	}
	if c, err := load(t, ""); err != nil || c.Mode != ModeDevNet {
		t.Fatalf("empty file: %+v %v", c, err)
	}
}

func TestLoadConfigErrors(t *testing.T) {
	for name, yaml := range map[string]string{
		"unknown key":     "mode: devnet\nminer: {strategey: manual}\n",
		"mode":            "mode: archive\n",
		"network":         "mode: follower\nnetwork: ropsten\n",
		"strategy":        "mode: devnet\nminer: {strategy: pow}\n",
		"premine address": "mode: devnet\nminer: {premine: {nope: 1}}\n",
		"witness key":     "mode: devnet\nminer: {witness_key: zz}\n",
		"fork url":        "mode: fork\n",
		"fork data dir":   "mode: fork\ndata_dir: x\nfork: {http_url: http://x}\n",
		"shasta":          "mode: follower\nnetwork: shasta\n",
		"seed":            "mode: follower\np2p: {seed_nodes: [localhost]}\n",
	} {
		if _, err := load(t, yaml); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	_, err := load(t, "mode: devnet\nminer: {witness_key: deadbeefsecret}\n")
	if err == nil || strings.Contains(err.Error(), "deadbeef") {
		t.Fatalf("key echoed: %v", err)
	}
}
