# gotron

[![Go Reference](https://pkg.go.dev/badge/github.com/kslamph/gotron.svg)](https://pkg.go.dev/github.com/kslamph/gotron)
[![codecov](https://codecov.io/gh/kslamph/gotron/branch/main/graph/badge.svg)](https://codecov.io/gh/kslamph/gotron)
[![tests](https://github.com/kslamph/gotron/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/kslamph/gotron/actions/workflows/tests.yml)
[![checks](https://github.com/kslamph/gotron/actions/workflows/checks.yml/badge.svg?branch=main)](https://github.com/kslamph/gotron/actions/workflows/checks.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](./LICENSE)

A TRON node in Go, shipped as a single binary and an embeddable library: run a
local devnet, fork a live network, or follow one over P2P.

- [Part 1: running a node](#part-1-running-a-node)
- [Part 2: developing](#part-2-developing)

# Part 1: running a node

## Features

| Mode | What it is |
|---|---|
| `devnet` (default) | A local TRON chain that mines your transactions: automine, interval or manual. `-datadir` persists it across restarts. |
| `fork` | A local chain anchored at a block of a live network. Accounts, contract code and storage are read lazily from the upstream; new transactions execute locally. |
| `follower` | A stateless P2P follower of mainnet, Nile or another network: tracks recent blocks, streams them, and relays broadcasts to peers. |

| Gateway | Default address | What it serves |
|---|---|---|
| TRON gRPC | `127.0.0.1:50051` | java-tron `Wallet`, `WalletSolidity`, `Database` and `Network` services. |
| TRON gRPC, solidity only | `127.0.0.1:50052` | `WalletSolidity` alone (also available on `:50051`). |
| Streaming and admin gRPC | `127.0.0.1:50051` | `gotron.v1.StreamService` (blocks, pending transactions, contract logs, broadcast stream) and `AdminService` (devnet/fork controls). |
| TRON HTTP REST | `127.0.0.1:8090` | java-tron HTTP API (`/wallet/*`, `/walletsolidity/*`) with the `visible` Base58/hex convention. |
| Ethereum JSON-RPC | `127.0.0.1:8545` | `eth_*` and `net_*` methods over HTTP, including polling filters, plus development helpers. |

The gateways cover a subset of java-tron's and Ethereum's APIs, not every
method. Use any standard TRON client, or an Ethereum client for JSON-RPC.

Shielded TRC-20 contracts work in devnet and fork mode: the TVM shielded
precompiles (`0x1000001` to `0x1000004`) are backed by the pure-Go
[tron-zksnark](https://github.com/kslamph/tron-zksnark) module, whose embedded
Sapling verifying keys mean no parameter files are needed. The cryptography
has not been audited. Follower mode does not execute contracts.
java-tron's gRPC helper methods for shielded transactions
(`CreateShieldedTransaction*`, `CreateShieldedContractParameters*`,
`GetNewShieldedAddress`, `ScanShieldedTRC20NotesBy*`,
`IsShieldedTRC20ContractNoteSpent` and
`GetTriggerInputForShieldedTRC20Contract`) are not served: clients build
proofs locally instead, for example with tron-zksnark, and call the shielded
contract through the normal paths.

## Limitations

> - **Follower mode is stateless.** It keeps no account state, contract
>   storage, receipts or history, only a window of recent blocks. It does not
>   run the TVM, does not check the witness schedule, and is not a substitute
>   for a full node.
> - **Devnet and fork are development chains.** They do not take part in a
>   network's consensus, and there is no maintenance cycle.
> - **No TLS and no authentication** on any listener. See
>   [Exposing a node](#exposing-a-node).

## Install

Download a prebuilt binary from
[GitHub Releases](https://github.com/kslamph/gotron/releases); no Go toolchain
is needed. Each release has `gotron_<version>_<os>_<arch>.tar.gz` archives for
linux and darwin on amd64 and arm64, and a `checksums.txt` with their SHA-256
sums.

```sh
VERSION=0.4.0   # release to install, without the leading "v"
OS=linux        # linux or darwin
ARCH=amd64      # amd64 or arm64
FILE=gotron_${VERSION}_${OS}_${ARCH}.tar.gz
URL=https://github.com/kslamph/gotron/releases/download/v${VERSION}

curl -fLO "$URL/$FILE"
curl -fLO "$URL/checksums.txt"
sha256sum --ignore-missing -c checksums.txt   # macOS: shasum -a 256 --ignore-missing -c checksums.txt
mkdir -p gotron && tar -xzf "$FILE" -C gotron
cd gotron
./gotron -version
```

Optionally, with the [GitHub CLI](https://cli.github.com), check that the
archive was built by this repository's release workflow (from the same
gotron directory):

```sh
gh attestation verify "../$FILE" --repo kslamph/gotron
```

To build it yourself, see [Build from source](#build-from-source).

## Quickstart

### Devnet

```sh
./gotron
```

With no arguments this starts an automining devnet on the ports above and
prints its addresses, chain ID and ten funded development accounts. Account
*i* has the private key `SHA256("gotron-devnet-account-<i>")` and 10,000 TRX.
These keys are public: **never use them on a real network.**

The accounts are also *unlocked*: `eth_accounts` lists them and
`eth_sendTransaction` sends from them without a signature. They are created
only in devnet mode when no premine is configured. For your own accounts, set
`miner.premine` and `miner.unlocked_accounts`.

```sh
./gotron -datadir ./data                        # persist the chain
./gotron -mine manual                           # mine only when asked
./gotron -mine interval -block-interval 3s      # mine on a timer
```

With `-datadir`, a restart keeps the genesis, chain ID, blocks, receipts,
proposals and time offset. Pending transactions are not kept, and
snapshot/revert is unavailable.

Ctrl-C (SIGINT or SIGTERM) shuts the node down gracefully.

### Fork a live network

```sh
./gotron -mode fork \
  -fork-http https://nile.trongrid.io \
  -fork-jsonrpc https://nile.trongrid.io/jsonrpc
```

`-fork-http` is required; `-fork-jsonrpc` is needed to read contract storage.
If your provider wants an API key, put it in an environment variable and name
that variable in `fork.api_key_env`.

Public java-tron nodes serve no historical state, so accounts, code and storage
are always read at the upstream's *latest* state. `-fork-block <num>` anchors
the chain at an older block, and is refused unless you accept that mismatch with
`-fork-allow-latest`. A value is cached when first read, so different slots can
come from different upstream heights. `-datadir` is not supported in fork mode.

### Follow a live network

```sh
./gotron -mode follower -network nile
./gotron -mode follower -network mainnet -fallback-grpc fullnode.example:50051
```

`-network` accepts `mainnet` (default), `nile`, `shasta` or `custom`. `shasta`
and `custom` have no built-in parameters: set `p2p.network_id`,
`p2p.genesis_id` and `p2p.seed_nodes`.

`-fallback-grpc host:port` names a java-tron full node of the same network. It
is optional, but changes what a follower can do:

| | With a fallback | Without |
|---|---|---|
| Block signers (`p2p.witness_mode`) | Checked against the active witnesses' signing keys from the upstream. | Any recoverable signature is accepted, with a warning at start: a peer can feed you a fake branch. `allowlist` mode avoids this. |
| Contract logs | Live log subscriptions, with removed events after a reorg. | Unsupported. |
| Missed blocks | Fetched by height from the upstream. | Fetched from peers. |
| State and receipt queries | Forwarded upstream. | Unsupported. |

Instead of one full node, `fallback.grpc_nodes` lists several in YAML (then
leave `fallback.grpc` unset; the `-fallback-grpc` flag overrides the list):

```yaml
fallback:
  grpc_nodes:
    - fullnode-a.example:50051
    - grpcs://fullnode-b.example:443 # TLS
  grpc_node_interval: 350ms # default
```

`grpcs://` selects TLS and `grpc://` plaintext for one node; an entry without
either follows `fallback.tls`.

Each call goes to the node expected to answer first, from measured latency and
the wait for its next permitted call, so near nodes carry the normal load and
far ones the overflow. `grpc_node_interval` is the least time between two calls
to one node; the default suits public nodes that allow 3 requests per second,
so lower it for your own. The limit usually applies per client IP address:
other clients behind the same address use it up too. Failed calls move to
another node, unusually slow ones are repeated on an idle node, and nodes that
keep failing, fall behind or serve another chain are left out.

Further upstreams are set in YAML only: contract storage reads such as
`eth_getStorageAt` need `fallback.jsonrpc`, a WalletSolidity upstream is
`fallback.grpc_solidity`, and both single gRPC upstreams use TLS only
with `fallback.tls: true`. `fallback.api_key_env` names an environment variable
holding a TRON-PRO-API-KEY; it is sent only to a fallback upstream whose
host is `trongrid.io` or a subdomain of it (each upstream is checked
separately) and is withheld, with a startup log line naming the field, from
any other upstream such as a private proxy. State and receipt queries on
`/walletsolidity` and `WalletSolidity` are forwarded only to the solidity
gRPC upstream (`fallback.grpc_solidity`) and fail without it.

- Logs and forwarded state are the upstream's word; the follower cannot verify
  them.
- In the default witness mode, a follower with a fallback does not start while
  the upstream is unreachable.
- Signatures are checked, the witness schedule is not. Fork choice goes by
  height, so a misbehaving witness (anyone, without signer checks) can lead the
  head onto its own branch for a while. When it matters, act on solid blocks,
  which by default need 19 distinct witnesses.
- Post-quantum block signatures (java-tron's `pq_auth_sig`) cannot be verified.
  With signer checks such a block is refused from peers and fetched from the
  fallback, so it arrives late; `allowlist` and `strict` modes stop at it.

## Configuration

```sh
./gotron -print-default-config > gotron.yaml
./gotron -config gotron.yaml -grpc ""      # flags override the file
./gotron -h                                # all flags
```

- A flag you pass overrides the YAML file. The file must still be valid by
  itself: for example, a file with `mode: fork` needs `fork.http_url` even if
  you pass `-fork-http`.
- Unknown YAML keys are errors.
- An address set to `""` (flag or YAML) disables that listener. `-no-rpc`
  disables all of them.
- `-print-default-config` prints devnet defaults. To run a follower from a
  file, set `network` as well as `mode`.

| Port (default) | Flag | YAML key |
|---|---|---|
| `127.0.0.1:50051` gRPC | `-grpc` | `rpc.grpc` |
| `127.0.0.1:50052` WalletSolidity gRPC | `-grpc-solidity` | `rpc.grpc_solidity` |
| `127.0.0.1:8090` HTTP REST | `-http` | `rpc.http` |
| `127.0.0.1:8545` JSON-RPC | `-jsonrpc` | `rpc.jsonrpc` |

> **Protect your config file.** `miner.witness_key` is a plaintext private key.
> Restrict the file's permissions (`chmod 600 gotron.yaml`) and keep it out of
> version control. If it is empty, blocks are signed with a published
> development key.

### Development helpers (JSON-RPC, devnet and fork)

| Methods | Notes |
|---|---|
| `evm_snapshot`, `evm_revert` | Also `anvil_*`. Not available with `-datadir`. |
| `evm_mine`, `anvil_mine` | `evm_mine` takes a timestamp in seconds, `anvil_mine` a block count. |
| `evm_increaseTime`, `anvil_increaseTime`, `tron_increaseTimeMs` | Move chain time forward. |
| `evm_setNextBlockTimestamp`, `evm_setAutomine`, `anvil_getAutomine` | The first is also `anvil_*`. The two setters are not kept across a restart. |
| `anvil_setBalance`, `tron_setAccountBalance` | Balances are in SUN. |
| `anvil_setCode`, `anvil_setStorageAt` | Also `hardhat_*`. |
| `anvil_impersonateAccount`, `anvil_stopImpersonatingAccount` | Also `hardhat_*`. Then use `eth_sendTransaction`; other broadcast paths still require a signature. |
| `tron_setReward` `[address, SUN]` | Sets what `WithdrawBalance` pays; votes alone earn nothing. |
| `tron_setChainParameter` | Changes a chain parameter. |

`eth_sendTransaction` takes `value` in SUN and `gas` as an energy limit.

## Exposing a node

The defaults are meant for loopback use. Before anyone else can reach a
listener:

- **Disable admin** with `-no-admin` (`rpc.disable_admin`). Otherwise anyone can
  rewrite state and spend from unlocked accounts.
- **Replace the development accounts** on a devnet by setting your own
  `miner.premine`. `-no-admin` does not help against the default accounts:
  their private keys are public, so anyone can sign transactions for them.
- **Set rate limits** (`rpc.limits`, YAML only). `requests_per_second` is per
  client IP and off by default; it covers HTTP, JSON-RPC (each batch entry
  counts) and unary gRPC. `max_connections`, `max_streams`,
  `max_streams_per_conn` and `max_concurrent_requests` have defaults.
  `max_connections` is per listener and `max_streams_per_conn` per connection;
  `max_streams` and `max_concurrent_requests` are totals over all listeners.
  None of these is per client, so one client can use them up.
- **Put a reverse proxy in front** for TLS, authentication and per-client
  limits. The node sees the proxy's address and ignores `X-Forwarded-For`, so
  behind a proxy all clients share one `requests_per_second` bucket: do the
  per-client limiting in the proxy.

# Part 2: developing

## Build from source

Building needs the Go version named in [`go.mod`](go.mod) or newer.

```sh
git clone https://github.com/kslamph/gotron.git
cd gotron
go build -o gotron ./cmd/gotron
```

Or install straight into `$GOBIN`:

```sh
go install github.com/kslamph/gotron/cmd/gotron@latest
```

## Build and test

```sh
go vet ./...
go test ./...
go test -race ./...
```

Tests that need a live network are skipped unless enabled:

| Variable | Tests |
|---|---|
| `GOTRON_LIVE_P2P=1` | P2P handshake, discovery and broadcast. |
| `GOTRON_LIVE_FOLLOWER=1` | Follower against a live network. |
| `GOTRON_LIVE_NILE=1` | Fork fetching from Nile. |

The end-to-end suite is a separate module that drives a node with an external
client library, keeping that dependency out of the main module:

```sh
cd e2e && go test ./...
```

Its shielded TRC-20 scenario creates proofs, so it needs TRON's two Sapling
parameter files. `TRON_ZKSNARK_PARAMS` names their directory; without it the
scenario is skipped.

## Regenerating protobufs

```sh
scripts/proto-gen.sh
```

This regenerates `pb/` from a pinned java-tron commit and `proto/gotron/v1`.
Without `JAVATRON_DIR` the script downloads the pinned commit. To use a local
java-tron checkout, set `JAVATRON_DIR` to it and check out that commit; the
script only warns about a different one.

## Architecture

All gateways and the SDK share one backend interface, implemented by a block
producer engine (devnet, fork) and a follower engine. See
[ARCHITECTURE.md](ARCHITECTURE.md).

## Go SDK (`pkg/gotron`)

`DefaultConfig` opens no listening sockets. Set `Config.RPC` addresses to bind
gateways, or use `InProcessGRPC` for a connection without ports.

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pkg/gotron"
)

func main() {
	ctx := context.Background()

	node, err := gotron.New(gotron.DefaultConfig(gotron.ModeDevNet))
	if err != nil {
		log.Fatal(err)
	}
	if err := node.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer node.Stop(ctx)

	// gRPC over an in-memory pipe: Wallet, WalletSolidity, StreamService
	// and AdminService on one *grpc.ClientConn.
	conn, err := node.InProcessGRPC()
	if err != nil {
		log.Fatal(err)
	}
	wallet := api.NewWalletClient(conn)
	blk, err := wallet.GetNowBlock(ctx, &api.EmptyMessage{})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("height", blk.GetBlockHeader().GetRawData().GetNumber())

	// In-process subscription to new head blocks.
	sub, err := node.SubscribeBlocks(ctx, gotron.BlockSubOpts{IncludeTransactions: true})
	if err != nil {
		log.Fatal(err)
	}
	defer sub.Close()

	// Admin controls (devnet and fork).
	if admin, ok := node.Admin(); ok {
		if _, err := admin.Mine(ctx, 1, 0); err != nil {
			log.Fatal(err)
		}
	}
	for ev := range sub.C() {
		if ev.Type == gotron.BlockNew {
			fmt.Println("new block", ev.Height)
			break
		}
	}
}
```

For a node with the standard server configuration:

```go
cfg := gotron.DefaultServerConfig(gotron.ModeDevNet)
cfg.RPC.GRPC = "127.0.0.1:0" // ephemeral port
node, err := gotron.New(cfg)
if err != nil {
	log.Fatal(err)
}
if err := node.Start(ctx); err != nil {
	log.Fatal(err)
}
defer node.Stop(ctx)
addr := node.GRPCAddr() // also SolidityGRPCAddr, HTTPAddr, JSONRPCAddr
```

The SDK does not seed the CLI's development accounts; set
`Config.Miner.Premine` yourself. A follower node reports its health through
`Node.FollowerStats()`, and a log subscription that cannot continue without a
gap ends with `gotron.ErrLogsInterrupted`.

## License

gotron's own code is released under the [MIT License](LICENSE). Third-party
parts, and parts derived from third-party work, keep their own licenses; see
[THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
