# Architecture

gotron is a library first: `pkg/gotron` assembles a node from the packages
under `internal/`, and `cmd/gotron` is a thin CLI over it.

## Layers

```text
cmd/gotron            flags and YAML
      |
pkg/gotron            Node: configuration, lifecycle, listeners, limits
      |
gateways              internal/gateway/{trngrpc,streamgrpc,trnhttp,ethjsonrpc}
      |
internal/backend      one protocol-independent service contract
      |
internal/engine       DevBackend (devnet, fork) | FollowerBackend
      |                          |                        |
      |                    internal/devchain      internal/follower
      |                          |                        |
      |                    internal/actuator        internal/p2p
      |                          |
      |                    internal/tvm, internal/state
      |
shared                internal/eventbus, internal/forkfetch, internal/tronjson
primitives            pkg/tron, pkg/crypto, pb/
```

Gateways only translate between a wire protocol and `backend.Backend`; the SDK
uses the same contract. A feature a mode cannot provide returns an error from
the backend (for example, state queries on a follower without a fallback).

## Directories

| Path | Contents |
|---|---|
| `cmd/gotron` | CLI: flags, YAML loading, development accounts, startup banner. |
| `pkg/gotron` | Embeddable SDK: `Node`, `Config`, subscriptions, gateway wiring, connection and rate limits. |
| `pkg/tron` | Value types: addresses, hashes, SUN amounts. |
| `pkg/crypto` | SHA-256, Keccak-256, secp256k1 signing and recovery. |
| `internal/backend` | The service contract, shared errors and the upstream-fallback decorator. |
| `internal/engine` | Adapts `devchain` and `follower` to the backend contract. |
| `internal/devchain` | Block producer: genesis or fork anchor, mempool, mining strategies, persistence, admin controls. |
| `internal/actuator` | Transaction pipeline: validation, fee billing, system contract execution. |
| `internal/tvm` | TRON virtual machine and precompiles, following java-tron. Defines the `StateDB` interface it runs against. |
| `internal/state` | Implements `tvm.StateDB` as a journaled overlay over memory, Pebble or fork backends. |
| `internal/forkfetch` | Lazy, cached reads of remote chain state. |
| `internal/follower` | Stateless chain tracking: verification, fork choice, solidity, pending transactions. |
| `internal/p2p` | TRON peer-to-peer protocol: framing, handshake, gossip, DNS and UDP discovery. |
| `internal/eventbus` | In-process block, pending-transaction and log streams with replay. |
| `internal/tronjson` | java-tron's HTTP JSON format. |
| `internal/gateway` | The four gateways. |
| `internal/zksnark` | Shielded-precompile parsing and frontier updates, backed by pure-Go `github.com/kslamph/tron-zksnark` (embedded verifying keys, no parameter files). |
| `pb/` | Generated protobuf and gRPC code (java-tron's `core`, `api`, `p2p`, plus `gotron/v1`). |
| `proto/gotron/v1` | gotron's `StreamService` and `AdminService` definitions. |
| `scripts/` | Protobuf generation. |
| `e2e/` | Black-box acceptance tests, in a separate Go module. |

## Data flow

### Devnet

1. A transaction arrives through a gateway or the SDK and reaches
   `DevBackend`.
2. `devchain` admits it to the mempool and, according to the mining strategy,
   produces a block.
3. `actuator` validates, bills and executes each transaction, running contracts
   in `tvm` against `state`.
4. Blocks, pending transactions and logs are published on `eventbus`, which
   feeds gRPC streams, JSON-RPC filters and SDK subscriptions.

State lives in memory, or in Pebble when a data directory is set.

### Fork

The same pipeline as devnet, anchored at an upstream block. When `state` does
not hold an account, contract or storage slot, `forkfetch` reads it from the
upstream (java-tron HTTP for accounts and code, JSON-RPC for storage) and
caches it. Writes stay local.

### Follower

1. `p2p` discovers and connects to peers and receives block and transaction
   gossip.
2. `follower` verifies blocks (transaction root and witness signature) and
   recovers transaction signatures, handles out-of-order arrival and
   reorganizations, and advances the solid block once enough distinct witnesses
   have built on it.
3. It publishes the results on `eventbus` and keeps a window of recent blocks.
4. `FollowerBackend` serves that window and broadcasts transactions to peers.
   With upstreams configured, a decorator forwards state and receipt queries,
   supplies contract logs, and checks first that each upstream is on the same
   chain.

A follower does not execute transactions.
