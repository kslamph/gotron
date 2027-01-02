# Third-party notices

gotron's own code is licensed under the MIT License (see [LICENSE](LICENSE)).
Third-party parts, and parts derived from third-party work, keep their own
licenses as described below. The MIT License does not replace them.

## java-tron

Upstream: <https://github.com/tronprotocol/java-tron>, licensed under LGPL-3.0.
Texts: [licenses/LGPL-3.0.txt](licenses/LGPL-3.0.txt), which supplements
[licenses/GPL-3.0.txt](licenses/GPL-3.0.txt).

### Protocol definitions

The Go code in `pb/core/`, `pb/api/` and `pb/p2p/` is generated from java-tron's
protocol files (`protocol/src/main/protos/{core,api}` and `p2p/src/main/proto`)
at commit `7eef75b2bad93c41cf5ffb1df90f376cf29b781a`, the commit pinned in
`scripts/proto-gen.sh`. Those `.proto` files are not copied into this
repository; the script reads them from a java-tron checkout or downloads them.

`proto/gotron/` and `pb/gotron/` are gotron's own definitions and the code
generated from them. `stream.proto` imports java-tron's `core/Tron.proto`.

### Behaviour

The TVM and chain logic are written to follow the behaviour of java-tron.

### JSON format

The parser and codec in `internal/tronjson/` include a Go port of java-tron's
`JsonFormat`
(`framework/src/main/java/org/tron/core/services/http/servlets/JsonFormat.java`).
That file credits Orbitz World Wide (authors Eliran Bivas and Alex Antonov,
based on original code by Wenbo Zhu and Kenton Varda) and carries this notice:

```
  Copyright (c) 2009, Orbitz World Wide
  All rights reserved.
  
  Redistribution and use in source and binary forms, with or without modification,
  are permitted provided that the following conditions are met:

    * Redistributions of source code must retain the above copyright notice,
      this list of conditions and the following disclaimer.
    * Redistributions in binary form must reproduce the above copyright notice,
      this list of conditions and the following disclaimer in the documentation
      and/or other materials provided with the distribution.
    * Neither the name of the Orbitz World Wide nor the names of its contributors
      may be used to endorse or promote products derived from this software
      without specific prior written permission.

  THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS
  "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT
  LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR
  A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT
  OWNER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL,
  SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT
  LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
  DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY
  THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
  (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
  OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
```

## go-ethereum test vectors

The files in `internal/tvm/testdata/geth/` are copied from go-ethereum v1.17.0,
`core/vm/testdata/precompiles` (LGPL-3.0); `p256Verify.json` is truncated to 40
cases. See that directory's `README`. Upstream:
<https://github.com/ethereum/go-ethereum>.

## Go standard library and runtime

Binaries include the Go runtime and standard library:
[licenses/go/LICENSE](licenses/go/LICENSE),
[licenses/go/PATENTS](licenses/go/PATENTS).

## Go modules linked into the gotron binary

These are the modules linked into `./cmd/gotron` for linux and darwin on amd64
and arm64. Release binaries are built with `CGO_ENABLED=0`; `github.com/DataDog/zstd`
is linked only when building with cgo. The license and notice files of each
module are copied under `licenses/modules/<module path>/`. Some of them cover
subdirectories of a module that may not be linked into the binary.

go-ethereum is one of these modules; see its `COPYING.LESSER` and `COPYING`.

| Module | Version | Files |
| --- | --- | --- |
| `github.com/DataDog/zstd` | v1.5.7 | [LICENSE](licenses/modules/github.com/DataDog/zstd/LICENSE) |
| `github.com/beorn7/perks` | v1.0.1 | [LICENSE](licenses/modules/github.com/beorn7/perks/LICENSE) |
| `github.com/bits-and-blooms/bitset` | v1.30.2 | [LICENSE](licenses/modules/github.com/bits-and-blooms/bitset/LICENSE) |
| `github.com/cespare/xxhash/v2` | v2.3.0 | [LICENSE.txt](licenses/modules/github.com/cespare/xxhash/v2/LICENSE.txt) |
| `github.com/cockroachdb/errors` | v1.14.0 | [LICENSE](licenses/modules/github.com/cockroachdb/errors/LICENSE) |
| `github.com/cockroachdb/fifo` | v0.0.0-20240816210425-c5d0cb0b6fc0 | [LICENSE](licenses/modules/github.com/cockroachdb/fifo/LICENSE) |
| `github.com/cockroachdb/logtags` | v0.0.0-20241215232642-bb51bb14a506 | [LICENSE](licenses/modules/github.com/cockroachdb/logtags/LICENSE) |
| `github.com/cockroachdb/pebble` | v1.1.5 | [LICENSE](licenses/modules/github.com/cockroachdb/pebble/LICENSE), [internal/arenaskl/LICENSE](licenses/modules/github.com/cockroachdb/pebble/internal/arenaskl/LICENSE), [internal/cache/LICENSE](licenses/modules/github.com/cockroachdb/pebble/internal/cache/LICENSE) |
| `github.com/cockroachdb/redact` | v1.1.8 | [LICENSE](licenses/modules/github.com/cockroachdb/redact/LICENSE) |
| `github.com/cockroachdb/tokenbucket` | v0.0.0-20250429170803-42689b6311bb | [LICENSE](licenses/modules/github.com/cockroachdb/tokenbucket/LICENSE) |
| `github.com/consensys/gnark-crypto` | v0.22.0 | [LICENSE](licenses/modules/github.com/consensys/gnark-crypto/LICENSE) |
| `github.com/decred/dcrd/dcrec/secp256k1/v4` | v4.4.1 | [LICENSE](licenses/modules/github.com/decred/dcrd/dcrec/secp256k1/v4/LICENSE) |
| `github.com/ethereum/go-ethereum` | v1.17.12 | [AUTHORS](licenses/modules/github.com/ethereum/go-ethereum/AUTHORS), [COPYING](licenses/modules/github.com/ethereum/go-ethereum/COPYING), [COPYING.LESSER](licenses/modules/github.com/ethereum/go-ethereum/COPYING.LESSER), [crypto/bn256/LICENSE](licenses/modules/github.com/ethereum/go-ethereum/crypto/bn256/LICENSE), [crypto/bn256/cloudflare/LICENSE](licenses/modules/github.com/ethereum/go-ethereum/crypto/bn256/cloudflare/LICENSE), [crypto/ecies/LICENSE](licenses/modules/github.com/ethereum/go-ethereum/crypto/ecies/LICENSE), [crypto/keccak/LICENSE](licenses/modules/github.com/ethereum/go-ethereum/crypto/keccak/LICENSE), [crypto/secp256k1/LICENSE](licenses/modules/github.com/ethereum/go-ethereum/crypto/secp256k1/LICENSE), [crypto/secp256k1/libsecp256k1/COPYING](licenses/modules/github.com/ethereum/go-ethereum/crypto/secp256k1/libsecp256k1/COPYING), [metrics/LICENSE](licenses/modules/github.com/ethereum/go-ethereum/metrics/LICENSE), [metrics/influxdb/LICENSE](licenses/modules/github.com/ethereum/go-ethereum/metrics/influxdb/LICENSE) |
| `github.com/getsentry/sentry-go` | v0.50.1 | [LICENSE](licenses/modules/github.com/getsentry/sentry-go/LICENSE) |
| `github.com/gogo/protobuf` | v1.3.2 | [AUTHORS](licenses/modules/github.com/gogo/protobuf/AUTHORS), [LICENSE](licenses/modules/github.com/gogo/protobuf/LICENSE) |
| `github.com/golang/snappy` | v1.0.1-0.20261222110205-55347f87e196 | [AUTHORS](licenses/modules/github.com/golang/snappy/AUTHORS), [LICENSE](licenses/modules/github.com/golang/snappy/LICENSE) |
| `github.com/holiman/uint256` | v1.3.2 | [AUTHORS](licenses/modules/github.com/holiman/uint256/AUTHORS), [COPYING](licenses/modules/github.com/holiman/uint256/COPYING) |
| `github.com/klauspost/compress` | v1.21.0 | [LICENSE](licenses/modules/github.com/klauspost/compress/LICENSE), [gzhttp/LICENSE](licenses/modules/github.com/klauspost/compress/gzhttp/LICENSE), [internal/lz4ref/LICENSE](licenses/modules/github.com/klauspost/compress/internal/lz4ref/LICENSE), [internal/snapref/LICENSE](licenses/modules/github.com/klauspost/compress/internal/snapref/LICENSE), [s2/LICENSE](licenses/modules/github.com/klauspost/compress/s2/LICENSE), [s2/cmd/internal/filepathx/LICENSE](licenses/modules/github.com/klauspost/compress/s2/cmd/internal/filepathx/LICENSE), [s2/cmd/internal/readahead/LICENSE](licenses/modules/github.com/klauspost/compress/s2/cmd/internal/readahead/LICENSE), [snappy/AUTHORS](licenses/modules/github.com/klauspost/compress/snappy/AUTHORS), [snappy/LICENSE](licenses/modules/github.com/klauspost/compress/snappy/LICENSE), [snappy/xerial/LICENSE](licenses/modules/github.com/klauspost/compress/snappy/xerial/LICENSE), [zstd/internal/xxhash/LICENSE.txt](licenses/modules/github.com/klauspost/compress/zstd/internal/xxhash/LICENSE.txt) |
| `github.com/kr/pretty` | v0.3.1 | [License](licenses/modules/github.com/kr/pretty/License) |
| `github.com/kr/text` | v0.2.0 | [License](licenses/modules/github.com/kr/text/License) |
| `github.com/kslamph/tron-zksnark` | v0.0.0-20270102020842-636953bca11e | [LICENSE](licenses/modules/github.com/kslamph/tron-zksnark/LICENSE), [THIRD_PARTY_NOTICES.md](licenses/modules/github.com/kslamph/tron-zksnark/THIRD_PARTY_NOTICES.md) |
| `github.com/munnerz/goautoneg` | v0.0.0-20191010083416-a7dc8b61c822 | [LICENSE](licenses/modules/github.com/munnerz/goautoneg/LICENSE) |
| `github.com/pandatix/go-abnf` | v0.6.0 | [LICENSE](licenses/modules/github.com/pandatix/go-abnf/LICENSE) |
| `github.com/pkg/errors` | v0.9.1 | [LICENSE](licenses/modules/github.com/pkg/errors/LICENSE) |
| `github.com/prometheus/client_golang` | v1.25.0 | [LICENSE](licenses/modules/github.com/prometheus/client_golang/LICENSE), [NOTICE](licenses/modules/github.com/prometheus/client_golang/NOTICE), [internal/github.com/golang/gddo/LICENSE](licenses/modules/github.com/prometheus/client_golang/internal/github.com/golang/gddo/LICENSE) |
| `github.com/prometheus/client_model` | v0.6.3 | [LICENSE](licenses/modules/github.com/prometheus/client_model/LICENSE), [NOTICE](licenses/modules/github.com/prometheus/client_model/NOTICE) |
| `github.com/prometheus/common` | v0.75.0 | [LICENSE](licenses/modules/github.com/prometheus/common/LICENSE), [NOTICE](licenses/modules/github.com/prometheus/common/NOTICE) |
| `github.com/prometheus/procfs` | v0.23.0 | [LICENSE](licenses/modules/github.com/prometheus/procfs/LICENSE), [NOTICE](licenses/modules/github.com/prometheus/procfs/NOTICE) |
| `github.com/rogpeppe/go-internal` | v1.16.0 | [LICENSE](licenses/modules/github.com/rogpeppe/go-internal/LICENSE) |
| `golang.org/x/crypto` | v0.62.0 | [LICENSE](licenses/modules/golang.org/x/crypto/LICENSE), [PATENTS](licenses/modules/golang.org/x/crypto/PATENTS) |
| `golang.org/x/exp` | v0.0.0-20261221221335-b60be12c2001 | [LICENSE](licenses/modules/golang.org/x/exp/LICENSE), [PATENTS](licenses/modules/golang.org/x/exp/PATENTS) |
| `golang.org/x/net` | v0.65.0 | [LICENSE](licenses/modules/golang.org/x/net/LICENSE), [PATENTS](licenses/modules/golang.org/x/net/PATENTS) |
| `golang.org/x/sync` | v0.25.0 | [LICENSE](licenses/modules/golang.org/x/sync/LICENSE), [PATENTS](licenses/modules/golang.org/x/sync/PATENTS) |
| `golang.org/x/sys` | v0.51.0 | [LICENSE](licenses/modules/golang.org/x/sys/LICENSE), [PATENTS](licenses/modules/golang.org/x/sys/PATENTS) |
| `golang.org/x/text` | v0.45.0 | [LICENSE](licenses/modules/golang.org/x/text/LICENSE), [PATENTS](licenses/modules/golang.org/x/text/PATENTS) |
| `google.golang.org/genproto/googleapis/rpc` | v0.0.0-20261221170044-6871568f69e5 | [LICENSE](licenses/modules/google.golang.org/genproto/googleapis/rpc/LICENSE) |
| `google.golang.org/grpc` | v1.86.0 | [AUTHORS](licenses/modules/google.golang.org/grpc/AUTHORS), [LICENSE](licenses/modules/google.golang.org/grpc/LICENSE), [NOTICE.txt](licenses/modules/google.golang.org/grpc/NOTICE.txt) |
| `google.golang.org/protobuf` | v1.36.12 | [LICENSE](licenses/modules/google.golang.org/protobuf/LICENSE), [PATENTS](licenses/modules/google.golang.org/protobuf/PATENTS) |
| `gopkg.in/yaml.v3` | v3.0.1 | [LICENSE](licenses/modules/gopkg.in/yaml.v3/LICENSE), [NOTICE](licenses/modules/gopkg.in/yaml.v3/NOTICE) |
