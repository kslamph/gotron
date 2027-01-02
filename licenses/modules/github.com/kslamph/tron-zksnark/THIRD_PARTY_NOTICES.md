# Third-party notices

## Ported code

Parts of this module are Go ports of the Rust crates below. All of them are
licensed under MIT or Apache-2.0, at the user's option; this module uses them
under the MIT license. Each ported file names its origin in a comment.

| Crate | Version | Copyright | Ported into |
|---|---|---|---|
| [bellman](https://github.com/zkcrypto/bellman) | 0.14.0 | its contributors | `internal/gadgets`, `internal/groth16` |
| [sapling-crypto](https://github.com/zcash/sapling-crypto) | 0.7.0 | its contributors | `internal/circuit`, `pedersen`, `jubjub` |
| [jubjub](https://github.com/zkcrypto/jubjub) | 0.10.0 | its contributors | `jubjub` |
| [redjubjub](https://github.com/ZcashFoundation/redjubjub) | 0.8.0 | Zcash Foundation and its contributors | `redjubjub` |

bellman, sapling-crypto and jubjub:

```
Permission is hereby granted, free of charge, to any
person obtaining a copy of this software and associated
documentation files (the "Software"), to deal in the
Software without restriction, including without
limitation the rights to use, copy, modify, merge,
publish, distribute, sublicense, and/or sell copies of
the Software, and to permit persons to whom the Software
is furnished to do so, subject to the following
conditions:

The above copyright notice and this permission notice
shall be included in all copies or substantial portions
of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF
ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED
TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A
PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT
SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY
CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION
OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR
IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
DEALINGS IN THE SOFTWARE.
```

redjubjub:

```
Copyright 2019-2021 Zcash Foundation

Permission is hereby granted, free of charge, to any person obtaining a copy of
this software and associated documentation files (the "Software"), to deal in
the Software without restriction, including without limitation the rights to
use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of
the Software, and to permit persons to whom the Software is furnished to do so,
subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS
FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR
COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER
IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN
CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
```

## Embedded data

`internal/params/spend.vk` and `internal/params/output.vk` are the verifying keys from
TRON's Sapling parameter ceremony, taken from the start of the public files
`sapling-spend.params` and `sapling-output.params`.

## Dependencies

| Module | License |
|---|---|
| `github.com/consensys/gnark-crypto` | Apache-2.0 |
| `golang.org/x/crypto` | BSD-3-Clause |
| `golang.org/x/sys` | BSD-3-Clause |
| `github.com/bits-and-blooms/bitset` | BSD-3-Clause |
