// Parameter parsing helpers shared by all methods.
//
// Error convention: helpers return a plain error; call sites wrap it with
// invalidParams, producing backend.RPCError{Code:-32602}. Backend failures
// are never routed through here: they go through backend.JSONRPCError.
package ethjsonrpc

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"strconv"
	"strings"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/pkg/tron"
)

func invalidParams(format string, args ...any) *backend.RPCError {
	return &backend.RPCError{Code: backend.RPCInvalidParams, Message: fmt.Sprintf(format, args...)}
}

// --- quantities -----------------------------------------------------------

// parseQuantityBig parses a JSON-RPC quantity: a 0x-prefixed hex string, a
// decimal string, or a JSON number. Negative and non-integer values reject.
func parseQuantityBig(raw json.RawMessage) (*big.Int, error) {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" {
		return nil, fmt.Errorf("missing quantity")
	}
	if len(s) >= 2 && s[0] == '"' {
		var str string
		if err := json.Unmarshal(raw, &str); err != nil {
			return nil, err
		}
		return parseQuantityString(str)
	}
	// JSON number.
	if strings.HasPrefix(s, "-") {
		return nil, fmt.Errorf("negative quantity %s", s)
	}
	if n, ok := new(big.Int).SetString(s, 10); ok {
		return n, nil
	}
	// Exponent / fraction forms accepted only when integral (e.g. 1e3).
	if r, ok := new(big.Rat).SetString(s); ok {
		if !r.IsInt() {
			return nil, fmt.Errorf("non-integer quantity %s", s)
		}
		return r.Num(), nil
	}
	return nil, fmt.Errorf("invalid quantity %s", s)
}

func parseQuantityString(s string) (*big.Int, error) {
	t := strings.TrimSpace(s)
	if t == "" {
		return nil, fmt.Errorf("empty quantity")
	}
	if strings.HasPrefix(t, "-") {
		return nil, fmt.Errorf("negative quantity %q", s)
	}
	if strings.HasPrefix(t, "0x") || strings.HasPrefix(t, "0X") {
		h := t[2:]
		if h == "" {
			return new(big.Int), nil // "0x" is zero, as in java-tron
		}
		n, ok := new(big.Int).SetString(h, 16)
		if !ok {
			return nil, fmt.Errorf("invalid hex quantity %q", s)
		}
		return n, nil
	}
	// Decimal string. A bare hex string such as "ff" is rejected here.
	if r, ok := new(big.Rat).SetString(t); ok {
		if !r.IsInt() {
			return nil, fmt.Errorf("non-integer quantity %q", s)
		}
		n := r.Num()
		if n.Sign() < 0 {
			return nil, fmt.Errorf("negative quantity %q", s)
		}
		return n, nil
	}
	return nil, fmt.Errorf("invalid quantity %q", s)
}

// parseQuantityUint64 parses a raw quantity that must fit in uint64.
func parseQuantityUint64(raw json.RawMessage) (uint64, error) {
	n, err := parseQuantityBig(raw)
	if err != nil {
		return 0, err
	}
	if !n.IsUint64() {
		return 0, fmt.Errorf("quantity overflow")
	}
	return n.Uint64(), nil
}

// parseQuantityInt64 parses a raw quantity that must fit in int64.
func parseQuantityInt64(raw json.RawMessage) (int64, error) {
	n, err := parseQuantityBig(raw)
	if err != nil {
		return 0, err
	}
	if !n.IsInt64() {
		return 0, fmt.Errorf("quantity overflow")
	}
	return n.Int64(), nil
}

// quantity formats v as a minimal lowercase hex quantity ("0x0" for zero),
// as Ethereum QUANTITY encoding requires.
func quantity(v uint64) string {
	if v == 0 {
		return "0x0"
	}
	return "0x" + strconv.FormatUint(v, 16)
}

// quantityInt64 formats a non-negative int64 (negatives clamp to zero).
func quantityInt64(v int64) string {
	if v < 0 {
		v = 0
	}
	return quantity(uint64(v))
}

// quantityBig formats a non-negative big integer quantity.
func quantityBig(n *big.Int) string {
	if n == nil || n.Sign() <= 0 {
		return "0x0"
	}
	return "0x" + n.Text(16)
}

// --- addresses and hashes -------------------------------------------------

// parseAddress parses a tolerant address (java-tron's
// addressCompatibleToByteArray): 0x+40hex, 0x41+40hex, bare 41+40hex and
// bare 40hex, via tron.ParseHex. Outbound addresses are always 0x+EVM40
// lowercase (see evmHex).
func parseAddress(s string) (tron.Address, error) {
	return tron.ParseHex(strings.TrimSpace(s))
}

// evmBytes converts a 20-byte EVM or 21-byte TRON address (java-tron's
// convertToTronAddress, without the prefix) to 20 bytes. Shorter inputs are
// left-padded with zeros; longer ones keep their last 20 bytes; empty
// yields the zero address.
func evmBytes(b []byte) tron.EVMAddress {
	var e tron.EVMAddress
	switch {
	case len(b) == 0:
	case len(b) <= tron.EVMAddressLen:
		copy(e[tron.EVMAddressLen-len(b):], b)
	default: // 21-byte TRON form (or longer): last 20 bytes
		copy(e[:], b[len(b)-tron.EVMAddressLen:])
	}
	return e
}

// evmHex formats raw address bytes as 0x+40 lowercase hex.
func evmHex(b []byte) string {
	return evmBytes(b).Hex()
}

// zeroEVMHex is the zero Ethereum address.
const zeroEVMHex = "0x0000000000000000000000000000000000000000"

// parseHash parses a 64-hex-char hash with optional 0x prefix.
func parseHash(s string) (tron.Hash, error) {
	t := strings.TrimSpace(s)
	t = strings.TrimPrefix(t, "0x")
	t = strings.TrimPrefix(t, "0X")
	if len(t) != 64 {
		return tron.Hash{}, fmt.Errorf("invalid hash %q", s)
	}
	var h tron.Hash
	if _, err := hex.Decode(h[:], []byte(t)); err != nil {
		return tron.Hash{}, fmt.Errorf("invalid hash %q", s)
	}
	return h, nil
}

// parseTopic parses a topic: hex (optional 0x) of at most 64 chars,
// left-padded to 32 bytes (java-tron's topicToByteArray via DataWord).
func parseTopic(s string) (tron.Hash, error) {
	t := strings.TrimSpace(s)
	t = strings.TrimPrefix(t, "0x")
	t = strings.TrimPrefix(t, "0X")
	if len(t) == 0 || len(t) > 64 {
		return tron.Hash{}, fmt.Errorf("invalid topic %q", s)
	}
	if len(t)%2 == 1 {
		t = "0" + t
	}
	b, err := hex.DecodeString(t)
	if err != nil {
		return tron.Hash{}, fmt.Errorf("invalid topic %q", s)
	}
	var h tron.Hash
	copy(h[32-len(b):], b)
	return h, nil
}

// decodeHexData decodes hex call data / raw transaction bytes: optional 0x
// prefix, even length required after stripping ("0x" and "" decode empty).
func decodeHexData(s string) ([]byte, error) {
	t := strings.TrimSpace(s)
	t = strings.TrimPrefix(t, "0x")
	t = strings.TrimPrefix(t, "0X")
	if t == "" {
		return []byte{}, nil
	}
	if len(t)%2 == 1 {
		return nil, fmt.Errorf("odd-length hex string %q", s)
	}
	b, err := hex.DecodeString(t)
	if err != nil {
		return nil, fmt.Errorf("invalid hex string %q", s)
	}
	return b, nil
}

// parseSlot parses a storage slot key: a hex string of at most 64 chars
// (short values left-pad) or a JSON number quantity. Result is 32 bytes.
func parseSlot(raw json.RawMessage) (tron.Hash, error) {
	s := strings.TrimSpace(string(raw))
	if len(s) > 0 && s[0] == '"' {
		var str string
		if err := json.Unmarshal(raw, &str); err != nil {
			return tron.Hash{}, err
		}
		t := strings.TrimSpace(str)
		t = strings.TrimPrefix(t, "0x")
		t = strings.TrimPrefix(t, "0X")
		if len(t) == 0 || len(t) > 64 {
			return tron.Hash{}, fmt.Errorf("invalid storage key %q", str)
		}
		if len(t)%2 == 1 {
			t = "0" + t
		}
		b, err := hex.DecodeString(t)
		if err != nil {
			return tron.Hash{}, fmt.Errorf("invalid storage key %q", str)
		}
		var h tron.Hash
		copy(h[32-len(b):], b)
		return h, nil
	}
	n, err := parseQuantityBig(raw)
	if err != nil {
		return tron.Hash{}, err
	}
	if n.BitLen() > 256 {
		return tron.Hash{}, fmt.Errorf("storage key overflow")
	}
	var h tron.Hash
	b := n.Bytes()
	copy(h[32-len(b):], b)
	return h, nil
}

// --- block tags -----------------------------------------------------------

// blockTag is a parsed block selector (EIP-1898). num == -1 means the head:
// for solid tags NowBlock(true), otherwise NowBlock(false). pending is
// treated exactly like latest (documented divergence: there is no pending
// block distinct from head in this backend).
type blockTag struct {
	num    int64
	solid  bool
	byHash *tron.BlockID
}

func headTag() blockTag { return blockTag{num: -1} }

// solidOf reports the solid view this tag selects for state reads.
//
// Documented limitation: numeric tags for STATE reads (balance, code,
// storage, calls) serve the head/solid view only, because the backend has
// no historical state. Only block reads honor the requested height.
func (t blockTag) solidOf() bool { return t.solid }

// parseBlockTag parses a raw block parameter: absent/null/"latest"/"pending"
// (head), "earliest" (0), "safe"/"finalized" (solid head), a 0x hex string or
// JSON number (that height), or an EIP-1898 object {blockNumber: X} (which
// recurses on X) / {blockHash: "0x.."}. A nil raw means absent.
func parseBlockTag(raw json.RawMessage) (blockTag, error) {
	if len(raw) == 0 {
		return headTag(), nil
	}
	s := strings.TrimSpace(string(raw))
	if s == "null" {
		return headTag(), nil
	}
	if len(s) > 0 && s[0] == '"' {
		var str string
		if err := json.Unmarshal(raw, &str); err != nil {
			return blockTag{}, err
		}
		switch strings.ToLower(strings.TrimSpace(str)) {
		case "latest", "pending":
			return headTag(), nil
		case "earliest":
			return blockTag{num: 0}, nil
		case "safe", "finalized":
			return blockTag{num: -1, solid: true}, nil
		}
		n, err := parseQuantityString(str)
		if err != nil {
			return blockTag{}, err
		}
		if !n.IsInt64() {
			return blockTag{}, fmt.Errorf("block number overflow")
		}
		return blockTag{num: n.Int64()}, nil
	}
	if len(s) > 0 && s[0] == '{' {
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(raw, &obj); err != nil {
			return blockTag{}, err
		}
		if bh, ok := obj["blockHash"]; ok && strings.TrimSpace(string(bh)) != "null" {
			var str string
			if err := json.Unmarshal(bh, &str); err != nil {
				return blockTag{}, fmt.Errorf("invalid blockHash")
			}
			h, err := parseHash(str)
			if err != nil {
				return blockTag{}, err
			}
			id := tron.BlockID(h)
			return blockTag{num: -1, byHash: &id}, nil
		}
		if bn, ok := obj["blockNumber"]; ok {
			return parseBlockTag(bn)
		}
		return blockTag{}, fmt.Errorf("block object needs blockNumber or blockHash")
	}
	// JSON number (or other scalar: parseQuantityBig rejects the rest).
	n, err := parseQuantityBig(raw)
	if err != nil {
		return blockTag{}, err
	}
	if !n.IsInt64() {
		return blockTag{}, fmt.Errorf("block number overflow")
	}
	return blockTag{num: n.Int64()}, nil
}

// --- parameter access -----------------------------------------------------

type params []json.RawMessage

func (p params) get(i int) (json.RawMessage, bool) {
	if i < 0 || i >= len(p) {
		return nil, false
	}
	return p[i], true
}

func (p params) stringAt(i int) (string, error) {
	raw, ok := p.get(i)
	if !ok {
		return "", fmt.Errorf("missing parameter %d", i)
	}
	return rawString(raw)
}

func rawString(raw json.RawMessage) (string, error) {
	if strings.TrimSpace(string(raw)) == "null" {
		return "", fmt.Errorf("null parameter")
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", fmt.Errorf("parameter must be a string")
	}
	return s, nil
}

// optionalStringAt returns ("", false) when absent or null.
func (p params) optionalStringAt(i int) (string, bool) {
	raw, ok := p.get(i)
	if !ok || strings.TrimSpace(string(raw)) == "null" {
		return "", false
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", false
	}
	return s, true
}

func (p params) boolAt(i int, def bool) (bool, error) {
	raw, ok := p.get(i)
	if !ok || strings.TrimSpace(string(raw)) == "null" {
		return def, nil
	}
	var b bool
	if err := json.Unmarshal(raw, &b); err != nil {
		return def, fmt.Errorf("parameter %d must be a bool", i)
	}
	return b, nil
}

// tagAt parses the block tag at position i (absent behaves as latest).
func (p params) tagAt(i int) (blockTag, error) {
	raw, _ := p.get(i)
	return parseBlockTag(raw)
}
