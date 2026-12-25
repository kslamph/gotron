package forkfetch

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
)

// JSONRPC is a client for java-tron's Ethereum-compatible JSON-RPC. State methods
// take no block argument: TronJsonRpcImpl.requireLatestBlockTag rejects anything
// but "latest".
type JSONRPC struct{ p httpPoster }

var _ StorageUpstream = (*JSONRPC)(nil)

// NewJSONRPC takes the full endpoint URL, e.g. https://nile.trongrid.io/jsonrpc.
func NewJSONRPC(cfg HTTPConfig) *JSONRPC { return &JSONRPC{newPoster(cfg)} }

const (
	latest            = "latest"
	rpcMethodNotFound = -32601
)

func (j *JSONRPC) call(ctx context.Context, method string, out any, params ...any) error {
	if params == nil {
		params = []any{}
	}
	body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
	if err != nil {
		return &UpstreamError{Op: method, Err: err}
	}
	data, err := j.p.post(ctx, method, "", body)
	if err != nil {
		var ue *UpstreamError
		if errors.As(err, &ue) && (ue.Status == http.StatusNotFound || ue.Status == http.StatusMethodNotAllowed) {
			return fmt.Errorf("%w: %w", ErrStorageFetchUnavailable, err)
		}
		return err
	}
	var r struct {
		Result json.RawMessage `json:"result"`
		Error  *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return &UpstreamError{Op: method, Message: "malformed response", Err: err}
	}
	if r.Error != nil {
		ue := &UpstreamError{Op: method, Status: 200, Code: r.Error.Code, Message: r.Error.Message}
		if r.Error.Code == rpcMethodNotFound {
			return fmt.Errorf("%w: %w", ErrStorageFetchUnavailable, ue)
		}
		return ue
	}
	if len(r.Result) == 0 || string(r.Result) == "null" {
		return ErrNotFound
	}
	if err := json.Unmarshal(r.Result, out); err != nil {
		return &UpstreamError{Op: method, Message: "malformed result", Err: err}
	}
	return nil
}

func evmHex(a Address) string { return "0x" + hex.EncodeToString(a[1:]) }

// StorageAt calls eth_getStorageAt. java-tron returns zero for non-contracts.
func (j *JSONRPC) StorageAt(ctx context.Context, addr Address, slot Hash) (Hash, error) {
	var s string
	if err := j.call(ctx, "eth_getStorageAt", &s, evmHex(addr), "0x"+slot.Hex(), latest); err != nil {
		return Hash{}, err
	}
	return parseWord("eth_getStorageAt", s)
}

func parseWord(op, s string) (Hash, error) {
	b, err := hex.DecodeString(strings.TrimPrefix(s, "0x"))
	if !strings.HasPrefix(s, "0x") || err != nil || len(b) != 32 {
		return Hash{}, &UpstreamError{Op: op, Message: "want a 0x-prefixed 32-byte word"}
	}
	return Hash(b), nil
}

// Code calls eth_getCode, which returns runtime code.
func (j *JSONRPC) Code(ctx context.Context, addr Address) ([]byte, error) {
	var s string
	if err := j.call(ctx, "eth_getCode", &s, evmHex(addr), latest); err != nil {
		return nil, err
	}
	b, err := decodeHex(s)
	if err != nil {
		return nil, &UpstreamError{Op: "eth_getCode", Message: "malformed result", Err: err}
	}
	return b, nil
}

// BlockNumber calls eth_blockNumber.
func (j *JSONRPC) BlockNumber(ctx context.Context) (uint64, error) {
	var s string
	if err := j.call(ctx, "eth_blockNumber", &s); err != nil {
		return 0, err
	}
	n, err := strconv.ParseUint(strings.TrimPrefix(s, "0x"), 16, 64)
	if err != nil {
		return 0, &UpstreamError{Op: "eth_blockNumber", Err: err}
	}
	return n, nil
}

// BlockHash calls eth_getBlockByNumber; java-tron's hash is the TRON block id.
func (j *JSONRPC) BlockHash(ctx context.Context, num uint64) (Hash, error) {
	var b struct {
		Hash string `json:"hash"`
	}
	if err := j.call(ctx, "eth_getBlockByNumber", &b, "0x"+strconv.FormatUint(num, 16), false); err != nil {
		return Hash{}, err
	}
	return parseWord("eth_getBlockByNumber", b.Hash)
}

func formatUint(n uint64) string { return strconv.FormatUint(n, 10) }
