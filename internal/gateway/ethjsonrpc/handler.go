// Package ethjsonrpc is the Ethereum-compatible JSON-RPC 2.0 gateway
// (:8545, serving any path; conventionally / and /jsonrpc). It is a thin
// protocol translation over internal/backend: all chain semantics live
// behind backend.Backend, and all domain errors are mapped with
// backend.JSONRPCError.
package ethjsonrpc

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"strings"

	"github.com/kslamph/gotron/internal/backend"
)

// Default limits applied by NewHandler.
const (
	defaultMaxBodyBytes int64 = 4 << 20 // 4 MiB
	defaultMaxBatch           = 100
)

// Handler serves Ethereum JSON-RPC over HTTP.
type Handler struct {
	b               backend.Backend
	maxBodyBytes    int64
	maxBatch        int
	compatNonceZero bool
	filters         filterRegistry
}

// Option configures a Handler.
type Option func(*Handler)

// WithMaxBodyBytes sets the largest accepted request body (default 4 MiB).
func WithMaxBodyBytes(n int64) Option {
	return func(h *Handler) {
		if n > 0 {
			h.maxBodyBytes = n
		}
	}
}

// WithMaxBatch sets the largest accepted batch array (default 100). Larger
// batches are answered with a single -32600 error.
func WithMaxBatch(n int) Option {
	return func(h *Handler) {
		if n > 0 {
			h.maxBatch = n
		}
	}
}

// WithCompatNonceZero controls eth_getTransactionCount. Default true: the
// method answers "0x0". TRON has no account nonce, so java-tron answers
// -32601; but MetaMask/Foundry-style dev flows (hardhat/anvil tooling
// pointed at a devnet) expect a nonce of zero and break on -32601, hence
// the compatible default. Set false to match java-tron exactly.
func WithCompatNonceZero(v bool) Option {
	return func(h *Handler) { h.compatNonceZero = v }
}

// NewHandler builds the JSON-RPC handler over b. Close releases the filters
// its clients installed.
func NewHandler(b backend.Backend, opts ...Option) *Handler {
	h := &Handler{
		b:               b,
		maxBodyBytes:    defaultMaxBodyBytes,
		maxBatch:        defaultMaxBatch,
		compatNonceZero: true,
		filters:         newFilterRegistry(),
	}
	for _, opt := range opts {
		opt(h)
	}
	return h
}

type rpcRequest struct {
	method string
	params params
	id     json.RawMessage // nil when the id member is absent (notification)
	hasID  bool
}

type rpcResponse struct {
	JSONRPC string            `json:"jsonrpc"`
	ID      json.RawMessage   `json:"id"`
	Result  json.RawMessage   `json:"result,omitempty"`
	Error   *backend.RPCError `json:"error,omitempty"`
}

func errorResponse(id json.RawMessage, e *backend.RPCError) rpcResponse {
	if id == nil {
		id = json.RawMessage("null")
	}
	return rpcResponse{JSONRPC: "2.0", ID: id, Error: e}
}

func resultResponse(id json.RawMessage, result json.RawMessage) rpcResponse {
	return rpcResponse{JSONRPC: "2.0", ID: id, Result: result}
}

// marshalResult encodes a method result value.
func marshalResult(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		return json.RawMessage("null")
	}
	return b
}

var nullResult = json.RawMessage("null")

// okResult marshals a method result value.
func okResult(v any) (json.RawMessage, *backend.RPCError) {
	return marshalResult(v), nil
}

// mustResult marshals v where no error channel is available.
func mustResult(v any) json.RawMessage { return marshalResult(v) }

func rpcErr(e *backend.RPCError) (json.RawMessage, *backend.RPCError) {
	return nil, e
}

// ServeHTTP implements http.Handler. POST only; any path is served.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		writeJSON(w, errorResponse(nil, &backend.RPCError{
			Code: -32600, Message: "Invalid Request: method not allowed",
		}))
		return
	}
	// CSRF guard (P2-13): browsers cannot send a CORS-safelisted POST with
	// an application/json media type without a preflight, so requiring it
	// blocks drive-by web pages from driving a loopback dev node. Media
	// type parameters (charset etc.) are allowed.
	if mt, _, perr := mime.ParseMediaType(r.Header.Get("Content-Type")); perr != nil || mt != "application/json" {
		w.WriteHeader(http.StatusUnsupportedMediaType)
		writeJSON(w, errorResponse(nil, &backend.RPCError{
			Code: -32600, Message: "Invalid Request: Content-Type must be application/json",
		}))
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, h.maxBodyBytes+1))
	if err != nil || int64(len(body)) > h.maxBodyBytes {
		writeJSON(w, errorResponse(nil, &backend.RPCError{
			Code: -32600, Message: "Invalid Request: body too large",
		}))
		return
	}
	status, payload := h.handle(r.Context(), body)
	respond(w, status, payload)
}

// respond writes a handler outcome: (status, payload). A nil payload means
// HTTP 204 with an empty body (all-notification batch / notification).
func respond(w http.ResponseWriter, status int, payload []byte) {
	if payload == nil {
		w.WriteHeader(status)
		return
	}
	w.WriteHeader(status)
	_, _ = w.Write(payload)
}

func writeJSON(w http.ResponseWriter, resp rpcResponse) {
	b, _ := json.Marshal(resp)
	_, _ = w.Write(b)
}

// handle runs one HTTP body and returns (HTTP status, response bytes).
// Response bytes are nil for the 204 case.
func (h *Handler) handle(ctx context.Context, body []byte) (int, []byte) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return http.StatusOK, mustMarshal(errorResponse(nil, parseError()))
	}
	switch trimmed[0] {
	case '[':
		var elems []json.RawMessage
		if err := json.Unmarshal(trimmed, &elems); err != nil {
			return http.StatusOK, mustMarshal(errorResponse(nil, parseError()))
		}
		if len(elems) == 0 || len(elems) > h.maxBatch {
			return http.StatusOK, mustMarshal(errorResponse(nil, &backend.RPCError{
				Code: -32600, Message: "Invalid Request: batch size out of range",
			}))
		}
		var out []rpcResponse
		for _, elem := range elems {
			if resp, isResp := h.handleOne(ctx, elem); isResp {
				out = append(out, resp)
			}
		}
		if len(out) == 0 {
			return http.StatusNoContent, nil
		}
		return http.StatusOK, mustMarshal(out)
	case '{':
		if !json.Valid(trimmed) {
			return http.StatusOK, mustMarshal(errorResponse(nil, parseError()))
		}
		resp, isResp := h.handleOne(ctx, trimmed)
		if !isResp {
			return http.StatusNoContent, nil
		}
		return http.StatusOK, mustMarshal(resp)
	default:
		// Valid JSON scalars are invalid requests; garbage is a parse error.
		if json.Valid(trimmed) {
			return http.StatusOK, mustMarshal(errorResponse(nil, &backend.RPCError{
				Code: -32600, Message: "Invalid Request",
			}))
		}
		return http.StatusOK, mustMarshal(errorResponse(nil, parseError()))
	}
}

func parseError() *backend.RPCError {
	return &backend.RPCError{Code: -32700, Message: "Parse error"}
}

func mustMarshal(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		return []byte(`{"jsonrpc":"2.0","id":null,"error":{"code":-32603,"message":"internal error"}}`)
	}
	return b
}

// handleOne processes one request object. The bool reports whether a
// response entry must be emitted (notifications emit none, but are executed).
func (h *Handler) handleOne(ctx context.Context, raw json.RawMessage) (rpcResponse, bool) {
	var members map[string]json.RawMessage
	if err := json.Unmarshal(raw, &members); err != nil || members == nil {
		return errorResponse(nil, &backend.RPCError{Code: -32600, Message: "Invalid Request"}), true
	}
	idRaw, hasID := members["id"]
	var id json.RawMessage
	if hasID {
		id = idRaw // preserved verbatim
	}
	// Validate the envelope: jsonrpc must be "2.0", method a non-empty string.
	invalid := &backend.RPCError{Code: -32600, Message: "Invalid Request"}
	jr, ok := members["jsonrpc"]
	if !ok || strings.TrimSpace(string(jr)) != `"2.0"` {
		return errorResponse(id, invalid), true
	}
	mr, ok := members["method"]
	if !ok {
		return errorResponse(id, invalid), true
	}
	var method string
	if err := json.Unmarshal(mr, &method); err != nil || method == "" {
		return errorResponse(id, invalid), true
	}
	p, perr := parseParams(members["params"])
	if perr != nil {
		if !hasID {
			return rpcResponse{}, false // execute nothing; notification dropped
		}
		return errorResponse(id, perr), true
	}
	req := rpcRequest{method: method, params: p, id: id, hasID: hasID}
	result, rpcE := h.dispatch(ctx, req)
	if !hasID {
		// Notification: executed above, never answered.
		return rpcResponse{}, false
	}
	if rpcE != nil {
		return errorResponse(id, rpcE), true
	}
	return resultResponse(id, result), true
}

func parseParams(raw json.RawMessage) (params, *backend.RPCError) {
	if len(raw) == 0 || strings.TrimSpace(string(raw)) == "null" {
		return params{}, nil
	}
	var arr []json.RawMessage
	if err := json.Unmarshal(raw, &arr); err != nil {
		return nil, invalidParams("params must be an array")
	}
	if arr == nil {
		arr = []json.RawMessage{}
	}
	return params(arr), nil
}
