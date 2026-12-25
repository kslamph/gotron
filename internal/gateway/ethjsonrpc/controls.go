// Block time, automine, state overrides, impersonation and unsigned sends.
package ethjsonrpc

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/pkg/tron"
)

// dispatchControls is the second half of dispatchAdmin.
func (h *Handler) dispatchControls(ctx context.Context, method string, p params) (json.RawMessage, bool, *backend.RPCError) {
	var run func(context.Context, backend.AdminBackend, string, params) (json.RawMessage, *backend.RPCError)
	switch method {
	case "evm_setNextBlockTimestamp", "anvil_setNextBlockTimestamp":
		run = setNextBlockTimestamp
	case "evm_setAutomine":
		run = setAutomine
	case "anvil_getAutomine":
		run = getAutomine
	case "hardhat_setCode", "anvil_setCode":
		run = setCode
	case "hardhat_setStorageAt", "anvil_setStorageAt":
		run = setStorageAt
	case "hardhat_impersonateAccount", "anvil_impersonateAccount",
		"hardhat_stopImpersonatingAccount", "anvil_stopImpersonatingAccount":
		run = impersonate
	case "tron_setReward":
		run = setReward
	default:
		return nil, false, nil
	}
	admin, rpcE := h.adminBackend()
	if rpcE != nil {
		return nil, true, rpcE
	}
	res, rpcE := run(ctx, admin, method, p)
	return res, true, rpcE
}

// done is the result of a control: hardhat answers true, anvil null.
func done(method string, err error) (json.RawMessage, *backend.RPCError) {
	if err != nil {
		return rpcErr(backend.JSONRPCError(err))
	}
	if strings.HasPrefix(method, "anvil_") {
		return nullResult, nil
	}
	return okResult(true)
}

func setNextBlockTimestamp(ctx context.Context, admin backend.AdminBackend, _ string, p params) (json.RawMessage, *backend.RPCError) {
	raw, ok := p.get(0)
	if !ok {
		return rpcErr(invalidParams("missing parameter 0"))
	}
	ms, err := parseSecondsAsMs(raw)
	if err != nil {
		return rpcErr(invalidParams("invalid timestamp: %v", err))
	}
	if err := admin.SetNextBlockTimestamp(ctx, ms); err != nil {
		return rpcErr(backend.JSONRPCError(err))
	}
	return nullResult, nil
}

func setAutomine(ctx context.Context, admin backend.AdminBackend, method string, p params) (json.RawMessage, *backend.RPCError) {
	if _, ok := p.get(0); !ok {
		return rpcErr(invalidParams("missing parameter 0"))
	}
	enabled, err := p.boolAt(0, false)
	if err != nil {
		return rpcErr(invalidParams("%v", err))
	}
	return done(method, admin.SetAutomine(ctx, enabled))
}

func getAutomine(ctx context.Context, admin backend.AdminBackend, _ string, _ params) (json.RawMessage, *backend.RPCError) {
	on, err := admin.Automine(ctx)
	if err != nil {
		return rpcErr(backend.JSONRPCError(err))
	}
	return okResult(on)
}

func setCode(ctx context.Context, admin backend.AdminBackend, method string, p params) (json.RawMessage, *backend.RPCError) {
	addr, rpcE := parseFlexibleAddress(p, 0)
	if rpcE != nil {
		return rpcErr(rpcE)
	}
	s, err := p.stringAt(1)
	if err != nil {
		return rpcErr(invalidParams("%v", err))
	}
	code, err := decodeHexData(s)
	if err != nil {
		return rpcErr(invalidParams("%v", err))
	}
	return done(method, admin.SetCode(ctx, addr, code))
}

// setStorageAt answers true under both names.
func setStorageAt(ctx context.Context, admin backend.AdminBackend, _ string, p params) (json.RawMessage, *backend.RPCError) {
	addr, rpcE := parseFlexibleAddress(p, 0)
	if rpcE != nil {
		return rpcErr(rpcE)
	}
	var words [2]tron.Hash
	for i := range words {
		raw, ok := p.get(i + 1)
		if !ok {
			return rpcErr(invalidParams("missing parameter %d", i+1))
		}
		w, err := parseSlot(raw)
		if err != nil {
			return rpcErr(invalidParams("%v", err))
		}
		words[i] = w
	}
	if err := admin.SetStorageAt(ctx, addr, words[0], words[1]); err != nil {
		return rpcErr(backend.JSONRPCError(err))
	}
	return okResult(true)
}

func impersonate(ctx context.Context, admin backend.AdminBackend, method string, p params) (json.RawMessage, *backend.RPCError) {
	addr, rpcE := parseFlexibleAddress(p, 0)
	if rpcE != nil {
		return rpcErr(rpcE)
	}
	if strings.Contains(method, "stopImpersonating") {
		return done(method, admin.StopImpersonating(ctx, addr))
	}
	return done(method, admin.Impersonate(ctx, addr))
}

func setReward(ctx context.Context, admin backend.AdminBackend, _ string, p params) (json.RawMessage, *backend.RPCError) {
	addr, rpcE := parseFlexibleAddress(p, 0)
	if rpcE != nil {
		return rpcErr(rpcE)
	}
	raw, ok := p.get(1)
	if !ok {
		return rpcErr(invalidParams("missing parameter 1"))
	}
	amount, err := parseQuantityInt64(raw)
	if err != nil {
		return rpcErr(invalidParams("invalid amount: %v", err))
	}
	if err := admin.SetReward(ctx, addr, tron.SUN(amount)); err != nil {
		return rpcErr(backend.JSONRPCError(err))
	}
	return nullResult, nil
}

// ethAccounts lists the unlocked accounts; empty, as java-tron answers, when
// there is no admin.
func (h *Handler) ethAccounts(ctx context.Context) (json.RawMessage, *backend.RPCError) {
	out := []string{}
	if admin, ok := h.b.Admin(); ok && admin != nil {
		addrs, err := admin.UnlockedAccounts(ctx)
		if err != nil {
			return rpcErr(backend.JSONRPCError(err))
		}
		for _, a := range addrs {
			out = append(out, a.EVM().Hex())
		}
	}
	return okResult(out)
}

// ethSendTransaction submits for an unlocked or impersonated account. value
// is in SUN, as in eth_getBalance and eth_call; gas is an energy limit.
// gasPrice, nonce and the EIP-1559 fields have no TRON meaning.
func (h *Handler) ethSendTransaction(ctx context.Context, p params) (json.RawMessage, *backend.RPCError) {
	admin, rpcE := h.adminBackend()
	if rpcE != nil {
		return rpcErr(rpcE)
	}
	raw, ok := p.get(0)
	if !ok {
		return rpcErr(invalidParams("missing parameter 0"))
	}
	var args struct {
		From, To, Data, Input string
		Value, Gas            json.RawMessage
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return rpcErr(invalidParams("invalid transaction object: %v", err))
	}
	var req backend.SendTxRequest
	var err error
	if req.From, err = parseAddress(args.From); err != nil {
		return rpcErr(invalidParams("invalid from address %q", args.From))
	}
	if args.To != "" && args.To != "0x" {
		to, err := parseAddress(args.To)
		if err != nil {
			return rpcErr(invalidParams("invalid to address %q", args.To))
		}
		req.To = &to
	}
	data := args.Data
	if args.Input != "" {
		data = args.Input // input wins over data, as in eth_call
	}
	if req.Data, err = decodeHexData(data); err != nil {
		return rpcErr(invalidParams("%v", err))
	}
	optional := func(name string, v json.RawMessage) (int64, *backend.RPCError) {
		if s := strings.TrimSpace(string(v)); s == "" || s == "null" {
			return 0, nil
		}
		n, err := parseQuantityInt64(v)
		if err != nil {
			return 0, invalidParams("invalid %s: %v", name, err)
		}
		return n, nil
	}
	value, rpcE := optional("value", args.Value)
	if rpcE != nil {
		return rpcErr(rpcE)
	}
	req.Value = tron.SUN(value)
	if req.Gas, rpcE = optional("gas", args.Gas); rpcE != nil {
		return rpcErr(rpcE)
	}
	id, err := admin.SendTransaction(ctx, req)
	if err != nil {
		return rpcErr(backend.JSONRPCError(err))
	}
	return okResult("0x" + id.Hex())
}
