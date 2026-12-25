// DevNet / fork testing extensions (anvil_* / evm_* / tron_*). All require
// backend.Admin(); when it is unavailable (follower mode) they answer
// -32601 via backend.JSONRPCError(backend.ErrAdminDisabled).
package ethjsonrpc

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/pkg/tron"
)

// adminBackend returns the AdminBackend or the -32601 error to send back.
func (h *Handler) adminBackend() (backend.AdminBackend, *backend.RPCError) {
	admin, ok := h.b.Admin()
	if !ok || admin == nil {
		return nil, backend.JSONRPCError(backend.ErrAdminDisabled)
	}
	return admin, nil
}

// dispatchAdmin handles admin/dev methods. handled=false means the caller
// should answer method-not-found.
//
// Result shapes (chosen once, documented here):
//   - evm_snapshot/anvil_snapshot: hex quantity of the snapshot id.
//   - evm_revert/anvil_revert: true.
//   - evm_mine/anvil_mine: null.
//   - evm_setNextBlockTimestamp/anvil_setNextBlockTimestamp: null.
//   - evm_setAutomine: true. anvil_getAutomine: bool.
//   - hardhat_setCode/impersonateAccount/stopImpersonatingAccount: true;
//     the anvil_ names: null. *_setStorageAt: true.
//   - tron_setReward [address, SUN]: null.
//   - evm_increaseTime/anvil_increaseTime: hex quantity of the new offset
//     in SECONDS (returned offsetMs / 1000). tron_increaseTimeMs instead
//     returns the hex quantity of the returned offset in MILLISECONDS.
//   - anvil_setBalance/tron_setAccountBalance, tron_setChainParameter: null.
func (h *Handler) dispatchAdmin(ctx context.Context, method string, p params) (json.RawMessage, bool, *backend.RPCError) {
	switch method {
	case "evm_snapshot", "anvil_snapshot":
		admin, rpcE := h.adminBackend()
		if rpcE != nil {
			return nil, true, rpcE
		}
		id, err := admin.Snapshot(ctx)
		if err != nil {
			return nil, true, backend.JSONRPCError(err)
		}
		return mustResult(quantity(id)), true, nil
	case "evm_revert", "anvil_revert":
		admin, rpcE := h.adminBackend()
		if rpcE != nil {
			return nil, true, rpcE
		}
		raw, ok := p.get(0)
		if !ok {
			return nil, true, invalidParams("missing parameter 0")
		}
		id, err := parseQuantityUint64(raw)
		if err != nil {
			return nil, true, invalidParams("invalid snapshot id: %v", err)
		}
		if err := admin.Revert(ctx, id); err != nil {
			return nil, true, backend.JSONRPCError(err)
		}
		return mustResult(true), true, nil
	case "evm_mine", "anvil_mine":
		admin, rpcE := h.adminBackend()
		if rpcE != nil {
			return nil, true, rpcE
		}
		blocks, deltaMs, timestampMs, rpcE := parseMineArgs(method, p)
		if rpcE != nil {
			return nil, true, rpcE
		}
		if timestampMs != nil {
			if err := admin.SetNextBlockTimestamp(ctx, *timestampMs); err != nil {
				return nil, true, backend.JSONRPCError(err)
			}
		}
		if _, err := admin.Mine(ctx, blocks, deltaMs); err != nil {
			return nil, true, backend.JSONRPCError(err)
		}
		return nullResult, true, nil
	case "evm_increaseTime", "anvil_increaseTime":
		admin, rpcE := h.adminBackend()
		if rpcE != nil {
			return nil, true, rpcE
		}
		raw, ok := p.get(0)
		if !ok {
			return nil, true, invalidParams("missing parameter 0")
		}
		secs, err := parseQuantityInt64(raw)
		if err != nil {
			return nil, true, invalidParams("invalid seconds: %v", err)
		}
		if secs > (1<<63-1)/1000 {
			return nil, true, invalidParams("seconds overflow")
		}
		offsetMs, err := admin.IncreaseTime(ctx, secs*1000)
		if err != nil {
			return nil, true, backend.JSONRPCError(err)
		}
		return mustResult(quantityInt64(offsetMs / 1000)), true, nil
	case "tron_increaseTimeMs":
		admin, rpcE := h.adminBackend()
		if rpcE != nil {
			return nil, true, rpcE
		}
		raw, ok := p.get(0)
		if !ok {
			return nil, true, invalidParams("missing parameter 0")
		}
		ms, err := parseQuantityInt64(raw)
		if err != nil {
			return nil, true, invalidParams("invalid milliseconds: %v", err)
		}
		offsetMs, err := admin.IncreaseTime(ctx, ms)
		if err != nil {
			return nil, true, backend.JSONRPCError(err)
		}
		return mustResult(quantityInt64(offsetMs)), true, nil
	case "anvil_setBalance", "tron_setAccountBalance":
		admin, rpcE := h.adminBackend()
		if rpcE != nil {
			return nil, true, rpcE
		}
		addr, rpcE := parseFlexibleAddress(p, 0)
		if rpcE != nil {
			return nil, true, rpcE
		}
		raw, ok := p.get(1)
		if !ok {
			return nil, true, invalidParams("missing parameter 1")
		}
		amount, err := parseQuantityInt64(raw)
		if err != nil {
			return nil, true, invalidParams("invalid amount: %v", err)
		}
		if err := admin.SetAccountBalance(ctx, addr, tron.SUN(amount)); err != nil {
			return nil, true, backend.JSONRPCError(err)
		}
		return nullResult, true, nil
	case "tron_setChainParameter":
		admin, rpcE := h.adminBackend()
		if rpcE != nil {
			return nil, true, rpcE
		}
		key, err := p.stringAt(0)
		if err != nil {
			return nil, true, invalidParams("%v", err)
		}
		raw, ok := p.get(1)
		if !ok {
			return nil, true, invalidParams("missing parameter 1")
		}
		value, err := parseQuantityInt64(raw)
		if err != nil {
			return nil, true, invalidParams("invalid value: %v", err)
		}
		if err := admin.SetChainParameter(ctx, key, value); err != nil {
			return nil, true, backend.JSONRPCError(err)
		}
		return nullResult, true, nil
	}
	return h.dispatchControls(ctx, method, p)
}

// parseMineArgs parses the first parameter. A scalar is a block count for
// anvil_mine but an absolute timestamp in SECONDS for evm_mine, as in anvil
// and hardhat. The object form {blocks, timestamp, interval, timestampDelta,
// delta} serves both: timestamp is the first block's absolute time, and the
// last three are seconds summed into the step between blocks. timestampMs is
// nil when none was given.
func parseMineArgs(method string, p params) (blocks uint64, deltaMs int64, timestampMs *int64, rpcE *backend.RPCError) {
	raw, ok := p.get(0)
	if !ok || strings.TrimSpace(string(raw)) == "null" {
		return 1, 0, nil, nil
	}
	bad := func(format string, args ...any) (uint64, int64, *int64, *backend.RPCError) {
		return 0, 0, nil, invalidParams(format, args...)
	}
	blocks = 1
	if s := strings.TrimSpace(string(raw)); len(s) > 0 && s[0] == '{' {
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(raw, &obj); err != nil {
			return bad("mine options must be an object")
		}
		given := func(name string) (json.RawMessage, bool) {
			v, present := obj[name]
			return v, present && strings.TrimSpace(string(v)) != "null"
		}
		if v, ok := given("blocks"); ok {
			n, err := parseQuantityUint64(v)
			if err != nil {
				return bad("invalid blocks: %v", err)
			}
			blocks = n
		}
		for _, field := range []string{"interval", "timestampDelta", "delta"} {
			v, ok := given(field)
			if !ok {
				continue
			}
			secs, err := parseQuantityInt64(v)
			if err != nil {
				return bad("invalid %s: %v", field, err)
			}
			deltaMs += secs * 1000
		}
		if v, ok := given("timestamp"); ok {
			ms, err := parseSecondsAsMs(v)
			if err != nil {
				return bad("invalid timestamp: %v", err)
			}
			timestampMs = &ms
		}
	} else if method == "evm_mine" {
		ms, err := parseSecondsAsMs(raw)
		if err != nil {
			return bad("invalid timestamp: %v", err)
		}
		timestampMs = &ms
	} else {
		n, err := parseQuantityUint64(raw)
		if err != nil {
			return bad("invalid blocks: %v", err)
		}
		blocks = n
	}
	return max(blocks, 1), deltaMs, timestampMs, nil
}

// parseSecondsAsMs parses a quantity of seconds into milliseconds.
func parseSecondsAsMs(raw json.RawMessage) (int64, error) {
	secs, err := parseQuantityInt64(raw)
	if err != nil {
		return 0, err
	}
	if secs > math.MaxInt64/1000 {
		return 0, errors.New("seconds overflow")
	}
	return secs * 1000, nil
}

// parseFlexibleAddress accepts a 0x-prefixed or bare 40/42-char hex address
// (tron.ParseHex) or a Base58Check address.
func parseFlexibleAddress(p params, i int) (tron.Address, *backend.RPCError) {
	s, err := p.stringAt(i)
	if err != nil {
		return tron.Address{}, invalidParams("%v", err)
	}
	t := strings.TrimSpace(s)
	hexPart := strings.TrimPrefix(strings.TrimPrefix(t, "0x"), "0X")
	if (len(hexPart) == 40 || len(hexPart) == 42) && isHexString(hexPart) {
		a, err := tron.ParseHex(t)
		if err != nil {
			return tron.Address{}, invalidParams("invalid address %q", s)
		}
		return a, nil
	}
	a, err := tron.ParseBase58(t)
	if err != nil {
		return tron.Address{}, invalidParams("invalid address %q", s)
	}
	return a, nil
}

func isHexString(s string) bool {
	for _, c := range s {
		isDigit := c >= '0' && c <= '9'
		isLower := c >= 'a' && c <= 'f'
		isUpper := c >= 'A' && c <= 'F'
		if !isDigit && !isLower && !isUpper {
			return false
		}
	}
	return len(s) > 0
}
