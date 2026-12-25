package forkfetch

import (
	"context"
	"encoding/json"
)

// HTTPNative implements NativeUpstream over java-tron's /wallet/* HTTP API with
// visible=false (hex addresses and bytes).
type HTTPNative struct{ p httpPoster }

var _ NativeUpstream = (*HTTPNative)(nil)

// NewHTTPNative takes the node base URL, without /wallet.
func NewHTTPNative(cfg HTTPConfig) *HTTPNative { return &HTTPNative{newPoster(cfg)} }

// call returns ErrNotFound for "{}". java-tron reports failures as HTTP 200
// with an "Error" member.
func (h *HTTPNative) call(ctx context.Context, method string, req, out any) ([]byte, error) {
	op := "/wallet/" + method
	body, err := json.Marshal(req)
	if err != nil {
		return nil, &UpstreamError{Op: op, Err: err}
	}
	data, err := h.p.post(ctx, op, op, body)
	if err != nil {
		return nil, err
	}
	var members map[string]json.RawMessage
	if err := json.Unmarshal(data, &members); err != nil {
		return nil, &UpstreamError{Op: op, Message: "malformed response", Err: err}
	}
	if e, ok := members["Error"]; ok {
		return nil, &UpstreamError{Op: op, Status: 200, Message: snippet(e)}
	}
	if len(members) == 0 {
		return nil, ErrNotFound
	}
	if err := json.Unmarshal(data, out); err != nil {
		return nil, &UpstreamError{Op: op, Message: "malformed response", Err: err}
	}
	return data, nil
}

func (h *HTTPNative) Account(ctx context.Context, addr Address) (*Account, error) {
	var a Account
	raw, err := h.call(ctx, "getaccount", map[string]string{"address": addr.Hex()}, &a)
	if err != nil {
		return nil, err
	}
	if a.Address != addr {
		return nil, &UpstreamError{Op: "/wallet/getaccount", Message: "response is for another address"}
	}
	a.Raw = raw
	return &a, nil
}

func (h *HTTPNative) Contract(ctx context.Context, addr Address) (*Contract, error) {
	var w struct {
		SmartContract *struct {
			Address      Address         `json:"contract_address"`
			Origin       Address         `json:"origin_address"`
			Name         string          `json:"name"`
			ABI          json.RawMessage `json:"abi"`
			Bytecode     HexBytes        `json:"bytecode"`
			CodeHash     Hash            `json:"code_hash"`
			TrxHash      Hash            `json:"trx_hash"`
			Version      int32           `json:"version"`
			CallValue    int64           `json:"call_value"`
			Percent      int64           `json:"consume_user_resource_percent"`
			OriginEnergy int64           `json:"origin_energy_limit"`
		} `json:"smart_contract"`
		RuntimeCode HexBytes      `json:"runtimecode"`
		State       ContractState `json:"contract_state"`
	}
	if _, err := h.call(ctx, "getcontractinfo", map[string]string{"value": addr.Hex()}, &w); err != nil {
		return nil, err
	}
	s := w.SmartContract
	if s == nil || s.Address != addr {
		return nil, &UpstreamError{Op: "/wallet/getcontractinfo", Message: "missing or mismatched smart_contract"}
	}
	return &Contract{
		Address: s.Address, OriginAddress: s.Origin, Name: s.Name, ABI: s.ABI,
		CreationCode: s.Bytecode, RuntimeCode: w.RuntimeCode,
		CodeHash: s.CodeHash, TrxHash: s.TrxHash, Version: s.Version, CallValue: s.CallValue,
		ConsumeUserResourcePercent: s.Percent, OriginEnergyLimit: s.OriginEnergy,
		State: w.State,
	}, nil
}

func (h *HTTPNative) AssetIssue(ctx context.Context, id string) (*AssetIssue, error) {
	var a AssetIssue
	raw, err := h.call(ctx, "getassetissuebyid", map[string]string{"value": id}, &a)
	if err != nil {
		return nil, err
	}
	if a.ID != id {
		return nil, &UpstreamError{Op: "/wallet/getassetissuebyid", Message: "response is for another asset"}
	}
	a.Raw = raw
	return &a, nil
}

func (h *HTTPNative) ChainParameters(ctx context.Context) (ChainParameters, error) {
	var r struct {
		Params []struct {
			Key   string `json:"key"`
			Value int64  `json:"value"`
		} `json:"chainParameter"`
	}
	if _, err := h.call(ctx, "getchainparameters", struct{}{}, &r); err != nil {
		return nil, err
	}
	if len(r.Params) == 0 {
		return nil, &UpstreamError{Op: "/wallet/getchainparameters", Message: "no parameters"}
	}
	out := make(ChainParameters, len(r.Params))
	for _, p := range r.Params {
		out[p.Key] = p.Value
	}
	return out, nil
}

// NowBlock and BlockByNum use getblock with detail=false, which omits transactions.
func (h *HTTPNative) NowBlock(ctx context.Context) (*BlockHeader, error) {
	return h.block(ctx, map[string]any{"detail": false})
}

func (h *HTTPNative) BlockByNum(ctx context.Context, num uint64) (*BlockHeader, error) {
	b, err := h.block(ctx, map[string]any{"id_or_num": formatUint(num), "detail": false})
	if err == nil && b.Number != num {
		return nil, &UpstreamError{Op: "/wallet/getblock", Message: "response is for another block"}
	}
	return b, err
}

func (h *HTTPNative) block(ctx context.Context, req any) (*BlockHeader, error) {
	var r struct {
		ID     Hash `json:"blockID"`
		Header struct {
			Raw struct {
				Number     uint64   `json:"number"`
				Timestamp  int64    `json:"timestamp"`
				Parent     Hash     `json:"parentHash"`
				Witness    HexBytes `json:"witness_address"`
				Version    int32    `json:"version"`
				TxTrieRoot Hash     `json:"txTrieRoot"`
			} `json:"raw_data"`
		} `json:"block_header"`
	}
	if _, err := h.call(ctx, "getblock", req, &r); err != nil {
		return nil, err
	}
	if r.ID == (Hash{}) {
		return nil, &UpstreamError{Op: "/wallet/getblock", Message: "missing blockID"}
	}
	d := r.Header.Raw
	// The genesis block carries free text in witness_address.
	var witness Address
	if len(d.Witness) == len(witness) && d.Witness[0] == addressPrefix {
		witness = Address(d.Witness)
	}
	return &BlockHeader{Number: d.Number, ID: r.ID, ParentID: d.Parent, Timestamp: d.Timestamp,
		WitnessAddress: witness, Version: d.Version, TxTrieRoot: d.TxTrieRoot}, nil
}
