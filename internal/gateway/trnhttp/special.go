package trnhttp

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"

	"golang.org/x/crypto/sha3"
	"google.golang.org/protobuf/proto"
)

// parseMethod is java-tron Util.parseMethod: keccak256(selector)[:4] ||
// hexDecode(parameter). Empty parameter yields just the selector.
func parseMethod(selector, parameter string) ([]byte, error) {
	h := sha3.NewLegacyKeccak256()
	h.Write([]byte(selector))
	sum := h.Sum(nil)
	out := append([]byte(nil), sum[:4]...)
	if strings.TrimSpace(parameter) == "" {
		return out, nil
	}
	b, err := decodeHexBytes(parameter)
	if err != nil {
		return nil, err
	}
	return append(out, b...), nil
}

func (c *req) serveSpecial(w http.ResponseWriter) bool {
	switch c.endpoint {
	case "deploycontract":
		c.deployContract(w)
		return true
	case "triggersmartcontract":
		c.triggerSmartContract(w)
		return true
	case "triggerconstantcontract":
		c.triggerConstant(w, false)
		return true
	case "estimateenergy":
		c.triggerConstant(w, true)
		return true
	case "broadcasttransaction":
		c.broadcastTransaction(w)
		return true
	case "broadcasthex":
		c.broadcastHex(w)
		return true
	}
	return false
}

// parseTrigger builds a TriggerSmartContract the java way: JsonFormat merge
// (visible-aware), then function_selector/parameter replaces data, then the
// call_* / token_id / fee_limit longs overwrite their merged values.
func (c *req) parseTrigger() (*core.TriggerSmartContract, envelope, error) {
	env, err := c.parseEnvelope()
	if err != nil {
		return nil, env, err
	}
	reqMsg := &core.TriggerSmartContract{}
	if len(strings.TrimSpace(string(c.body))) > 0 {
		if err := tronjson.UnmarshalMessage(c.body, reqMsg, c.uopts()); err != nil {
			return nil, env, invalidErr("%v", err)
		}
	}
	if sel, ok := c.fieldRaw("function_selector"); ok && sel != "" {
		parameter, _ := c.fieldRaw("parameter")
		data, err := parseMethod(sel, parameter)
		if err != nil {
			return nil, env, invalidErr("invalid parameter hex: %v", err)
		}
		reqMsg.Data = data
	}
	// Long fields may arrive as JSON strings; the merged values above only
	// accept JSON numbers, so overwrite when present in body/query form.
	for _, f := range []struct {
		name string
		set  func(int64)
	}{
		{"call_value", func(n int64) { reqMsg.CallValue = n }},
		{"call_token_value", func(n int64) { reqMsg.CallTokenValue = n }},
		{"token_id", func(n int64) { reqMsg.TokenId = n }},
	} {
		if n, present, err := c.fieldInt64(f.name); err != nil {
			return nil, env, err
		} else if present {
			f.set(n)
		}
	}
	return reqMsg, env, nil
}

// resolveOwnerAddress re-parses owner/contract addresses visible-aware from
// the raw fields when the merged message left them empty (query-only calls).
func (c *req) resolveTriggerAddrs(reqMsg *core.TriggerSmartContract) error {
	if len(reqMsg.OwnerAddress) == 0 {
		if _, ok := c.fieldRaw("owner_address"); ok {
			a, err := c.addrParam("owner_address")
			if err != nil {
				return err
			}
			reqMsg.OwnerAddress = a.Bytes()
		}
	}
	if len(reqMsg.ContractAddress) == 0 {
		if _, ok := c.fieldRaw("contract_address"); ok {
			a, err := c.addrParam("contract_address")
			if err != nil {
				return err
			}
			reqMsg.ContractAddress = a.Bytes()
		}
	}
	return nil
}

func (c *req) triggerSmartContract(w http.ResponseWriter) {
	reqMsg, env, err := c.parseTrigger()
	if err != nil {
		c.writeErr(w, err)
		return
	}
	if err := c.resolveTriggerAddrs(reqMsg); err != nil {
		c.writeErr(w, err)
		return
	}
	if len(reqMsg.OwnerAddress) == 0 {
		c.writeErr(w, invalidErr("owner_address isn't set."))
		return
	}
	if len(reqMsg.ContractAddress) == 0 {
		c.writeErr(w, invalidErr("contract_address isn't set."))
		return
	}
	tx, txid, err := c.h.b.CreateTransaction(c.r.Context(), core.Transaction_Contract_TriggerSmartContract, reqMsg, backend.BuildTxOpts{
		FeeLimit:     env.feeLimit,
		PermissionID: env.permissionID,
		Memo:         env.memo,
	})
	if err != nil {
		ext := &api.TransactionExtention{Result: backend.ReturnFromError(err)}
		out, merr := tronjson.MarshalTransactionExtention(ext, c.mopts())
		if merr != nil {
			c.writeErr(w, merr)
			return
		}
		c.writeOK(w, out)
		return
	}
	if txid.IsZero() && tx != nil {
		if id, terr := tronjson.TxID(tx); terr == nil {
			txid = id
		}
	}
	ext := &api.TransactionExtention{
		Transaction: tx,
		Txid:        txid.Bytes(),
		Result:      &api.Return{Result: true, Code: api.Return_SUCCESS},
	}
	out, err := tronjson.MarshalTransactionExtention(ext, c.mopts())
	if err != nil {
		c.writeErr(w, err)
		return
	}
	c.writeOK(w, out)
}

func (c *req) triggerConstant(w http.ResponseWriter, estimate bool) {
	reqMsg, env, err := c.parseTrigger()
	if err != nil {
		c.extentionError(w, estimate, err)
		return
	}
	if err := c.resolveTriggerAddrs(reqMsg); err != nil {
		c.extentionError(w, estimate, err)
		return
	}
	if len(reqMsg.OwnerAddress) == 0 {
		c.extentionError(w, estimate, invalidErr("owner_address isn't set."))
		return
	}
	if len(reqMsg.ContractAddress) == 0 && len(reqMsg.Data) == 0 {
		c.extentionError(w, estimate, invalidErr("At least one of contract_address and data must be set."))
		return
	}
	opts := backend.CallOpts{Solid: c.solid, Estimate: estimate}
	sim, err := c.h.b.TriggerConstantContract(c.r.Context(), reqMsg, opts)
	if err != nil {
		c.extentionError(w, estimate, err)
		return
	}
	if sim == nil {
		c.extentionError(w, estimate, invalidErr("empty simulation result"))
		return
	}
	if estimate {
		msg := sim.EstimateMessage()
		if msg == nil {
			msg = &api.EstimateEnergyMessage{Result: backend.ReturnFromError(nil)}
		}
		c.marshalMsg(w, msg)
		return
	}
	ext := sim.Extention
	if ext == nil {
		ext = &api.TransactionExtention{Result: backend.ReturnFromError(nil)}
	}
	if ext.Transaction != nil {
		tronjson.SetPermissionID(ext.Transaction, env.permissionID)
		_ = tronjson.SetExtraData(ext.Transaction, env.extraData, c.visible)
	}
	out, err := tronjson.MarshalTransactionExtention(ext, c.mopts())
	if err != nil {
		c.writeErr(w, err)
		return
	}
	c.writeOK(w, out)
}

func (c *req) extentionError(w http.ResponseWriter, estimate bool, err error) {
	ret := backend.ReturnFromError(err)
	if estimate {
		c.marshalMsg(w, &api.EstimateEnergyMessage{Result: ret})
		return
	}
	ext := &api.TransactionExtention{Result: ret}
	out, merr := tronjson.MarshalTransactionExtention(ext, c.mopts())
	if merr != nil {
		c.writeErr(w, merr)
		return
	}
	c.writeOK(w, out)
}

func (c *req) deployContract(w http.ResponseWriter) {
	env, err := c.parseEnvelope()
	if err != nil {
		c.writeErr(w, err)
		return
	}
	owner, err := c.addrParam("owner_address")
	if err != nil {
		c.writeErr(w, err)
		return
	}
	create := &core.CreateSmartContract{OwnerAddress: owner.Bytes()}
	if n, ok, err := c.fieldInt64("call_token_value"); err != nil {
		c.writeErr(w, err)
		return
	} else if ok {
		create.CallTokenValue = n
	}
	if n, ok, err := c.fieldInt64("token_id"); err != nil {
		c.writeErr(w, err)
		return
	} else if ok {
		create.TokenId = n
	}
	sc := &core.SmartContract{OriginAddress: owner.Bytes()}
	// abi: a JSON-array string (or a raw JSON array) merged as {"entrys":<abi>}.
	if abiJSON, ok := c.abiJSON(); ok && strings.TrimSpace(abiJSON) != "" {
		abi := &core.SmartContract_ABI{}
		merged := []byte(`{"entrys":` + abiJSON + `}`)
		if err := tronjson.UnmarshalMessage(merged, abi, c.uopts()); err != nil {
			c.writeErr(w, invalidErr("%v", err))
			return
		}
		sc.Abi = abi
	}
	for _, f := range []struct {
		name string
		set  func(int64)
	}{
		{"call_value", func(n int64) { sc.CallValue = n }},
		{"consume_user_resource_percent", func(n int64) { sc.ConsumeUserResourcePercent = n }},
		{"origin_energy_limit", func(n int64) { sc.OriginEnergyLimit = n }},
	} {
		if n, present, err := c.fieldInt64(f.name); err != nil {
			c.writeErr(w, err)
			return
		} else if present {
			f.set(n)
		}
	}
	// HTTP/JSON parity (P1-4): an omitted consume_user_resource_percent
	// defaults to 100 (caller pays all) at this servlet layer, while an
	// explicit 0 is preserved as "developer pays all" — the protobuf
	// path stores 0..100 exactly as given and never rewrites 0.
	if _, present, _ := c.fieldInt64("consume_user_resource_percent"); !present {
		sc.ConsumeUserResourcePercent = 100
	}
	bytecodeStr, _ := c.fieldRaw("bytecode")
	parameterStr, _ := c.fieldRaw("parameter")
	if bytecodeStr != "" || parameterStr != "" {
		bc, err := decodeHexBytes(bytecodeStr + parameterStr)
		if err != nil {
			c.writeErr(w, invalidErr("invalid bytecode: %v", err))
			return
		}
		sc.Bytecode = bc
	}
	if name, ok := c.fieldRaw("name"); ok && name != "" {
		sc.Name = name
	}
	create.NewContract = sc
	c.finishCreate(w, core.Transaction_Contract_CreateSmartContract, create, env, true)
}

// abiJSON returns the raw JSON for the abi field: the string contents when
// abi is a string, or the re-marshalled value when it is a JSON array.
func (c *req) abiJSON() (string, bool) {
	if c.fields != nil {
		if v, ok := c.fields["abi"]; ok && v != nil {
			if s, isStr := v.(string); isStr {
				return s, true
			}
			b, err := json.Marshal(v)
			if err == nil {
				return string(b), true
			}
		}
	}
	if s, ok := c.r.URL.Query()["abi"]; ok && len(s) > 0 {
		return s[0], true
	}
	return "", false
}

func (c *req) broadcastTransaction(w http.ResponseWriter) {
	tx, err := tronjson.UnmarshalTransaction(c.body, c.uopts())
	if err != nil {
		if strings.Contains(err.Error(), "contract size should be exactly 1") {
			resp := struct {
				Result  bool   `json:"result"`
				Code    string `json:"code"`
				Message string `json:"message"`
				Txid    string `json:"txid"`
			}{Result: false, Code: "CONTRACT_VALIDATE_ERROR", Message: "Contract validate error : " + err.Error(), Txid: ""}
			b, merr := json.Marshal(resp)
			if merr != nil {
				c.writeErr(w, merr)
				return
			}
			c.writeOK(w, b)
			return
		}
		writePlain(w, http.StatusOK, tronjson.ErrorJSON(err.Error()))
		return
	}
	res, err := c.h.b.BroadcastTransaction(c.r.Context(), tx)
	if err != nil {
		c.writeErr(w, err)
		return
	}
	if res == nil {
		c.writeErr(w, invalidErr("empty broadcast result"))
		return
	}
	retJSON, err := tronjson.MarshalMessage(res.Return(), c.mopts())
	if err != nil {
		c.writeErr(w, err)
		return
	}
	var m map[string]any
	if err := json.Unmarshal(retJSON, &m); err != nil {
		c.writeErr(w, err)
		return
	}
	txid := res.TxID
	if txid.IsZero() {
		if id, terr := tronjson.TxID(tx); terr == nil {
			txid = id
		}
	}
	m["txid"] = txid.Hex()
	out, err := json.Marshal(m)
	if err != nil {
		c.writeErr(w, err)
		return
	}
	c.writeOK(w, out)
}

func (c *req) broadcastHex(w http.ResponseWriter) {
	rawHex, ok := c.fieldRaw("transaction")
	if !ok {
		writePlain(w, http.StatusOK, tronjson.ErrorJSON("missing transaction"))
		return
	}
	raw, err := decodeHexBytes(strings.TrimSpace(rawHex))
	if err != nil {
		writePlain(w, http.StatusOK, tronjson.ErrorJSON(err.Error()))
		return
	}
	tx := &core.Transaction{}
	if err := proto.Unmarshal(raw, tx); err != nil {
		writePlain(w, http.StatusOK, tronjson.ErrorJSON(err.Error()))
		return
	}
	res, err := c.h.b.BroadcastTransaction(c.r.Context(), tx)
	if err != nil {
		c.writeErr(w, err)
		return
	}
	if res == nil {
		c.writeErr(w, invalidErr("empty broadcast result"))
		return
	}
	txid := res.TxID
	if txid.IsZero() {
		if id, terr := tronjson.TxID(tx); terr == nil {
			txid = id
		}
	}
	txJSON, err := tronjson.MarshalTransaction(tx, tronjson.MarshalOptions{Visible: true})
	if err != nil {
		c.writeErr(w, err)
		return
	}
	resp := struct {
		Result      bool   `json:"result"`
		Code        string `json:"code"`
		Message     string `json:"message"`
		Transaction string `json:"transaction"`
		Txid        string `json:"txid"`
	}{
		Result:      res.Accepted,
		Code:        res.Code.String(),
		Message:     res.Message,
		Transaction: string(txJSON),
		Txid:        txid.Hex(),
	}
	out, err := marshalNoEscape(resp)
	if err != nil {
		c.writeErr(w, err)
		return
	}
	c.writeOK(w, out)
}

func marshalNoEscape(v any) ([]byte, error) {
	var sb strings.Builder
	enc := json.NewEncoder(&sb)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return []byte(strings.TrimRight(sb.String(), "\n")), nil
}
