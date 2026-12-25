package tronjson

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"

	"github.com/kslamph/gotron/pb/core"
)

// Request errors, worded as in java-tron.
var (
	ErrInvalidJSON     = errors.New("INVALID JSON body")
	ErrMissingRawData  = errors.New("Field 'raw_data' is missing")
	ErrMissingContract = errors.New("Field 'contract' is missing")
)

// ErrorJSON is java-tron's error body, {"Error":msg}. java-tron discloses only
// business-error messages; pass "" for internal failures.
func ErrorJSON(msg string) []byte {
	if strings.TrimSpace(msg) == "" {
		msg = "internal server error"
	}
	return object{{"Error", quote(msg)}}.bytes()
}

// parseBody decodes a request body into a JSON object, preserving numbers.
func parseBody(data []byte, o UnmarshalOptions) (map[string]any, error) {
	// Tokenize first to enforce the size, depth and token bounds.
	p, err := newParser(data, o)
	if err != nil {
		return nil, err
	}
	depth, maxDepth := 0, limit(o.MaxDepth, DefaultMaxDepth)
	for p.tok != "" {
		switch p.tok {
		case "{", "[":
			if depth++; depth > maxDepth {
				return nil, p.errorf("Hit recursion limit.")
			}
		case "}", "]":
			depth--
		}
		if err := p.next(); err != nil {
			return nil, err
		}
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil || m == nil {
		return nil, ErrInvalidJSON
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, ErrInvalidJSON
	}
	return m, nil
}

// UnmarshalTransaction is Util.packTransaction (broadcasttransaction and the
// signing endpoints): parameter.value is a typed JSON object. txID,
// raw_data_hex and visible in the input are ignored.
//
// As in java-tron, a contract that cannot be parsed is dropped silently, so
// the result may have none.
func UnmarshalTransaction(data []byte, o UnmarshalOptions) (*core.Transaction, error) {
	body, err := parseBody(data, o)
	if err != nil {
		return nil, err
	}
	if body["raw_data"] == nil {
		return nil, ErrMissingRawData
	}
	raw, ok := body["raw_data"].(map[string]any)
	if !ok {
		return nil, ErrInvalidJSON
	}
	if raw["contract"] == nil {
		return nil, ErrMissingContract
	}
	list, ok := raw["contract"].([]any)
	if !ok {
		return nil, ErrInvalidJSON
	}
	if len(list) > 1 {
		return nil, fmt.Errorf("contract size should be exactly 1, this is extend feature ,actual :%d", len(list))
	}
	contracts := []any{}
	for _, item := range list {
		if c, ok := packContract(item, o); ok {
			contracts = append(contracts, c)
		}
	}
	raw["contract"] = contracts
	packed, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	tx := &core.Transaction{}
	// Re-serialization changes size and token count; the input is already bounded.
	o.MaxBytes = 2 * (len(packed) + 1)
	o.MaxTokens = o.MaxBytes
	if err := UnmarshalMessage(packed, tx, o); err != nil {
		return nil, err
	}
	return tx, nil
}

// packContract replaces parameter.value by the hex of the encoded message. The
// caller's type_url is kept: it is part of raw_data and therefore of txID.
func packContract(item any, o UnmarshalOptions) (map[string]any, bool) {
	c, ok := item.(map[string]any)
	if !ok {
		return nil, false
	}
	param, ok := c["parameter"].(map[string]any)
	if !ok {
		return nil, false
	}
	name, _ := c["type"].(string)
	typ, ok := core.Transaction_Contract_ContractType_value[name]
	if !ok {
		return nil, false
	}
	msg := contractMessage(core.Transaction_Contract_ContractType(typ))
	value, ok := param["value"].(map[string]any)
	if msg == nil || !ok {
		return nil, false
	}
	data, err := json.Marshal(value)
	if err != nil || UnmarshalMessage(data, msg, o) != nil {
		return nil, false
	}
	var enc []byte
	if proposal, ok := msg.(*core.ProposalCreateContract); ok {
		enc, err = marshalProposal(proposal, value["parameters"], o)
	} else {
		enc, err = deterministic.Marshal(msg)
	}
	if err != nil {
		return nil, false
	}
	param["value"] = fmt.Sprintf("%x", enc)
	return c, true
}

// marshalProposal encodes parameters, the only map in a contract, in request
// order as java-tron does: the order is part of txID. A repeated key keeps its
// first position and last value. entries is the request's parameters member.
func marshalProposal(msg *core.ProposalCreateContract, entries any, o UnmarshalOptions) ([]byte, error) {
	list, ok := entries.([]any)
	if !ok && entries != nil {
		list = []any{entries}
	}
	// parameters is the highest-numbered field, so entries can be appended.
	out, err := deterministic.Marshal(&core.ProposalCreateContract{OwnerAddress: msg.OwnerAddress})
	if err != nil {
		return nil, err
	}
	done := map[int64]bool{}
	for _, entry := range list {
		data, err := json.Marshal(map[string]any{"parameters": []any{entry}})
		if err != nil {
			return nil, err
		}
		one := &core.ProposalCreateContract{}
		if err := UnmarshalMessage(data, one, o); err != nil {
			return nil, err
		}
		for k := range one.Parameters {
			if done[k] {
				continue
			}
			done[k] = true
			b, err := deterministic.Marshal(&core.ProposalCreateContract{Parameters: map[int64]int64{k: msg.Parameters[k]}})
			if err != nil {
				return nil, err
			}
			out = append(out, b...)
		}
	}
	return out, nil
}

// SetPermissionID sets the first contract's Permission_id when id > 0.
func SetPermissionID(tx *core.Transaction, id int32) {
	if c := tx.GetRawData().GetContract(); id > 0 && len(c) > 0 {
		c[0].PermissionId = id
	}
}

// SetExtraData sets the memo from a create request's extra_data: UTF-8 text
// when visible, otherwise hex. Note that output always shows raw_data.data as
// hex.
func SetExtraData(tx *core.Transaction, data string, visible bool) error {
	if data == "" {
		return nil
	}
	b := []byte(data)
	if !visible {
		var err error
		if b, err = decodeHex(data); err != nil {
			return fmt.Errorf("invalid extra_data: %w", err)
		}
	}
	if tx.RawData == nil {
		tx.RawData = &core.TransactionRaw{}
	}
	tx.RawData.Data = b
	return nil
}

// QueryVisible is Util.getVisible: the ?visible= query parameter.
func QueryVisible(r *http.Request) bool {
	return r != nil && r.URL != nil && strings.EqualFold(r.URL.Query().Get("visible"), "true")
}

// BodyVisible is Util.getVisiblePost: the top-level "visible" member of a JSON
// or form body, the last one winning. It tolerates what UnmarshalMessage does
// (single quotes, trailing commas). Unreadable bodies yield false.
func BodyVisible(contentType string, body []byte) bool {
	if contentType == "application/x-www-form-urlencoded" && !bytes.HasPrefix(bytes.TrimSpace(body), []byte("{")) {
		form, err := url.ParseQuery(string(body))
		return err == nil && strings.EqualFold(form.Get("visible"), "true")
	}
	p, err := newParser(body, UnmarshalOptions{})
	if err != nil || p.tok != "{" {
		return false
	}
	unquoted := func(t string) string { return strings.Trim(t, `"'`) }
	visible, depth, prev := false, 0, ""
	for p.tok != "" {
		tok := p.tok
		switch tok {
		case "{", "[":
			depth++
		case "}", "]":
			depth--
		}
		if err := p.next(); err != nil {
			return false
		}
		if tok == ":" && depth == 1 && unquoted(prev) == "visible" {
			visible = strings.EqualFold(unquoted(p.tok), "true")
		}
		prev = tok
	}
	return depth == 0 && visible
}

// queryVisibleEndpoints are the handlers whose POST reads ?visible= from the
// query, like GET.
var queryVisibleEndpoints = map[string]bool{
	"getassetissuelist": true, "getchainparameters": true, "getnextmaintenancetime": true,
	"getnowblock": true, "getrcm": true, "listexchanges": true, "listnodes": true,
	"listproposals": true, "listwitnesses": true, "totaltransaction": true,
}

// ExtractVisibleFlag applies java-tron's rule for the request's endpoint (the
// last path element): GET reads the query; POST reads only the body and ignores
// the query, except for queryVisibleEndpoints.
func ExtractVisibleFlag(r *http.Request, body []byte) bool {
	if r == nil {
		return BodyVisible("", body)
	}
	if r.Method == http.MethodGet || r.Method == http.MethodHead ||
		r.URL != nil && queryVisibleEndpoints[path.Base(r.URL.Path)] {
		return QueryVisible(r)
	}
	return BodyVisible(r.Header.Get("Content-Type"), body)
}
