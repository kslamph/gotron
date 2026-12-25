// Package trnhttp serves java-tron's HTTP REST API (/wallet/* and
// /walletsolidity/*) on top of backend.Backend, printing with tronjson.
package trnhttp

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"strconv"
	"strings"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pkg/tron"
)

// Handler is the HTTP gateway. Use NewHandler.
type Handler struct {
	b       backend.Backend
	maxBody int64
}

// Option configures a Handler.
type Option func(*Handler)

// WithMaxBodyBytes caps request bodies (default tronjson.DefaultMaxBytes).
func WithMaxBodyBytes(n int64) Option {
	return func(h *Handler) {
		if n > 0 {
			h.maxBody = n
		}
	}
}

// NewHandler returns an http.Handler serving /wallet/* and /walletsolidity/*.
func NewHandler(b backend.Backend, opts ...Option) http.Handler {
	h := &Handler{b: b, maxBody: tronjson.DefaultMaxBytes}
	for _, o := range opts {
		if o != nil {
			o(h)
		}
	}
	if h.maxBody <= 0 {
		h.maxBody = tronjson.DefaultMaxBytes
	}
	return h
}

// req is one dispatched request with its body read once.
type req struct {
	h        *Handler
	r        *http.Request
	body     []byte
	visible  bool
	solid    bool
	endpoint string
	fields   map[string]any // JSON body object, if any
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p := r.URL.Path
	solid := false
	switch {
	case strings.HasPrefix(p, "/walletsolidity/"):
		solid = true
	case strings.HasPrefix(p, "/wallet/"):
	default:
		writePlain(w, http.StatusNotFound, tronjson.ErrorJSON("unknown endpoint: "+p))
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		writePlain(w, http.StatusMethodNotAllowed, tronjson.ErrorJSON("method not allowed"))
		return
	}
	var body []byte
	if r.Body != nil {
		b, err := io.ReadAll(io.LimitReader(r.Body, h.maxBody+1))
		if err != nil {
			h.writeErr(w, backend.Errorf(backend.ErrInvalidArgument, "read body: %v", err))
			return
		}
		body = b
	}
	if int64(len(body)) > h.maxBody {
		h.writeErr(w, backend.Errorf(backend.ErrInvalidArgument, "request body too large"))
		return
	}
	c := &req{
		h: h, r: r, body: body, solid: solid,
		endpoint: strings.ToLower(path.Base(p)),
		visible:  tronjson.ExtractVisibleFlag(r, body),
	}
	c.fields = parseFields(body)
	c.dispatch(w)
}

func parseFields(body []byte) map[string]any {
	if len(strings.TrimSpace(string(body))) == 0 {
		return nil
	}
	dec := json.NewDecoder(strings.NewReader(string(body)))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return nil
	}
	return m
}

func writePlain(w http.ResponseWriter, status int, b []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(b)
}

func (h *Handler) writeErr(w http.ResponseWriter, err error) {
	status, b := backend.HTTPError(err)
	if b == nil {
		b = []byte("{}")
	}
	writePlain(w, status, b)
}

// writeReadErr: ErrNotFound on a read endpoint prints {} (java-tron prints an
// empty object for a missing lookup rather than an error).
func (h *Handler) writeReadErr(w http.ResponseWriter, err error) {
	if errors.Is(err, backend.ErrNotFound) {
		writePlain(w, http.StatusOK, []byte("{}"))
		return
	}
	h.writeErr(w, err)
}

func (c *req) writeErr(w http.ResponseWriter, err error) { c.h.writeErr(w, err) }
func (c *req) writeReadErr(w http.ResponseWriter, err error) {
	c.h.writeReadErr(w, err)
}

func (c *req) writeOK(w http.ResponseWriter, b []byte) {
	writePlain(w, http.StatusOK, b)
}

// opts are tronjson marshal options for this request.
func (c *req) mopts() tronjson.MarshalOptions { return tronjson.MarshalOptions{Visible: c.visible} }

// --- parameter helpers ------------------------------------------------------

// fieldRaw returns the string form of a field: JSON body first, then query.
func (c *req) fieldRaw(names ...string) (string, bool) {
	for _, n := range names {
		if c.fields != nil {
			if v, ok := c.fields[n]; ok && v != nil {
				return stringify(v), true
			}
		}
	}
	q := c.r.URL.Query()
	for _, n := range names {
		if v := q.Get(n); v != "" {
			return v, true
		}
	}
	return "", false
}

func stringify(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case json.Number:
		return t.String()
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(t)
	default:
		b, _ := json.Marshal(t)
		return string(b)
	}
}

func parseInt64Str(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, fmt.Errorf("empty number")
	}
	t := s
	neg := false
	if strings.HasPrefix(t, "-") {
		neg, t = true, t[1:]
	} else if strings.HasPrefix(t, "+") {
		t = t[1:]
	}
	if strings.HasPrefix(t, "0x") || strings.HasPrefix(t, "0X") {
		u, err := strconv.ParseUint(t[2:], 16, 64)
		if err != nil {
			return 0, err
		}
		n := int64(u)
		if neg {
			n = -n
		}
		return n, nil
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err == nil {
		return n, nil
	}
	// Tolerate "1.0"-style JSON numbers.
	f, ferr := strconv.ParseFloat(s, 64)
	if ferr != nil {
		return 0, err
	}
	return int64(f), nil
}

func (c *req) fieldInt64(names ...string) (int64, bool, error) {
	s, ok := c.fieldRaw(names...)
	if !ok {
		return 0, false, nil
	}
	n, err := parseInt64Str(s)
	if err != nil {
		return 0, true, backend.Errorf(backend.ErrInvalidArgument, "invalid number %q", s)
	}
	return n, true, nil
}

// int64Param is fieldInt64 with a missing-field error when required.
func (c *req) int64Param(names ...string) (int64, error) {
	n, ok, err := c.fieldInt64(names...)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, backend.Errorf(backend.ErrInvalidArgument, "missing parameter %s", names[0])
	}
	return n, nil
}

func (c *req) parseAddress(s string) (tron.Address, error) {
	if strings.TrimSpace(s) == "" {
		return tron.Address{}, backend.Errorf(backend.ErrInvalidArgument, "missing address")
	}
	var a tron.Address
	var err error
	if c.visible {
		a, err = tron.ParseBase58(s)
	} else {
		a, err = tron.ParseHex(s)
	}
	if err != nil {
		return tron.Address{}, backend.Errorf(backend.ErrInvalidArgument, "invalid address: %v", err)
	}
	return a, nil
}

func (c *req) addrParam(names ...string) (tron.Address, error) {
	s, ok := c.fieldRaw(names...)
	if !ok {
		return tron.Address{}, backend.Errorf(backend.ErrInvalidArgument, "missing parameter %s", names[0])
	}
	return c.parseAddress(s)
}

func (c *req) txIDParam(names ...string) (tron.TxID, error) {
	s, ok := c.fieldRaw(names...)
	if !ok {
		return tron.TxID{}, backend.Errorf(backend.ErrInvalidArgument, "missing parameter %s", names[0])
	}
	id, err := tron.ParseTxIDHex(strings.TrimSpace(s))
	if err != nil {
		return tron.TxID{}, backend.Errorf(backend.ErrInvalidArgument, "invalid transaction id: %v", err)
	}
	return id, nil
}

func (c *req) blockIDParam(names ...string) (tron.BlockID, error) {
	s, ok := c.fieldRaw(names...)
	if !ok {
		return tron.BlockID{}, backend.Errorf(backend.ErrInvalidArgument, "missing parameter %s", names[0])
	}
	id, err := tron.ParseBlockIDHex(strings.TrimSpace(s))
	if err != nil {
		return tron.BlockID{}, backend.Errorf(backend.ErrInvalidArgument, "invalid block id: %v", err)
	}
	return id, nil
}

// decodeHexBytes is java-tron's ByteArray.fromHexString: optional 0x, odd
// length left-padded.
func decodeHexBytes(s string) ([]byte, error) {
	s = strings.TrimSpace(s)
	s = strings.TrimPrefix(s, "0x")
	s = strings.TrimPrefix(s, "0X")
	if s == "" {
		return nil, nil
	}
	if len(s)%2 != 0 {
		s = "0" + s
	}
	return hex.DecodeString(s)
}

func invalidErr(format string, args ...any) error {
	return backend.Errorf(backend.ErrInvalidArgument, format, args...)
}
