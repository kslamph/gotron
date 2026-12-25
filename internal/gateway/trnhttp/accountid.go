package trnhttp

import (
	"net/http"

	"github.com/kslamph/gotron/internal/tronjson"
)

// accountByID serves getaccountbyid. account_id is hex unless visible, as in
// java-tron.
func (c *req) accountByID(w http.ResponseWriter) {
	s, ok := c.fieldRaw("account_id")
	if !ok {
		c.writeErr(w, invalidErr("missing parameter account_id"))
		return
	}
	id := []byte(s)
	if !c.visible {
		var err error
		if id, err = decodeHexBytes(s); err != nil {
			c.writeErr(w, invalidErr("invalid account_id: %v", err))
			return
		}
	}
	v, err := c.h.b.GetAccountByID(c.r.Context(), id, c.solid)
	if err != nil {
		c.writeReadErr(w, err)
		return
	}
	out, err := tronjson.MarshalAccount(v, c.mopts())
	if err != nil {
		c.writeErr(w, err)
		return
	}
	c.writeOK(w, out)
}
