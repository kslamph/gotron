package trnhttp

import (
	"encoding/hex"
	"testing"

	"github.com/kslamph/gotron/internal/backend"

	"google.golang.org/protobuf/proto"
)

// A failed inspection is an Error reply, never a body without result.code,
// which reads as success.
func TestSignInspectionUnsupported(t *testing.T) {
	a, h := chain(t)
	a.Update(func() {
		a.Fail["GetTransactionSignWeight"] = backend.ErrUnsupportedInFollowerMode
		a.Fail["GetTransactionApprovedList"] = backend.ErrUnsupportedInFollowerMode
	})
	raw, err := proto.Marshal(transfer(t, 1))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"getsignweight", "gettransactionsignweight", "getapprovedlist", "gettransactionapprovedlist"} {
		wantError(t, h, "GET", "/wallet/"+name+"?value="+hex.EncodeToString(raw), "",
			backend.ErrUnsupportedInFollowerMode.Error())
	}
}
