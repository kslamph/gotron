package tronjson

import (
	"testing"

	"github.com/kslamph/gotron/pb/core"
)

func FuzzUnmarshal(f *testing.F) {
	f.Add([]byte(`{"raw_data":{"contract":[{"type":"TransferContract","parameter":{"value":{"amount":1}}}]}}`), true)
	f.Add([]byte(`{"assetV2":[{"key":"a","value":1}],"account_name":"\ud800","x":{"y":[}]}}`), false)
	f.Fuzz(func(t *testing.T, data []byte, visible bool) {
		o := UnmarshalOptions{Visible: visible}
		_ = UnmarshalMessage(data, &core.Account{}, o)
		_, _ = UnmarshalTransaction(data, o)
	})
}
