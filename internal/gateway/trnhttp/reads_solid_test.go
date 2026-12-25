package trnhttp

import (
	"encoding/json"
	"slices"
	"testing"
)

// java-tron reads /walletsolidity through a solidified state view
// (SolidityCursorFilter), so blocks above the solid height do not exist there.
func TestReadsSolidBlockLists(t *testing.T) {
	_, h := chain(t)
	nums := func(from, to int64) []int64 {
		var out []int64
		for n := from; n <= to; n++ {
			out = append(out, n)
		}
		return out
	}
	for _, c := range []struct {
		url  string
		want []int64
	}{
		{"/walletsolidity/getblockbylimitnext?startNum=108&endNum=115", nums(108, solidNum)},
		{"/walletsolidity/getblockbylimitnext?startNum=108&endNum=111", nums(108, solidNum)},
		{"/walletsolidity/getblockbylimitnext?startNum=110&endNum=112", nums(solidNum, solidNum)},
		{"/walletsolidity/getblockbylimitnext?startNum=111&endNum=115", nil},
		{"/wallet/getblockbylimitnext?startNum=108&endNum=115", nums(108, 114)},
		// GetBlockByLatestNumServlet: the window ends at the solidified head.
		{"/walletsolidity/getblockbylatestnum?num=3", nums(108, solidNum)},
		{"/wallet/getblockbylatestnum?num=3", nums(118, headNum)},
	} {
		if c.want == nil {
			wantJSON(t, h, "GET", c.url, "", `{}`)
			continue
		}
		code, b, _ := do(t, h, "GET", c.url, "")
		var v struct {
			Block []blockJSON `json:"block"`
		}
		if err := json.Unmarshal(b, &v); err != nil {
			t.Fatalf("%s: %s: %v", c.url, b, err)
		}
		var got []int64
		for _, blk := range v.Block {
			got = append(got, blk.Header.Raw.Number)
		}
		if code != 200 || !slices.Equal(got, c.want) {
			t.Errorf("%s: code=%d blocks=%v, want %v", c.url, code, got, c.want)
		}
	}
}

// GetBlockByIdServlet prints {} for a block the solid view lacks, while
// Wallet.getBlock rejects a hash whose height is above the solid head.
func TestReadsSolidBlockByID(t *testing.T) {
	a, h := chain(t)
	atSolid, above := blockID(t, a.Blocks[solidNum]), blockID(t, a.Blocks[solidNum+1])
	unknownAbove := "000000000000006f" + atSolid[16:] // height 111
	for _, u := range []string{
		"/walletsolidity/getblockbyid?value=" + atSolid,
		"/walletsolidity/getblock?id_or_num=" + atSolid,
		"/wallet/getblockbyid?value=" + above,
		"/wallet/getblock?id_or_num=" + above,
	} {
		if got := getBlockJSON(t, h, "GET", u, "").Header.Raw.Number; got == 0 {
			t.Errorf("%s: block missing", u)
		}
	}
	wantJSON(t, h, "GET", "/walletsolidity/getblockbyid?value="+above, "", `{}`)
	wantJSON(t, h, "POST", "/walletsolidity/getblockbyid", `{"value":"`+above+`"}`, `{}`)
	for _, id := range []string{above, unknownAbove} {
		wantError(t, h, "GET", "/walletsolidity/getblock?id_or_num="+id, "", "legal block hash")
		wantError(t, h, "POST", "/walletsolidity/getblock", `{"id_or_num":"`+id+`","detail":true}`, "legal block hash")
	}
}

// With nothing solidified, no solidity read may answer with head data.
func TestReadsNoSolidBlock(t *testing.T) {
	a, h := chain(t)
	id := blockID(t, a.Blocks[5])
	a.Update(func() { a.SolidHeight = -1 })
	for _, u := range []string{
		"/walletsolidity/getblockbylimitnext?startNum=1&endNum=5",
		"/walletsolidity/getblockbylatestnum?num=3",
		"/walletsolidity/getblockbyid?value=" + id,
		"/walletsolidity/getblock?id_or_num=" + id,
	} {
		wantJSON(t, h, "GET", u, "", `{}`)
	}
}
