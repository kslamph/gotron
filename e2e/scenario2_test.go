package e2e

import (
	"encoding/binary"
	"encoding/hex"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"

	tronlib "github.com/kslamph/tronlib/v2"
	"github.com/kslamph/tronlib/v2/contract"
	txtx "github.com/kslamph/tronlib/v2/tx"
)

// ABI matching ../internal/tvm/testdata/Token.sol exactly.
const fixtureTokenABI = `[
  {"type":"function","name":"balanceOf","stateMutability":"view",
   "inputs":[{"name":"who","type":"address"}],
   "outputs":[{"name":"","type":"uint256"}]},
  {"type":"function","name":"totalSupply","stateMutability":"view",
   "inputs":[],"outputs":[{"name":"","type":"uint256"}]},
  {"type":"function","name":"transfer","stateMutability":"nonpayable",
   "inputs":[{"name":"to","type":"address"},{"name":"value","type":"uint256"}],
   "outputs":[{"name":"","type":"bool"}]},
  {"type":"event","name":"Transfer","anonymous":false,
   "inputs":[{"name":"from","type":"address","indexed":true},
             {"name":"to","type":"address","indexed":true},
             {"name":"value","type":"uint256","indexed":false}]}
]`

func wordUint(n uint64) []byte {
	out := make([]byte, 32)
	binary.BigEndian.PutUint64(out[24:], n)
	return out
}

// Scenario 2 — tronlib smart contracts: deploy the checked-in fixture
// token (internal/tvm/testdata/token.hex) and drive it through
// tronlib's generic contract.Instance (balanceOf/totalSupply/transfer,
// cost preview, Transfer event decoding); then deploy a full ERC-20
// (e2e/testdata/FullToken.sol) and drive it through cli.Token
// (name/symbol/decimals/totalSupply/balanceOf/transfer/approve/
// allowance/transferFrom).
//
// Note: the fixture Token.sol implements only balanceOf/totalSupply/
// transfer, so cli.Token (which eagerly reads decimals()) cannot open
// it — that incompatibility is asserted explicitly below; the full
// cli.Token surface is proven against FullToken instead.
func TestScenario2ContractsAndToken(t *testing.T) {
	_, cli := startDevnet(t)
	ctx := testCtx(t)
	root := e2eRoot(t)

	// --- Fixture token deploy ----------------------------------------------
	rawHex, err := os.ReadFile(filepath.Join(root, "..", "internal", "tvm", "testdata", "token.hex"))
	if err != nil {
		t.Fatal(err)
	}
	code, err := hex.DecodeString(strings.TrimSpace(string(rawHex)))
	if err != nil {
		t.Fatal(err)
	}
	code = append(code, wordUint(1000)...) // constructor supply
	deploy, err := cli.Account(alice()).Deploy(ctx, txtx.DeployParams{
		Name:                       "Token",
		Bytecode:                   code,
		ConsumeUserResourcePercent: 100,
		OriginEnergyLimit:          10_000_000,
	})
	if err != nil {
		t.Fatalf("build fixture deploy: %v", err)
	}
	signed, err := deploy.Sign(aliceKey)
	if err != nil {
		t.Fatal(err)
	}
	rec := broadcastSolid(t, cli, signed)
	txidBytes, err := hex.DecodeString(rec.TxID)
	if err != nil {
		t.Fatal(err)
	}
	fixtureAddr, err := txtx.DeployAddress(txidBytes, alice())
	if err != nil {
		t.Fatalf("fixture token address: %v", err)
	}
	t.Logf("fixture token at %s (deploy block %d)", fixtureAddr, rec.BlockNum)

	inst, err := cli.Contract(ctx, fixtureAddr)
	if err != nil {
		t.Fatal(err)
	}
	if err := inst.UseABI(fixtureTokenABI); err != nil {
		t.Fatalf("fixture ABI: %v", err)
	}
	balRes, err := inst.Call(ctx, "balanceOf", contract.AddressArg(alice()))
	if err != nil {
		t.Fatalf("fixture balanceOf(alice): %v", err)
	}
	bal, err := balRes.BigInt()
	if err != nil {
		t.Fatal(err)
	}
	if bal.Cmp(big.NewInt(1000)) != 0 {
		t.Fatalf("fixture balanceOf(alice) = %s, want 1000", bal)
	}
	supRes, err := inst.Call(ctx, "totalSupply")
	if err != nil {
		t.Fatalf("fixture totalSupply: %v", err)
	}
	sup, err := supRes.BigInt()
	if err != nil {
		t.Fatal(err)
	}
	if sup.Cmp(big.NewInt(1000)) != 0 {
		t.Fatalf("fixture totalSupply = %s, want 1000", sup)
	}

	// cli.Token must reject the fixture: it has no decimals().
	if _, err := cli.Token(ctx, fixtureAddr); err == nil {
		t.Fatal("cli.Token unexpectedly opened the metadata-less fixture token")
	} else {
		t.Logf("cli.Token(fixture) rejected as expected: %v", err)
	}

	// Transfer 300 fixture tokens alice -> bob, with simulation + preview.
	call, err := inst.Invoke(ctx, alice(), 0, "transfer",
		contract.AddressArg(bob()), contract.BigIntArg(big.NewInt(300)))
	if err != nil {
		t.Fatalf("build fixture transfer: %v", err)
	}
	est, err := call.Simulate(ctx)
	if err != nil {
		t.Fatalf("simulate fixture transfer: %v", err)
	}
	if est.Revert != "" || est.Energy <= 0 {
		t.Fatalf("simulation revert=%q energy=%d, want success energy>0", est.Revert, est.Energy)
	}
	preview, err := cli.Account(alice()).CostPreview(ctx, call)
	if err != nil {
		t.Fatalf("cost preview: %v", err)
	}
	if preview.EnergyNeeded <= 0 || preview.TotalFloor <= 0 {
		t.Fatalf("preview energy=%d floor=%v SUN, want both > 0", preview.EnergyNeeded, preview.TotalFloor)
	}
	t.Logf("fixture transfer energy=%d preview floor=%v SUN", est.Energy, preview.TotalFloor)

	signedCall, err := call.Sign(aliceKey)
	if err != nil {
		t.Fatal(err)
	}
	trec := broadcast(t, cli, signedCall)
	balRes, err = inst.Call(ctx, "balanceOf", contract.AddressArg(bob()))
	if err != nil {
		t.Fatal(err)
	}
	bal, err = balRes.BigInt()
	if err != nil {
		t.Fatal(err)
	}
	if bal.Cmp(big.NewInt(300)) != 0 {
		t.Fatalf("fixture balanceOf(bob) = %s, want 300", bal)
	}

	// Event decoding from the receipt via tronlib/event registry.
	var transferLog *tronlib.Log
	for i := range trec.Logs {
		if trec.Logs[i].EventName == "Transfer" {
			transferLog = &trec.Logs[i]
			break
		}
	}
	if transferLog == nil {
		t.Fatalf("no decoded Transfer event in receipt logs: %+v", trec.Logs)
	}
	params := map[string]any{}
	for _, p := range transferLog.Parameters {
		params[p.Name] = p.Value
	}
	fromAddr, ok := params["from"].(tronlib.Address)
	if !ok || fromAddr != alice() {
		t.Fatalf("Transfer.from = %v (%T), want alice %s", params["from"], params["from"], alice())
	}
	toAddr, ok := params["to"].(tronlib.Address)
	if !ok || toAddr != bob() {
		t.Fatalf("Transfer.to = %v (%T), want bob %s", params["to"], params["to"], bob())
	}
	val, ok := params["value"].(*big.Int)
	if !ok || val.Cmp(big.NewInt(300)) != 0 {
		t.Fatalf("Transfer.value = %v (%T), want 300", params["value"], params["value"])
	}
	t.Logf("fixture Transfer event decoded: from=%s to=%s value=%s", fromAddr, toAddr, val)

	// --- Full ERC-20 through cli.Token --------------------------------------
	fullAddr := deployFullToken(t, cli, aliceKey)
	tok, err := cli.Token(ctx, fullAddr)
	if err != nil {
		t.Fatalf("cli.Token(full): %v", err)
	}
	name, err := tok.Name(ctx)
	if err != nil {
		t.Fatalf("tok.Name: %v", err)
	}
	symbol, err := tok.Symbol(ctx)
	if err != nil {
		t.Fatalf("tok.Symbol: %v", err)
	}
	if name != "E2EToken" || symbol != "E2E" || tok.Decimals() != 6 {
		t.Fatalf("metadata name=%q symbol=%q decimals=%d, want E2EToken/E2E/6", name, symbol, tok.Decimals())
	}
	total, err := tok.TotalSupply(ctx)
	if err != nil {
		t.Fatalf("tok.TotalSupply: %v", err)
	}
	if total.Raw().String() != "1000000000000" {
		t.Fatalf("totalSupply raw = %s, want 1000000000000", total.Raw())
	}
	aliceBal, err := tok.BalanceOf(ctx, alice())
	if err != nil {
		t.Fatalf("tok.BalanceOf(alice): %v", err)
	}
	if aliceBal.Raw().Cmp(total.Raw()) != 0 {
		t.Fatalf("alice full-token balance = %s, want totalSupply %s", aliceBal.Raw(), total.Raw())
	}

	// Transfer 1.5 whole tokens alice -> bob via the token handle.
	amt15, err := tok.Amount("1.5")
	if err != nil {
		t.Fatal(err)
	}
	if amt15.Raw().String() != "1500000" {
		t.Fatalf("Amount(1.5) raw = %s, want 1500000", amt15.Raw())
	}
	move, err := tok.Transfer(ctx, alice(), bob(), amt15)
	if err != nil {
		t.Fatalf("tok.Transfer build: %v", err)
	}
	preview2, err := cli.Account(alice()).CostPreview(ctx, move)
	if err != nil {
		t.Fatalf("tok transfer cost preview: %v", err)
	}
	if preview2.EnergyNeeded <= 0 {
		t.Fatalf("tok transfer preview energy=%d, want >0", preview2.EnergyNeeded)
	}
	signedMove, err := move.Sign(aliceKey)
	if err != nil {
		t.Fatal(err)
	}
	broadcast(t, cli, signedMove)
	bobBal, err := tok.BalanceOf(ctx, bob())
	if err != nil {
		t.Fatal(err)
	}
	if bobBal.Raw().String() != "1500000" || bobBal.String() != "1.5" {
		t.Fatalf("bob balance raw=%s str=%q, want 1500000/\"1.5\"", bobBal.Raw(), bobBal.String())
	}

	// Approve carol for 3 whole tokens; spender pulls 1 via transferFrom
	// through the generic contract instance (token.Handle has no
	// transferFrom builder).
	three, err := tok.Whole(3)
	if err != nil {
		t.Fatal(err)
	}
	approve, err := tok.Approve(ctx, alice(), carol(), three)
	if err != nil {
		t.Fatalf("tok.Approve build: %v", err)
	}
	signedApprove, err := approve.Sign(aliceKey)
	if err != nil {
		t.Fatal(err)
	}
	broadcast(t, cli, signedApprove)
	allow, err := tok.Allowance(ctx, alice(), carol())
	if err != nil {
		t.Fatalf("tok.Allowance: %v", err)
	}
	if allow.Raw().String() != "3000000" {
		t.Fatalf("allowance raw = %s, want 3000000 (3 whole)", allow.Raw())
	}

	// Carol must exist on-chain to send transferFrom: fund her TRX (this
	// also creates her account). The amount must cover her energy burn:
	// P1-2 caps TRX-backed energy by the liquid balance, so the previous
	// 1-TRX dust funding no longer suffices for transferFrom.
	fund, err := cli.Account(alice()).TransferTRX(ctx, carol(), tronlib.TRX(100))
	if err != nil {
		t.Fatalf("build carol funding: %v", err)
	}
	signedFund, err := fund.Sign(aliceKey)
	if err != nil {
		t.Fatal(err)
	}
	broadcast(t, cli, signedFund)

	abiRaw, err := os.ReadFile(filepath.Join(root, "testdata", "fulltoken.abi.json"))
	if err != nil {
		t.Fatal(err)
	}
	finst, err := cli.Contract(ctx, fullAddr)
	if err != nil {
		t.Fatal(err)
	}
	if err := finst.UseABI(string(abiRaw)); err != nil {
		t.Fatalf("full ABI: %v", err)
	}
	one, err := tok.Whole(1)
	if err != nil {
		t.Fatal(err)
	}
	pull, err := finst.Invoke(ctx, carol(), 0, "transferFrom",
		contract.AddressArg(alice()), contract.AddressArg(bob()), contract.BigIntArg(one.Raw()))
	if err != nil {
		t.Fatalf("transferFrom build: %v", err)
	}
	signedPull, err := pull.Sign(carolKey)
	if err != nil {
		t.Fatal(err)
	}
	broadcast(t, cli, signedPull)
	bobBal, err = tok.BalanceOf(ctx, bob())
	if err != nil {
		t.Fatal(err)
	}
	if bobBal.Raw().String() != "2500000" {
		t.Fatalf("bob balance after transferFrom raw = %s, want 2500000", bobBal.Raw())
	}
	allow, err = tok.Allowance(ctx, alice(), carol())
	if err != nil {
		t.Fatal(err)
	}
	if allow.Raw().String() != "2000000" {
		t.Fatalf("allowance after pull raw = %s, want 2000000", allow.Raw())
	}
	t.Logf("cli.Token full flow OK: name=%s symbol=%s bob=%s allowance(carol)=%s", name, symbol, bobBal, allow)
}
