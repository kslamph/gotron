package tvm

import (
	"encoding/hex"
	"os"
	"strings"
	"testing"
)

func selector(sig string, args ...Hash) []byte {
	h := Keccak256([]byte(sig))
	out := append([]byte{}, h[:4]...)
	for _, a := range args {
		out = append(out, a[:]...)
	}
	return out
}

func deployToken(t *testing.T) (*env, TronAddr) {
	t.Helper()
	raw, err := os.ReadFile("testdata/token.hex")
	if err != nil {
		t.Fatal(err)
	}
	code, err := hex.DecodeString(strings.TrimSpace(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	supply := num(1000)
	e := newEnv(t)
	res := e.evm().Create(Message{Caller: owner, Input: append(code, supply[:]...), EnergyLimit: testEnergy})
	if res.Err != nil {
		t.Fatalf("deploy: %v", res.Err)
	}
	// Independently computed: keccak256(txID || owner21)[12:].
	eq(t, "address", hex.EncodeToString(res.ContractAddress[:]), "41ccf74a038cff6e6c6bb741a1ddb556034352ca5c")
	runtime := e.state.GetCode(res.ContractAddress)
	eq(t, "returned code", string(res.ReturnData), string(runtime))
	if res.EnergyUsed <= uint64(len(runtime))*createDataEnergy {
		t.Errorf("energy %d does not cover the code deposit", res.EnergyUsed)
	}
	return e, res.ContractAddress
}

func (e *env) balanceOf(token, who TronAddr) Hash {
	e.t.Helper()
	res := e.call(Message{To: token, Input: selector("balanceOf(address)", addrHashWord(who))})
	if res.Err != nil {
		e.t.Fatalf("balanceOf: %v", res.Err)
	}
	return Hash(res.ReturnData)
}

func TestTRC20(t *testing.T) {
	e, token := deployToken(t)
	eq(t, "supply", e.balanceOf(token, owner), num(1000))
	e.state.logs = nil

	transfer := selector("transfer(address,uint256)", addrHashWord(other), num(300))
	res := e.call(Message{To: token, Input: transfer})
	if res.Err != nil {
		t.Fatalf("transfer: %v", res.Err)
	}
	eq(t, "return", Hash(res.ReturnData), num(1))
	eq(t, "sender", e.balanceOf(token, owner), num(700))
	eq(t, "recipient", e.balanceOf(token, other), num(300))
	if len(e.state.logs) != 1 {
		t.Fatalf("logs = %d, want 1", len(e.state.logs))
	}
	log := e.state.logs[0]
	eq(t, "log address", log.Address, token)
	eq(t, "topics", len(log.Topics), 3)
	eq(t, "topic0", hex.EncodeToString(log.Topics[0][:]), "ddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef")
	eq(t, "from", log.Topics[1], addrHashWord(owner))
	eq(t, "to", log.Topics[2], addrHashWord(other))
	eq(t, "value", Hash(log.Data), num(300))
}

func TestTRC20FailureEnergy(t *testing.T) {
	e, token := deployToken(t)
	e.state.logs = nil

	// REVERT keeps the remainder and the reason.
	over := selector("transfer(address,uint256)", addrHashWord(other), num(5000))
	res := e.call(Message{To: token, Input: over})
	wantErr(t, res.Err, ErrRevert)
	if res.EnergyUsed == 0 || res.EnergyUsed > 5000 {
		t.Errorf("revert used %d energy", res.EnergyUsed)
	}
	if !strings.Contains(string(res.ReturnData), "insufficient balance") {
		t.Errorf("revert data %x", res.ReturnData)
	}

	// The exact energy succeeds; one less burns everything.
	transfer := selector("transfer(address,uint256)", addrHashWord(other), num(1))
	snap := e.state.Snapshot()
	used := e.call(Message{To: token, Input: transfer}).EnergyUsed
	e.state.RevertToSnapshot(snap)

	res = e.call(Message{To: token, Input: transfer, EnergyLimit: used - 1})
	wantErr(t, res.Err, ErrOutOfEnergy)
	eq(t, "OOG energy", res.EnergyUsed, used-1)
	eq(t, "logs after OOG", len(e.state.logs), 0)
	eq(t, "balance after OOG", e.balanceOf(token, other), Hash{})

	res = e.call(Message{To: token, Input: transfer, EnergyLimit: used})
	eq(t, "exact limit error", res.Err, nil)
	eq(t, "exact limit energy", res.EnergyUsed, used)
}
