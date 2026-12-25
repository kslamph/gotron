package eventbus

import (
	"testing"

	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

func hash(b byte) tron.Hash {
	var h tron.Hash
	for i := range h {
		h[i] = b
	}
	return h
}

func TestBlockFilterMatchesType(t *testing.T) {
	all := BlockFilter{}
	for _, ty := range []BlockEventType{BlockUnspecified, BlockNew, BlockSolid, BlockReorg} {
		if !all.MatchesType(ty) {
			t.Errorf("empty filter must match %v", ty)
		}
	}
	only := BlockFilter{EventTypes: []BlockEventType{BlockSolid}}
	if !only.MatchesType(BlockSolid) || only.MatchesType(BlockNew) || only.MatchesType(BlockReorg) {
		t.Error("solid-only filter mismatch")
	}
}

func TestPendingTxFilterMatches(t *testing.T) {
	owner, contract, other := addr(0x11), addr(0x22), addr(0x33)
	ev := PendingTxEvent{
		ContractTypes:    []core.Transaction_Contract_ContractType{core.Transaction_Contract_TriggerSmartContract},
		TouchedAddresses: []tron.Address{owner, contract},
	}
	cases := []struct {
		name string
		f    PendingTxFilter
		want bool
	}{
		{"empty matches all", PendingTxFilter{}, true},
		{"type hit", PendingTxFilter{ContractTypes: []core.Transaction_Contract_ContractType{core.Transaction_Contract_TriggerSmartContract}}, true},
		{"type miss", PendingTxFilter{ContractTypes: []core.Transaction_Contract_ContractType{core.Transaction_Contract_TransferContract}}, false},
		{"type set hit", PendingTxFilter{ContractTypes: []core.Transaction_Contract_ContractType{core.Transaction_Contract_TransferContract, core.Transaction_Contract_TriggerSmartContract}}, true},
		{"addr owner", PendingTxFilter{Addresses: []tron.Address{owner}}, true},
		{"addr contract", PendingTxFilter{Addresses: []tron.Address{contract}}, true},
		{"addr miss", PendingTxFilter{Addresses: []tron.Address{other}}, false},
		{"both hit", PendingTxFilter{ContractTypes: []core.Transaction_Contract_ContractType{core.Transaction_Contract_TriggerSmartContract}, Addresses: []tron.Address{other, owner}}, true},
		{"type hit addr miss", PendingTxFilter{ContractTypes: []core.Transaction_Contract_ContractType{core.Transaction_Contract_TriggerSmartContract}, Addresses: []tron.Address{other}}, false},
		{"type miss addr hit", PendingTxFilter{ContractTypes: []core.Transaction_Contract_ContractType{core.Transaction_Contract_TransferContract}, Addresses: []tron.Address{owner}}, false},
	}
	for _, tc := range cases {
		if got := tc.f.Matches(ev); got != tc.want {
			t.Errorf("%s: Matches = %v, want %v", tc.name, got, tc.want)
		}
	}
	// No metadata: constrained filters must not match.
	empty := PendingTxEvent{}
	if (PendingTxFilter{}).Matches(empty) != true {
		t.Error("empty filter must match metadata-less event")
	}
	if (PendingTxFilter{ContractTypes: []core.Transaction_Contract_ContractType{core.Transaction_Contract_TransferContract}}).Matches(empty) {
		t.Error("type filter must not match metadata-less event")
	}
	if (PendingTxFilter{Addresses: []tron.Address{owner}}).Matches(empty) {
		t.Error("addr filter must not match metadata-less event")
	}
}

func TestLogFilterMatches(t *testing.T) {
	c1, c2 := addr(0x11), addr(0x22)
	t0, t1, t2, tOther := hash(0xA0), hash(0xA1), hash(0xA2), hash(0xFF)
	ev := ContractLogEvent{
		ContractAddress: c1,
		Topics:          [][32]byte{t0, t1, t2},
	}
	cases := []struct {
		name string
		f    LogFilter
		want bool
	}{
		{"empty matches all", LogFilter{}, true},
		{"addr hit", LogFilter{ContractAddresses: []tron.Address{c1}}, true},
		{"addr set hit", LogFilter{ContractAddresses: []tron.Address{c2, c1}}, true},
		{"addr miss", LogFilter{ContractAddresses: []tron.Address{c2}}, false},
		{"topic0 exact", LogFilter{Topics: [][]tron.Hash{{t0}}}, true},
		{"topic0 miss", LogFilter{Topics: [][]tron.Hash{{tOther}}}, false},
		{"topic0 OR hit second", LogFilter{Topics: [][]tron.Hash{{tOther, t0}}}, true},
		{"wildcard pos0, topic1 exact", LogFilter{Topics: [][]tron.Hash{nil, {t1}}}, true},
		{"empty-pos wildcard, topic1 miss", LogFilter{Topics: [][]tron.Hash{{}, {tOther}}}, false},
		{"AND across positions hit", LogFilter{Topics: [][]tron.Hash{{t0}, {t1}, {t2}}}, true},
		{"AND across positions one miss", LogFilter{Topics: [][]tron.Hash{{t0}, {tOther}, {t2}}}, false},
		{"trailing positions unconstrained", LogFilter{Topics: [][]tron.Hash{{t0}}}, true},
		{"addr+topics both hit", LogFilter{ContractAddresses: []tron.Address{c1}, Topics: [][]tron.Hash{{t0}, nil, {t2}}}, true},
		{"addr hit topics miss", LogFilter{ContractAddresses: []tron.Address{c1}, Topics: [][]tron.Hash{{tOther}}}, false},
		{"more filter positions than log topics", LogFilter{Topics: [][]tron.Hash{{t0}, {t1}, {t2}, {t0}}}, false},
		{"wildcard beyond log topics ok", LogFilter{Topics: [][]tron.Hash{{t0}, {t1}, {t2}, nil}}, true},
	}
	for _, tc := range cases {
		if got := tc.f.Matches(ev); got != tc.want {
			t.Errorf("%s: Matches = %v, want %v", tc.name, got, tc.want)
		}
	}
	// Log with no topics vs constrained filter.
	bare := ContractLogEvent{ContractAddress: c1}
	if (LogFilter{Topics: [][]tron.Hash{{t0}}}).Matches(bare) {
		t.Error("topic-less log must not match constrained topic filter")
	}
	if !(LogFilter{Topics: [][]tron.Hash{{}}}).Matches(bare) {
		t.Error("wildcard-only topic filter must match topic-less log")
	}
}
