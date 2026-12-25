package tron

import (
	"math"
	"strings"
	"testing"
)

// Vectors cross-checked against java-tron ECKeyTest / python hashlib
// Base58Check: 412e988a... is the address in ECKeyTest for the
// "1234567890..." private key; TMVQG... is private key 1.
const (
	ecKeyTestHex    = "412e988a386a799f506693793c6a5af6b54dfaabfb"
	ecKeyTestBase58 = "TEDapYSVvAZ3aYH7w8N9tMEEFKaNKUD5Bp"
	priv1Hex        = "417e5f4552091a69125d5dfcb7b8c2659029395bdf"
	priv1Base58     = "TMVQGm1qAQYVdetCeGRRkTWYYrLXuHK2HC"
	blackholeHex    = "410000000000000000000000000000000000000000"
	blackholeBase58 = "T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb"
)

func TestAddressBase58Vectors(t *testing.T) {
	for _, tc := range []struct{ hexv, b58 string }{
		{ecKeyTestHex, ecKeyTestBase58},
		{priv1Hex, priv1Base58},
		{blackholeHex, blackholeBase58},
	} {
		a := MustParseHex(tc.hexv)
		if got := a.Base58(); got != tc.b58 {
			t.Errorf("Base58(%s) = %s, want %s", tc.hexv, got, tc.b58)
		}
		b, err := ParseBase58(tc.b58)
		if err != nil || b != a {
			t.Errorf("ParseBase58(%s) = %v, %v; want %v", tc.b58, b, err, a)
		}
		if a.Hex() != tc.hexv {
			t.Errorf("Hex() = %s, want %s", a.Hex(), tc.hexv)
		}
	}
}

func TestAddressHexForms(t *testing.T) {
	evmHex := "0x7e5f4552091a69125d5dfcb7b8c2659029395bdf"
	a, err := ParseHex(evmHex)
	if err != nil {
		t.Fatal(err)
	}
	if a.Hex() != priv1Hex {
		t.Errorf("ParseHex(evm).Hex() = %s want %s", a.Hex(), priv1Hex)
	}
	if a.EVM().Hex() != evmHex {
		t.Errorf("EVM().Hex() = %s want %s", a.EVM().Hex(), evmHex)
	}
	if FromEVM(a.EVM()) != a {
		t.Errorf("FromEVM(EVM()) round-trip failed")
	}
	if a.EVM().ToTron() != a {
		t.Errorf("EVM().ToTron() round-trip failed")
	}
	// bare 40-char and 0x+42 forms.
	if b, err := ParseHex("7e5f4552091a69125d5dfcb7b8c2659029395bdf"); err != nil || b != a {
		t.Errorf("bare40: %v %v", b, err)
	}
	if b, err := ParseHex("0x" + priv1Hex); err != nil || b != a {
		t.Errorf("0x42: %v %v", b, err)
	}
	// Wrong prefix rejected.
	if _, err := ParseHex("427e5f4552091a69125d5dfcb7b8c2659029395bdf"); err == nil {
		t.Errorf("42-hex with 0x42 prefix accepted")
	}
	if _, err := ParseHex("41zz"); err == nil {
		t.Errorf("short/garbage hex accepted")
	}
	// Bytes is a copy.
	bs := a.Bytes()
	bs[1] = 0xff
	if a[1] == 0xff {
		t.Errorf("Bytes() aliases address")
	}
}

func TestAddressBase58Errors(t *testing.T) {
	for _, s := range []string{
		"",                                     // empty
		"TMVQGm1qAQYVdetCeGRRkTWYYrLXuHK2H0",   // invalid char 0
		"TMVQGm1qAQYVdetCeGRRkTWYYrLXuHK2HCx",  // too long/checksum
		priv1Base58[:len(priv1Base58)-1] + "D", // bad checksum
		"T111111111111111111111111111111",      // bad checksum/length
		strings.Repeat("1", 100),               // over length cap
	} {
		if _, err := ParseBase58(s); err == nil {
			t.Errorf("ParseBase58(%q) unexpectedly succeeded", s)
		}
	}
	if !MustParseHex(blackholeHex).IsValidPrefix() {
		t.Errorf("blackhole prefix invalid")
	}
	var zero Address
	if !zero.IsZero() || zero.IsValidPrefix() {
		t.Errorf("zero address: IsZero/IsValidPrefix wrong")
	}
	if _, err := AddressFromBytes([]byte{0x41, 1}); err == nil {
		t.Errorf("short AddressFromBytes accepted")
	}
}

func TestAddressComparableMapKey(t *testing.T) {
	a := MustParseHex(priv1Hex)
	m := map[Address]int{a: 1}
	if m[MustParseBase58(priv1Base58)] != 1 {
		t.Errorf("Address not usable as map key across parse forms")
	}
}

func TestHashAndBlockID(t *testing.T) {
	h := MustParseHashHex("0xab" + strings.Repeat("00", 30) + "cd")
	if h.IsZero() {
		t.Errorf("non-zero hash IsZero")
	}
	if got := h.Hex(); len(got) != 64 {
		t.Errorf("Hex len %d", len(got))
	}
	var sha [32]byte
	copy(sha[:], h[:])
	id := NewBlockID(0x0102030405060708, sha)
	if id.Height() != 0x0102030405060708 {
		t.Errorf("Height = %x", id.Height())
	}
	if id.Hex()[:16] != "0102030405060708" {
		t.Errorf("BlockID hex prefix = %s", id.Hex()[:16])
	}
	if id.Hex()[16:] != h.Hex()[16:] {
		t.Errorf("BlockID tail altered: %s vs %s", id.Hex()[16:], h.Hex()[16:])
	}
	// Zero-height keeps a zeroed first word only where height is zero.
	if got := NewBlockID(0, sha).Height(); got != 0 {
		t.Errorf("zero height = %d", got)
	}
	if _, err := ParseHashHex("abcd"); err == nil {
		t.Errorf("short hash accepted")
	}
	if _, err := ParseTxIDHex(h.Hex()); err != nil {
		t.Errorf("TxID parse: %v", err)
	}
	if ParseBlockIDHexMust(t, id.Hex()) != id {
		t.Errorf("BlockID round-trip failed")
	}
	var zeroTx TxID
	if !zeroTx.IsZero() {
		t.Errorf("zero TxID")
	}
}

// Vector from java-tron ECKeyCompatibilityTest: height 123456 (0x1e240),
// SHA256(header raw) with first 8 bytes overwritten by the height.
func TestBlockIDJavaTronVector(t *testing.T) {
	const (
		rawHashHex = "7f472a361c8195bbbf282e968d494739b6bba6f6f6971c0af5f9185d9a2ac801"
		blockIDHex = "000000000001e240bf282e968d494739b6bba6f6f6971c0af5f9185d9a2ac801"
	)
	raw := MustParseHashHex(rawHashHex)
	id := NewBlockID(123456, [32]byte(raw))
	if id.Hex() != blockIDHex {
		t.Errorf("BlockID = %s want %s", id.Hex(), blockIDHex)
	}
	if id.Height() != 123456 {
		t.Errorf("Height = %d", id.Height())
	}
}

func ParseBlockIDHexMust(t *testing.T, s string) BlockID {
	t.Helper()
	b, err := ParseBlockIDHex(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestSUNParse(t *testing.T) {
	cases := []struct {
		in   string
		want SUN
	}{
		{"0", 0}, {"1", 1_000_000}, {"1.5", 1_500_000},
		{"0.000001", 1}, {"-0.000001", -1}, {"-2.25", -2_250_000},
		{".5", 500_000}, {"+3", 3_000_000}, {"0001.500000", 1_500_000},
		{"9223372036854.775807", SUN(math.MaxInt64)},
		{"-9223372036854.775808", SUN(math.MinInt64)},
	}
	for _, tc := range cases {
		got, err := ParseTRXDecimal(tc.in)
		if err != nil || got != tc.want {
			t.Errorf("ParseTRXDecimal(%q) = %v, %v; want %v", tc.in, got, err, tc.want)
		}
	}
	bad := []string{"", "-", ".", "1.", "1.0000001", "1,000", "1e3", "abc",
		"9223372036854.775808", "-9223372036854.775809", "99999999999999999999", "1.2.3", " 1"}
	for _, s := range bad {
		if _, err := ParseTRXDecimal(s); err == nil {
			t.Errorf("ParseTRXDecimal(%q) unexpectedly succeeded", s)
		}
	}
}

func TestSUNStringAndArithmetic(t *testing.T) {
	cases := map[SUN]string{
		0: "0", 1: "0.000001", 1_000_000: "1", 1_500_000: "1.5",
		-1: "-0.000001", -2_250_000: "-2.25",
		SUN(math.MaxInt64): "9223372036854.775807",
		SUN(math.MinInt64): "-9223372036854.775808",
	}
	for in, want := range cases {
		if got := in.String(); got != want {
			t.Errorf("SUN(%d).String() = %s want %s", int64(in), got, want)
		}
		rt, err := ParseTRXDecimal(want)
		if err != nil || rt != in {
			t.Errorf("round-trip %s: %v %v", want, rt, err)
		}
	}
	if TRX(2) != 2_000_000 {
		t.Errorf("TRX(2)")
	}
	if v, ok := SUN(math.MaxInt64).Add(1); ok || v != 0 {
		t.Errorf("Add overflow: %v %v", v, ok)
	}
	if v, ok := SUN(math.MinInt64).Sub(1); ok || v != 0 {
		t.Errorf("Sub overflow: %v %v", v, ok)
	}
	if v, ok := SUN(1_000_000).Sub(2_000_000); !ok || v != -1_000_000 {
		t.Errorf("Sub: %v %v", v, ok)
	}
	if _, ok := SUN(math.MaxInt64).MulInt64(2); ok {
		t.Errorf("MulInt64 overflow accepted")
	}
	if _, ok := SUN(math.MinInt64).MulInt64(-1); ok {
		t.Errorf("MulInt64 MinInt64*-1 accepted")
	}
	if v, ok := SUN(-3).MulInt64(-4); !ok || v != 12 {
		t.Errorf("MulInt64: %v %v", v, ok)
	}
	if _, ok := SUN(3037000500).MulInt64(3037000500); ok {
		t.Errorf("MulInt64 big overflow accepted")
	}
}
