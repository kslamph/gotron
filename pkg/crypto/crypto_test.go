package crypto

import (
	"context"
	"encoding/hex"
	"errors"
	"math/big"
	"strings"
	"testing"

	"github.com/kslamph/gotron/pkg/tron"
)

// Vectors from java-tron ECKeyTest: the "1234567890"×6+"1234" constant
// private key, its uncompressed public key and its 20-byte address hash.
const (
	ecKeyTestPrivHex = "1234567890123456789012345678901234567890123456789012345678901234"
	ecKeyTestPubHex  = "04e90c7d3640a1568839c31b70a893ab6714ef841" +
		"5b9de90cedfc1c8f353a6983e625529392df7fa514bdd65a2003f6619567d79bee89830e63e932dbd42362d34"
	ecKeyTestAddrHex = "412e988a386a799f506693793c6a5af6b54dfaabfb"
	ecKeyTestBase58  = "TEDapYSVvAZ3aYH7w8N9tMEEFKaNKUD5Bp"

	priv1Base58 = "TMVQGm1qAQYVdetCeGRRkTWYYrLXuHK2HC"
	// Uncompressed generator point G (private key 1).
	priv1PubHex = "0479be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798" +
		"483ada7726a3c4655da4fbfc0e1108a8fd17b448a68554199c47d08ffb10d4b8"
)

func TestHashVectors(t *testing.T) {
	if got := SHA256([]byte("abc")).Hex(); got != "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad" {
		t.Errorf("SHA256(abc) = %s", got)
	}
	if got := Keccak256([]byte{}).Hex(); got != "c5d2460186f7233c927e7db2dcc703c0e500b653ca82273b7bfad8045d85a470" {
		t.Errorf("Keccak256() = %s", got)
	}
	if got := Keccak256([]byte("abc")).Hex(); got != "4e03657aea45a94fc7d47ba826c8d667c0d1e6e33a64a036ec44f58fa12d6c45" {
		t.Errorf("Keccak256(abc) = %s", got)
	}
	// Variadic parts hash as their concatenation; double != single.
	if SHA256([]byte("a"), []byte("b"), []byte("c")) != SHA256([]byte("abc")) {
		t.Errorf("SHA256 variadic mismatch")
	}
	single := SHA256([]byte("abc"))
	if DoubleSHA256([]byte("abc")) != SHA256(single[:]) {
		t.Errorf("DoubleSHA256 mismatch")
	}
	if TxID([]byte("abc")) != SHA256([]byte("abc")) {
		t.Errorf("TxID mismatch")
	}
}

func TestJavaTronECKeyVector(t *testing.T) {
	k := MustParsePrivateKeyHex(ecKeyTestPrivHex)
	if got := k.PublicKey().Hex(); got != ecKeyTestPubHex {
		t.Errorf("pubkey = %s\nwant     %s", got, ecKeyTestPubHex)
	}
	if got := k.Address().Hex(); got != ecKeyTestAddrHex {
		t.Errorf("address hex = %s want %s", got, ecKeyTestAddrHex)
	}
	if got := k.Address().Base58(); got != ecKeyTestBase58 {
		t.Errorf("address base58 = %s want %s", got, ecKeyTestBase58)
	}
	if got := k.Hex(); got != ecKeyTestPrivHex {
		t.Errorf("priv hex roundtrip = %s", got)
	}
	k1 := MustParsePrivateKeyHex("0000000000000000000000000000000000000000000000000000000000000001")
	if got := k1.PublicKey().Hex(); got != priv1PubHex {
		t.Errorf("priv1 pubkey = %s", got)
	}
	if got := k1.Address().Base58(); got != priv1Base58 {
		t.Errorf("priv1 address = %s want %s", got, priv1Base58)
	}
}

func TestPrivateKeyValidation(t *testing.T) {
	for _, s := range []string{
		"", "abcd",
		strings.Repeat("00", 32), // zero
		"FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364141", // N
		strings.Repeat("zz", 32),
	} {
		if _, err := ParsePrivateKeyHex(s); err == nil {
			t.Errorf("ParsePrivateKeyHex(%q...) accepted", s[:min(8, len(s))])
		}
	}
	if _, err := PrivateKeyFromBytes(make([]byte, 31)); err == nil {
		t.Errorf("31-byte key accepted")
	}
	// N-1 accepted.
	if _, err := ParsePrivateKeyHex("FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364140"); err != nil {
		t.Errorf("N-1 rejected: %v", err)
	}
	// 0x prefix accepted.
	if _, err := ParsePrivateKeyHex("0x" + ecKeyTestPrivHex); err != nil {
		t.Errorf("0x key rejected: %v", err)
	}
}

func signRecover(t *testing.T, k *PrivateKey, hash tron.Hash) [65]byte {
	t.Helper()
	sig, err := Sign(hash, k)
	if err != nil {
		t.Fatal(err)
	}
	if sig[64] != 27 && sig[64] != 28 {
		t.Fatalf("V = %d, want 27/28", sig[64])
	}
	addr, err := RecoverAddress(hash, sig[:])
	if err != nil || addr != k.Address() {
		t.Fatalf("recover: %v %v want %s", addr, err, k.Address().Base58())
	}
	return sig
}

func TestSignRecoverForms(t *testing.T) {
	k := MustParsePrivateKeyHex(ecKeyTestPrivHex)
	hash := SHA256([]byte("gotron w1"))
	sig := signRecover(t, k, hash)

	// Deterministic (RFC 6979): same input, same signature.
	sig2, _ := Sign(hash, k)
	if sig != sig2 {
		t.Errorf("Sign not deterministic")
	}
	// Every java-tron-accepted V alias of this recId recovers identically:
	// on-wire {r, r+4}, header {27+r, 31+r} where r = sig V-27.
	rec := sig[64] - 27
	for _, v := range []byte{rec, rec + 4, 27 + rec, 31 + rec} {
		alt := sig
		alt[64] = v
		addr, err := RecoverAddress(hash, alt[:])
		if err != nil || addr != k.Address() {
			t.Errorf("V=%d: recover %v %v", v, addr, err)
		}
	}
	// Wrong hash recovers a different address (or fails), never the signer.
	other, err := RecoverAddress(SHA256([]byte("nope")), sig[:])
	if err == nil && other == k.Address() {
		t.Errorf("wrong-hash recovery matched signer")
	}
	// Verify against public key.
	if !Verify(hash, sig, k.PublicKey()) {
		t.Errorf("Verify rejected valid signature")
	}
	if Verify(SHA256([]byte("nope")), sig, k.PublicKey()) {
		t.Errorf("Verify accepted signature over wrong hash")
	}
}

func TestRecoverRejectsMalformed(t *testing.T) {
	k := MustParsePrivateKeyHex(ecKeyTestPrivHex)
	hash := SHA256([]byte("x"))
	sig := signRecover(t, k, hash)

	if _, err := RecoverAddress(hash, sig[:64]); err == nil {
		t.Errorf("64-byte sig accepted")
	}
	for _, v := range []byte{8, 26, 35, 255} {
		bad := sig
		bad[64] = v
		if _, err := RecoverAddress(hash, bad[:]); err == nil {
			t.Errorf("V=%d accepted", v)
		}
	}
	zeroR := sig
	for i := 0; i < 32; i++ {
		zeroR[i] = 0
	}
	if _, err := RecoverAddress(hash, zeroR[:]); err == nil {
		t.Errorf("R=0 accepted")
	}
	bigR := sig
	copy(bigR[0:32], curveOrder.Bytes()) // R == N
	if _, err := RecoverAddress(hash, bigR[:]); err == nil {
		t.Errorf("R=N accepted")
	}
	if _, err := Sign(hash, nil); err == nil {
		t.Errorf("Sign with nil key accepted")
	}
}

func TestRecoverHighSOption(t *testing.T) {
	k := MustParsePrivateKeyHex(ecKeyTestPrivHex)
	hash := SHA256([]byte("malleability"))
	sig := signRecover(t, k, hash)

	// Flip S -> N-S and recId parity, as in java-tron's high-S test.
	s := new(big.Int).SetBytes(sig[32:64])
	flipped := new(big.Int).Sub(curveOrder, s)
	hs := sig
	fb := flipped.Bytes()
	for i := 0; i < 32-len(fb); i++ {
		hs[32+i] = 0
	}
	copy(hs[32+(32-len(fb)):64], fb)
	hs[64] = 27 + ((sig[64] - 27) ^ 1)

	addr, err := RecoverAddress(hash, hs[:])
	if err != nil || addr != k.Address() {
		t.Fatalf("default recovery of high-S (java-tron parity): %v %v", addr, err)
	}
	if _, err := RecoverAddressWithOptions(hash, hs[:], RecoverOptions{RequireLowS: true}); !errors.Is(err, ErrHighS) {
		t.Errorf("RequireLowS: err = %v, want ErrHighS", err)
	}
	// Low-S signature passes RequireLowS.
	if _, err := RecoverAddressWithOptions(hash, sig[:], RecoverOptions{RequireLowS: true}); err != nil {
		t.Errorf("RequireLowS rejected low-S sig: %v", err)
	}
	// Sign itself always emits low-S.
	if new(big.Int).SetBytes(sig[32:64]).Cmp(halfOrder) > 0 {
		t.Errorf("Sign emitted high-S")
	}
}

func TestGeneratePrivateKey(t *testing.T) {
	seen := map[tron.Address]bool{}
	for i := 0; i < 20; i++ {
		k, err := GeneratePrivateKey()
		if err != nil {
			t.Fatal(err)
		}
		if seen[k.Address()] {
			t.Fatalf("duplicate generated address")
		}
		seen[k.Address()] = true
		signRecover(t, k, SHA256([]byte("gen")))
	}
}

func TestVerifyBatch(t *testing.T) {
	keys := make([]*PrivateKey, 4)
	for i := range keys {
		k, err := GeneratePrivateKey()
		if err != nil {
			t.Fatal(err)
		}
		keys[i] = k
	}
	var items []VerifyItem
	var want []bool
	for i := 0; i < 200; i++ {
		k := keys[i%len(keys)]
		h := SHA256([]byte{byte(i), byte(i >> 8)})
		sig, err := Sign(h, k)
		if err != nil {
			t.Fatal(err)
		}
		item := VerifyItem{Hash: h, Signature: sig, Signer: k.Address()}
		ok := true
		switch i % 4 {
		case 1: // wrong signer
			item.Signer = keys[(i+1)%len(keys)].Address()
			ok = false
		case 2: // tampered signature byte
			item.Signature[10] ^= 0xff
			ok = false
		case 3: // wrong hash
			item.Hash = SHA256([]byte("other"))
			ok = false
		}
		items = append(items, item)
		want = append(want, ok)
	}
	for _, workers := range []int{1, 4, 0, 999} {
		got, err := VerifyBatch(context.Background(), items, workers)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(want) {
			t.Fatalf("workers=%d len %d", workers, len(got))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("workers=%d idx %d: got %v want %v", workers, i, got[i], want[i])
			}
		}
	}
	if got, err := VerifyBatch(context.Background(), nil, 4); err != nil || len(got) != 0 {
		t.Errorf("empty batch: %v %v", got, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := VerifyBatch(ctx, items, 4); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled ctx err = %v", err)
	}
}

// Vectors from java-tron ECKeyCompatibilityTest (captured from the
// pre-removal ECKey implementation; private key 1).
func TestJavaTronCompatibilityVectors(t *testing.T) {
	const (
		txRawHex = "0a0212342208001122334455667740e0d4bdbbc82e5a67080112630a2d747970652e676f6f676c65" +
			"617069732e636f6d2f70726f746f636f6c2e5472616e73666572436f6e747261637412320a15417e" +
			"5f4552091a69125d5dfcb7b8c2659029395bdf1215412b5ad5c4795c026514f8317c7a215e218dcc" +
			"d6cf1887ad4b708080babbc82e900180ade204"
		txIDHex  = "23f3345d373b3243e28b0a345f1aa17291ec04ccfb5f5aea125935e062956bf4"
		txSigHex = "14bb59539502576029fc6edd124caa643471f283706333d58cf81c0007f0103a434cc17c3c7765d2" +
			"61004a0d72e0bf28299d077147978f59d28a24cedee2c77600" // on-wire V=0x00
	)
	raw, err := hex.DecodeString(txRawHex)
	if err != nil {
		t.Fatal(err)
	}
	if got := TxID(raw).Hex(); got != txIDHex {
		t.Fatalf("TxID(raw) = %s want %s", got, txIDHex)
	}
	txID := MustParseHashHexCompat(t, txIDHex)
	sigBytes, err := hex.DecodeString(txSigHex)
	if err != nil {
		t.Fatal(err)
	}
	want := tron.MustParseBase58(priv1Base58)
	addr, err := RecoverAddress(txID, sigBytes)
	if err != nil || addr != want {
		t.Fatalf("java-tron tx sig recovery: %v %v want %s", addr, err, priv1Base58)
	}
	// java-tron Rsv alias: same (R,S) with on-wire V=4 recovers identically.
	sigBytes[64] = 4
	addr, err = RecoverAddress(txID, sigBytes)
	if err != nil || addr != want {
		t.Fatalf("V=4 alias recovery: %v %v", addr, err)
	}
}

func MustParseHashHexCompat(t *testing.T, s string) tron.Hash {
	t.Helper()
	h, err := tron.ParseHashHex(s)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func TestPublicKeyAddressChecked(t *testing.T) {
	k := MustParsePrivateKeyHex(ecKeyTestPrivHex)
	pub := k.PublicKey()
	addr, err := pub.AddressChecked()
	if err != nil || addr != k.Address() {
		t.Errorf("AddressChecked: %v %v", addr, err)
	}
	var bad PublicKey
	if _, err := bad.AddressChecked(); err == nil {
		t.Errorf("zero pubkey accepted")
	}
	if pub.IsValid() != true {
		t.Errorf("valid pubkey IsValid false")
	}
	// AddressFromPubKeyBytes agrees.
	a2, err := AddressFromPubKeyBytes(pub.Bytes())
	if err != nil || a2 != addr {
		t.Errorf("AddressFromPubKeyBytes: %v %v", a2, err)
	}
}
