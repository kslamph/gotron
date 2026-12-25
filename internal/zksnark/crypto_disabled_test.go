package zksnark

import (
	"errors"
	"testing"
)

// No FFI backend is linked: DefaultVerifier is disabled
// and Init reports ErrZkSnarkDisabled.
func TestDefaultBuildDisabled(t *testing.T) {
	if FFIEnabled {
		t.Fatal("FFIEnabled must be false: shielded TRC-20 is not supported")
	}
	v := DefaultVerifier()
	if v.Enabled() {
		t.Fatal("DefaultVerifier must be disabled: shielded TRC-20 is not supported")
	}
	if err := v.Init("", ""); !errors.Is(err, ErrZkSnarkDisabled) {
		t.Errorf("Init error = %v, want ErrZkSnarkDisabled", err)
	}
	if out, ok := v.VerifyMintProof(buildMintInput(1, 0)); ok || !isZeroWord(out) {
		t.Errorf("disabled mint: ok=%v out=%x, want false+zero", ok, out)
	}
}
