package zksnark

// FFIEnabled reports whether a native cryptographic backend is linked into
// this binary. It is always false in this release.
const FFIEnabled = false

// DefaultVerifier returns a disabled verifier: shielded TRC-20 is not
// supported in this release, so every
// precompile call fails (ok=false) and Init returns ErrZkSnarkDisabled.
// Callers that need insertLeaves / parsing behaviour without crypto can
// construct NewVerifier with a custom Crypto implementation.
func DefaultVerifier() *Verifier {
	return &Verifier{}
}

// Init is a no-op that always fails with ErrZkSnarkDisabled.
func (v *Verifier) Init(spendParams, outputParams string) error {
	return ErrZkSnarkDisabled
}
