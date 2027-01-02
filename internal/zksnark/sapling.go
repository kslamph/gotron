package zksnark

import "github.com/kslamph/tron-zksnark/sapling"

// saplingCrypto adapts sapling.Verifier to the Crypto interface.
type saplingCrypto struct {
	v *sapling.Verifier
}

func (a saplingCrypto) CheckSpend(cv, anchor, nullifier, rk [32]byte, proof [192]byte, spendAuthSig [64]byte, signHash [32]byte) bool {
	return a.v.CheckSpend(cv, anchor, nullifier, rk, proof, spendAuthSig, signHash)
}

func (a saplingCrypto) CheckOutput(cv, cm, epk [32]byte, proof [192]byte) bool {
	return a.v.CheckOutput(cv, cm, epk, proof)
}

func (a saplingCrypto) FinalCheck(valueBalance int64, bindingSig [64]byte, signHash [32]byte, spendCvs, receiveCvs [][32]byte) bool {
	return a.v.CheckBinding(valueBalance, bindingSig, signHash, spendCvs, receiveCvs)
}

func (a saplingCrypto) MerkleHash(level int, left, right [32]byte) ([32]byte, bool) {
	return sapling.MerkleHash(level, left, right)
}

func (a saplingCrypto) TreeUncommitted(level int) ([32]byte, bool) {
	return sapling.EmptyRoot(level)
}

// defaultVerifier is the one shared verifier behind DefaultVerifier, so
// its empty-node ladder is computed once, not per TVM config.
var defaultVerifier = NewVerifier(saplingCrypto{v: sapling.DefaultVerifier()})

// DefaultVerifier returns the shared verifier backed by
// github.com/kslamph/tron-zksnark, safe for concurrent use.
func DefaultVerifier() *Verifier {
	return defaultVerifier
}
