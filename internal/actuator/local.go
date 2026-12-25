package actuator

import "github.com/kslamph/gotron/pb/core"

// Local transactions are ones the node built itself for an unlocked or
// impersonated account: they carry no signature, and these entry points skip
// only the signature verification. Every other check applies, including that
// the signing permission exists. Never pass them a transaction received from
// a client.

// LocalSignatureSize is the protobuf size of one 65-byte signature. A local
// transaction is charged bandwidth and held to the size limit as if it
// carried one, so it costs what the signed transaction would.
const LocalSignatureSize = 67

// ValidateLocalTx is ValidateTx for a local transaction.
func (p *Processor) ValidateLocalTx(tx *core.Transaction) error {
	_, err := p.validateTx(tx, p.nowMs(), true)
	return err
}

// ProcessLocalAt is ProcessAt for a local transaction.
func (p *Processor) ProcessLocalAt(tx *core.Transaction, blockTsMs, blockNum int64) (*core.TransactionInfo, *core.Transaction_Result, error) {
	return p.processAt(tx, blockTsMs, blockNum, true)
}
