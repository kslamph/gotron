// Package tvm is a TRON-compatible virtual machine that follows java-tron's
// actuator/src/main/java/org/tron/core/vm with all current mainnet proposals on.
//
// It is a self-contained interpreter rather than a wrapper around
// go-ethereum/core/vm: the opcode table, energy schedule, call/create rules,
// failure accounting and state contract all differ, and geth's jump table is
// unexported. Only leaf libraries (uint256, go-ethereum crypto) are imported.
package tvm
