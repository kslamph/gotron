package main

import (
	"crypto/sha256"
	"fmt"

	"github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/gotron"
	"github.com/kslamph/gotron/pkg/tron"
)

const (
	devAccountCount      = 10
	devAccountBalanceSUN = tron.SUN(10_000_000_000) // 10,000 TRX per account
)

// devAccount is one deterministic, publicly known development account,
// in the spirit of Foundry's anvil / Hardhat default accounts.
type devAccount struct {
	Index         int
	PrivateKeyHex string // 0x-prefixed; public by design, devnet only
	Address       tron.Address
}

// devAccounts derives the 10 deterministic dev accounts. Key i is
// SHA256("gotron-devnet-account-<i>"), rehashed in the vanishingly unlikely
// case it is not a valid secp256k1 scalar.
func devAccounts() []devAccount {
	out := make([]devAccount, 0, devAccountCount)
	for i := 0; i < devAccountCount; i++ {
		seed := sha256.Sum256([]byte(fmt.Sprintf("gotron-devnet-account-%d", i)))
		key, err := crypto.PrivateKeyFromBytes(seed[:])
		for err != nil {
			seed = sha256.Sum256(seed[:])
			key, err = crypto.PrivateKeyFromBytes(seed[:])
		}
		out = append(out, devAccount{
			Index:         i,
			PrivateKeyHex: "0x" + key.Hex(),
			Address:       key.Address(),
		})
	}
	return out
}

// applyDevPremine funds and unlocks the dev accounts when cfg is a devnet with no
// configured premine, returning the accounts for the startup banner. A
// YAML premine (or any explicit premine) always wins.
func applyDevPremine(cfg *gotron.Config) []devAccount {
	if cfg.Mode != gotron.ModeDevNet || len(cfg.Miner.Premine) > 0 {
		return nil
	}
	accounts := devAccounts()
	cfg.Miner.Premine = make(map[string]tron.SUN, len(accounts))
	for _, a := range accounts {
		cfg.Miner.Premine[a.Address.Base58()] = devAccountBalanceSUN
		cfg.Miner.UnlockedAccounts = append(cfg.Miner.UnlockedAccounts, a.Address.Base58())
	}
	return accounts
}

func tronToTRX(sun tron.SUN) int64 { return int64(sun) / 1_000_000 }
