package engine

// Test controls. Impersonation, the automine switch and a pending timestamp
// live only in memory: a restart returns to the configuration. Revert drops a
// pending timestamp and keeps the other two, as they are node settings and
// not chain state. State changes are committed like the other admin calls.

import (
	"context"
	"errors"
	"math"
	"slices"

	"github.com/kslamph/gotron/internal/actuator"
	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/devchain"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
)

const (
	// defaultSendGas is the energy limit of a SendTransaction without one.
	defaultSendGas = actuator.DefaultSimulateEnergyLimit
	// sendLifetimeMs keeps a held transaction alive across time jumps of
	// less than a day (java-tron's longest lifetime is 24h).
	sendLifetimeMs = 86_400_000 - 60_000
)

func badChainArg(err error) error {
	if errors.Is(err, devchain.ErrInvalidConfig) {
		return backend.Errorf(backend.ErrInvalidArgument, "%v", err)
	}
	return err
}

func requireAddress(addr tron.Address) error {
	if addr.IsZero() {
		return backend.Errorf(backend.ErrInvalidArgument, "address required")
	}
	return nil
}

// SetNextBlockTimestamp fixes the next block's timestamp in ms.
func (d *DevBackend) SetNextBlockTimestamp(ctx context.Context, timestampMs int64) error {
	return d.locked(ctx, func() error { return badChainArg(d.chain.SetNextBlockTimestamp(timestampMs)) })
}

// SetAutomine switches automine. Turning it on, or turning it off while on,
// also ends interval mining, as in anvil; turning it off while it is already
// off changes nothing.
func (d *DevBackend) SetAutomine(ctx context.Context, enabled bool) error {
	return d.locked(ctx, func() error {
		if enabled || d.chain.MiningStrategy() == devchain.StrategyAutomine {
			d.intervalOff = true
		}
		return d.chain.SetAutomine(enabled)
	})
}

// Automine reports whether transactions are mined on admission.
func (d *DevBackend) Automine(ctx context.Context) (bool, error) {
	if err := d.alive(ctx); err != nil {
		return false, err
	}
	return d.chain.MiningStrategy() == devchain.StrategyAutomine, nil
}

// SetCode replaces an account's runtime code.
func (d *DevBackend) SetCode(ctx context.Context, addr tron.Address, code []byte) error {
	if err := requireAddress(addr); err != nil {
		return err
	}
	return d.locked(ctx, func() error { return d.chain.SetCode(addr, code) })
}

// SetStorageAt writes one storage word. On an account without code the word
// is kept, and reads back once the account has code.
func (d *DevBackend) SetStorageAt(ctx context.Context, addr tron.Address, slot, value tron.Hash) error {
	if err := requireAddress(addr); err != nil {
		return err
	}
	return d.locked(ctx, func() error { return d.chain.SetStorageAt(addr, slot, value) })
}

// SetReward sets the reward WithdrawBalance pays.
func (d *DevBackend) SetReward(ctx context.Context, addr tron.Address, amount tron.SUN) error {
	if err := requireAddress(addr); err != nil {
		return err
	}
	return d.locked(ctx, func() error { return badChainArg(d.chain.SetReward(addr, amount)) })
}

// Impersonate allows SendTransaction from addr.
func (d *DevBackend) Impersonate(ctx context.Context, addr tron.Address) error {
	if err := requireAddress(addr); err != nil {
		return err
	}
	return d.locked(ctx, func() error {
		d.impersonated[addr] = true
		return nil
	})
}

// StopImpersonating undoes Impersonate. Transactions already pending stay.
func (d *DevBackend) StopImpersonating(ctx context.Context, addr tron.Address) error {
	return d.locked(ctx, func() error {
		delete(d.impersonated, addr)
		return nil
	})
}

// UnlockedAccounts lists DevConfig.UnlockedAccounts.
func (d *DevBackend) UnlockedAccounts(ctx context.Context) ([]tron.Address, error) {
	if err := d.alive(ctx); err != nil {
		return nil, err
	}
	return slices.Clone(d.unlocked), nil
}

// sendContract maps a request to its TRON contract: no To deploys, data or a
// contract recipient triggers, anything else transfers. Call with d.mu held.
func (d *DevBackend) sendContract(req backend.SendTxRequest) (core.Transaction_Contract_ContractType, proto.Message, bool) {
	owner := req.From.Bytes()
	switch {
	case req.To == nil:
		return core.Transaction_Contract_CreateSmartContract, &core.CreateSmartContract{
			OwnerAddress: owner,
			NewContract: &core.SmartContract{
				OriginAddress: owner, Bytecode: req.Data, CallValue: int64(req.Value),
				ConsumeUserResourcePercent: 100, OriginEnergyLimit: defaultSendGas,
			},
		}, true
	case len(req.Data) > 0 || d.db.IsContract(stateAddr(*req.To)):
		return core.Transaction_Contract_TriggerSmartContract, &core.TriggerSmartContract{
			OwnerAddress: owner, ContractAddress: req.To.Bytes(),
			CallValue: int64(req.Value), Data: req.Data,
		}, true
	}
	return core.Transaction_Contract_TransferContract, &core.TransferContract{
		OwnerAddress: owner, ToAddress: req.To.Bytes(), Amount: int64(req.Value),
	}, false
}

// sendFeeLimit is gas at the energy price, capped at the chain's maximum.
func (d *DevBackend) sendFeeLimit(gas int64) int64 {
	if gas == 0 {
		gas = defaultSendGas
	}
	limit := d.param(15_000_000_000, "MAX_FEE_LIMIT", "maxFeeLimit", "getMaxFeeLimit")
	price := d.energyFee()
	if gas > math.MaxInt64/price {
		return limit
	}
	return min(gas*price, limit)
}

// SendTransaction builds a transaction from an unlocked or impersonated
// account and admits it without a signature. This is the only path that
// skips signature verification, and it takes a request, never a transaction.
func (d *DevBackend) SendTransaction(ctx context.Context, req backend.SendTxRequest) (tron.TxID, error) {
	var none, id tron.TxID
	if d.adminOff {
		return none, backend.ErrAdminDisabled
	}
	if err := requireAddress(req.From); err != nil {
		return none, err
	}
	if req.Value < 0 || req.Gas < 0 {
		return none, backend.Errorf(backend.ErrInvalidArgument, "negative value or gas")
	}
	err := d.locked(ctx, func() error {
		if !d.impersonated[req.From] && !slices.Contains(d.unlocked, req.From) {
			return backend.Errorf(backend.ErrRejected,
				"account %s is neither unlocked nor impersonated; sign the transaction and use eth_sendRawTransaction", req.From.EVM().Hex())
		}
		kind, msg, usesEnergy := d.sendContract(req)
		// A failed fork fetch must not choose the contract type.
		if err := d.db.Error(); err != nil {
			return err
		}
		opts, err := d.buildOpts(backend.BuildTxOpts{})
		if err != nil {
			return err
		}
		if usesEnergy {
			opts.FeeLimit = d.sendFeeLimit(req.Gas)
		}
		opts.ExpirationMs = opts.TimestampMs + sendLifetimeMs
		var tx *core.Transaction
		// Identical requests in one millisecond still need distinct IDs.
		for {
			if tx, id, err = backend.BuildTransaction(kind, msg, opts); err != nil {
				return err
			}
			if !d.chain.Known(id) {
				break
			}
			opts.ExpirationMs++
		}
		result, err := d.submit(ctx, id, tx, proto.Size(tx)+actuator.LocalSignatureSize, d.chain.BroadcastLocal)
		if err != nil {
			return err
		}
		return result.Err()
	})
	if err != nil {
		return none, err
	}
	return id, nil
}
