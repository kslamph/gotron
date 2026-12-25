package backend

import (
	"context"
	"fmt"

	"github.com/kslamph/gotron/pb/core"
)

// PriceKind selects the resource whose unit price is read.
type PriceKind int

const (
	EnergyPrice PriceKind = iota
	BandwidthPrice
)

// ParamKeys are the chain parameters that may carry the price, in the order
// they are tried.
func (k PriceKind) ParamKeys() []string {
	if k == EnergyPrice {
		return []string{"getEnergyFee", "energyFee"}
	}
	return []string{"getBandwidthFee", "bandwidthFee", "getTransactionFee"}
}

// HeadPrices is the price string of the head chain parameters, see
// FormatPrices.
func HeadPrices(ctx context.Context, r interface {
	ChainParameters(context.Context) ([]*core.ChainParameters_ChainParameter, error)
	NowBlock(context.Context, bool) (*core.Block, error)
}, keys ...string) (string, error) {
	params, err := r.ChainParameters(ctx)
	if err != nil {
		return "", err
	}
	return FormatPrices(params, keys, func() (*core.Block, error) { return r.NowBlock(ctx, false) })
}

// FormatPrices renders "<head timestamp>:<value>" for the first of keys
// present in params, or "" when none is. head is read only when one is.
func FormatPrices(params []*core.ChainParameters_ChainParameter, keys []string, head func() (*core.Block, error)) (string, error) {
	for _, key := range keys {
		for _, p := range params {
			if p.GetKey() != key {
				continue
			}
			b, err := head()
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("%d:%d", b.GetBlockHeader().GetRawData().GetTimestamp(), p.GetValue()), nil
		}
	}
	return "", nil
}
