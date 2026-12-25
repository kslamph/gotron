package trngrpc

// Read logic shared with the HTTP gateway. These return raw backend errors;
// each protocol edge maps them itself.

import (
	"bytes"
	"context"
	"errors"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

// ErrHistoricalBalance rejects a balance query for a non-head block. It is not
// a backend error kind: gRPC sends it as Unavailable.
var ErrHistoricalBalance = errors.New("historical account balance at non-head block is not available")

// AccountBalance serves the HEAD balance only (P1-5): a nil block identifier
// means head; an identifier naming the head block (number, and hash when
// supplied) also succeeds and is answered with the head's identifier. A hash
// that does not match the block at the given number is ErrInvalidArgument
// (java-tron rejects number/hash mismatches); any other non-head number is
// ErrHistoricalBalance rather than labelling today's balance with a
// historical block. A missing head or account is not an error.
func AccountBalance(ctx context.Context, b backend.Backend, req *core.AccountBalanceRequest) (*core.AccountBalanceResponse, error) {
	addr, err := parseAddress(req.GetAccountIdentifier().GetAddress())
	if err != nil {
		return nil, err
	}
	head, err := b.NowBlock(ctx, false)
	if errors.Is(err, backend.ErrNotFound) {
		return &core.AccountBalanceResponse{BlockIdentifier: req.GetBlockIdentifier()}, nil
	} else if err != nil {
		return nil, err
	}
	headNum := blockNumOf(head)
	headID, err := tronjson.BlockID(head.GetBlockHeader())
	if err != nil {
		return nil, err
	}
	headIdent := &core.BlockBalanceTrace_BlockIdentifier{Hash: headID.Bytes(), Number: headNum}
	if bi := req.GetBlockIdentifier(); bi != nil {
		if err := checkBalanceBlock(ctx, b, bi, headNum, headID); err != nil {
			return nil, err
		}
	}
	acct, err := b.GetAccount(ctx, addr, false)
	if errors.Is(err, backend.ErrNotFound) {
		return &core.AccountBalanceResponse{BlockIdentifier: headIdent}, nil
	} else if err != nil {
		return nil, err
	}
	return &core.AccountBalanceResponse{Balance: acct.GetBalance(), BlockIdentifier: headIdent}, nil
}

// checkBalanceBlock validates a request block identifier against the head;
// nil means the head balance may be served.
func checkBalanceBlock(ctx context.Context, b backend.Backend, bi *core.BlockBalanceTrace_BlockIdentifier, headNum int64, headID tron.BlockID) error {
	hash, num := bi.GetHash(), bi.GetNumber()
	// Hash-only identifier (number unset): resolve by hash.
	if len(hash) > 0 && num == 0 && headNum != 0 {
		id, err := parseBlockID(hash)
		if err != nil {
			return err
		}
		blk, err := b.BlockByID(ctx, id)
		if err != nil {
			if errors.Is(err, backend.ErrNotFound) {
				return backend.Errorf(backend.ErrInvalidArgument, "block hash does not match head block")
			}
			return err
		}
		if blockNumOf(blk) != headNum {
			return ErrHistoricalBalance
		}
		return nil
	}
	if num != headNum {
		// A supplied hash must match the block at that number (java-tron:
		// "number and hash do not match"), when that block is readable.
		if len(hash) > 0 && num >= 0 {
			if blk, berr := b.BlockByNum(ctx, num, false); berr == nil {
				if bid, derr := tronjson.BlockID(blk.GetBlockHeader()); derr == nil && !bytes.Equal(hash, bid[:]) {
					return backend.Errorf(backend.ErrInvalidArgument, "number and hash do not match")
				}
			}
		}
		return ErrHistoricalBalance
	}
	if len(hash) > 0 && !bytes.Equal(hash, headID[:]) {
		return backend.Errorf(backend.ErrInvalidArgument, "number and hash do not match")
	}
	return nil
}

// AssetIssuesByOwner lists the assets issued by owner.
func AssetIssuesByOwner(ctx context.Context, b backend.Backend, solid bool, owner tron.Address) (*api.AssetIssueList, error) {
	return filterAssetIssues(ctx, b, solid, func(a *core.AssetIssueContract) bool {
		return bytes.Equal(a.GetOwnerAddress(), owner.Bytes())
	})
}

// AssetIssuesByName lists the assets with exactly this name.
func AssetIssuesByName(ctx context.Context, b backend.Backend, solid bool, name []byte) (*api.AssetIssueList, error) {
	return filterAssetIssues(ctx, b, solid, func(a *core.AssetIssueContract) bool {
		return bytes.Equal(a.GetName(), name)
	})
}

func filterAssetIssues(ctx context.Context, b backend.Backend, solid bool, keep func(*core.AssetIssueContract) bool) (*api.AssetIssueList, error) {
	list, err := b.ListAssetIssues(ctx, solid)
	if err != nil {
		return nil, err
	}
	out := &api.AssetIssueList{}
	for _, a := range list {
		if keep(a) {
			out.AssetIssue = append(out.AssetIssue, a)
		}
	}
	return out, nil
}

// MemoFeePrices is the getMemoFee answer; empty when the chain parameters do
// not carry the fee.
func MemoFeePrices(ctx context.Context, b backend.Backend) (*api.PricesResponseMessage, error) {
	v, err := backend.HeadPrices(ctx, b, memoKeys...)
	if err != nil {
		return nil, err
	}
	return &api.PricesResponseMessage{Prices: v}, nil
}
