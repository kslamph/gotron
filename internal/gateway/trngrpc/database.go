package trngrpc

import (
	"context"

	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
)

// GetBlockReference answers the TAPOS reference for the current head:
// the block number and hash[8:16], as java-tron Database.GetBlockReference
// does. NotFound (no head) yields an empty BlockReference.
func (s *DatabaseServer) GetBlockReference(ctx context.Context, req *api.EmptyMessage) (*api.BlockReference, error) {
	blk, err := s.b.NowBlock(ctx, false)
	if err != nil {
		return readErr(err, &api.BlockReference{})
	}
	ref := &api.BlockReference{BlockNum: blockNumOf(blk)}
	if id, err := tronjson.BlockID(blk.GetBlockHeader()); err == nil {
		b := id.Bytes()
		ref.BlockHash = b[8:16]
	}
	return ref, nil
}

// GetNowBlock serves the head block (solid=false).
func (s *DatabaseServer) GetNowBlock(ctx context.Context, req *api.EmptyMessage) (*core.Block, error) {
	return fetchNowBlock(ctx, s.b, false)
}

// GetBlockByNum serves a block by height (solid=false). GetDynamicProperties
// is left to the embedded UnimplementedDatabaseServer.
func (s *DatabaseServer) GetBlockByNum(ctx context.Context, req *api.NumberMessage) (*core.Block, error) {
	return fetchBlockByNum(ctx, s.b, false, req)
}
