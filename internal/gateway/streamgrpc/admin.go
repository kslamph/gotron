package streamgrpc

import (
	"context"
	"errors"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/tronjson"
	v1 "github.com/kslamph/gotron/pb/gotron/v1"
	"github.com/kslamph/gotron/pkg/tron"
)

// AdminServiceServer serves pb/gotron/v1.AdminService over a Backend.
type AdminServiceServer struct {
	v1.UnimplementedAdminServiceServer
	b backend.Backend
}

// NewAdminServiceServer creates an AdminServiceServer over b.
func NewAdminServiceServer(b backend.Backend) *AdminServiceServer {
	return &AdminServiceServer{b: b}
}

// admin returns the backend's admin controls, or a PermissionDenied
// (ErrAdminDisabled) error when admin is disabled.
func (s *AdminServiceServer) admin() (backend.AdminBackend, error) {
	adm, ok := s.b.Admin()
	if !ok || adm == nil {
		return nil, backend.GRPCError(backend.ErrAdminDisabled)
	}
	return adm, nil
}

func (s *AdminServiceServer) Snapshot(ctx context.Context, req *v1.SnapshotRequest) (*v1.SnapshotResponse, error) {
	adm, err := s.admin()
	if err != nil {
		return nil, err
	}
	id, err := adm.Snapshot(ctx)
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	return &v1.SnapshotResponse{SnapshotId: id}, nil
}

func (s *AdminServiceServer) Revert(ctx context.Context, req *v1.RevertRequest) (*v1.RevertResponse, error) {
	adm, err := s.admin()
	if err != nil {
		return nil, err
	}
	if err := adm.Revert(ctx, req.GetSnapshotId()); err != nil {
		return nil, backend.GRPCError(err)
	}
	return &v1.RevertResponse{Success: true}, nil
}

func (s *AdminServiceServer) Mine(ctx context.Context, req *v1.MineRequest) (*v1.MineResponse, error) {
	adm, err := s.admin()
	if err != nil {
		return nil, err
	}
	blk, err := adm.Mine(ctx, req.GetBlocks(), req.GetTimestampDeltaMs())
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	if blk == nil || blk.GetBlockHeader() == nil {
		return nil, backend.GRPCError(errors.New("mine returned no block"))
	}
	id, err := tronjson.BlockID(blk.GetBlockHeader())
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	return &v1.MineResponse{
		BlocksMined: req.GetBlocks(),
		Height:      blk.GetBlockHeader().GetRawData().GetNumber(),
		BlockId:     id.Bytes(),
	}, nil
}

func (s *AdminServiceServer) SetAccountBalance(ctx context.Context, req *v1.SetBalanceRequest) (*v1.SetBalanceResponse, error) {
	adm, err := s.admin()
	if err != nil {
		return nil, err
	}
	addr, err := tron.AddressFromBytes(req.GetAddress())
	if err != nil {
		return nil, backend.GRPCError(backend.Errorf(backend.ErrInvalidArgument, "address: %v", err))
	}
	if err := adm.SetAccountBalance(ctx, addr, tron.SUN(req.GetBalanceSun())); err != nil {
		return nil, backend.GRPCError(err)
	}
	return &v1.SetBalanceResponse{Address: req.GetAddress(), BalanceSun: req.GetBalanceSun()}, nil
}

func (s *AdminServiceServer) IncreaseTime(ctx context.Context, req *v1.IncreaseTimeRequest) (*v1.IncreaseTimeResponse, error) {
	adm, err := s.admin()
	if err != nil {
		return nil, err
	}
	off, err := adm.IncreaseTime(ctx, req.GetTimestampDeltaMs())
	if err != nil {
		return nil, backend.GRPCError(err)
	}
	return &v1.IncreaseTimeResponse{TimestampMs: off}, nil
}

func (s *AdminServiceServer) SetChainParameter(ctx context.Context, req *v1.SetChainParameterRequest) (*v1.SetChainParameterResponse, error) {
	adm, err := s.admin()
	if err != nil {
		return nil, err
	}
	if err := adm.SetChainParameter(ctx, req.GetKey(), req.GetValue()); err != nil {
		return nil, backend.GRPCError(err)
	}
	return &v1.SetChainParameterResponse{Key: req.GetKey(), Value: req.GetValue()}, nil
}
