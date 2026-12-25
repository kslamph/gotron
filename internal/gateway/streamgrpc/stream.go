package streamgrpc

import (
	"io"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pb/core"
	v1 "github.com/kslamph/gotron/pb/gotron/v1"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// StreamServiceServer serves pb/gotron/v1.StreamService over a Backend.
type StreamServiceServer struct {
	v1.UnimplementedStreamServiceServer
	b backend.Backend
	// blockBuffer is the subscription buffer for SubscribeBlocks;
	// <=0 lets the bus pick its default.
	blockBuffer int
}

// NewStreamServiceServer creates a StreamServiceServer over b.
func NewStreamServiceServer(b backend.Backend) *StreamServiceServer {
	return &StreamServiceServer{b: b}
}

// SubscribeBlocks streams block events matching req, replaying from
// req.StartBlock when set.
func (s *StreamServiceServer) SubscribeBlocks(req *v1.SubscribeBlocksRequest, stream grpc.ServerStreamingServer[v1.BlockStreamEvent]) error {
	var eventTypes []eventbus.BlockEventType
	for _, et := range req.GetEventTypes() {
		eventTypes = append(eventTypes, eventbus.BlockEventType(et))
	}
	filter := eventbus.BlockFilter{
		StartBlock:          req.GetStartBlock(),
		IncludeTransactions: req.GetIncludeTransactions(),
		EventTypes:          eventTypes,
		Backpressure:        eventbus.BackpressureDisconnectSlow,
		BufferSize:          s.blockBuffer,
	}
	sub, err := s.b.SubscribeBlocks(stream.Context(), filter)
	if err != nil {
		return streamErr(err)
	}
	defer sub.Close()
	// Flush headers now that the subscription is registered on the bus:
	// clients awaiting Header() can rely on no event published from here
	// on being missed (live-only subscriptions in particular).
	if err := stream.SendHeader(metadata.MD{}); err != nil {
		return streamErr(err)
	}
	for ev := range sub.C() {
		blockID := ev.BlockID
		if blockID.IsZero() && ev.Block != nil {
			if id, err := tronjson.BlockID(ev.Block.GetBlockHeader()); err == nil {
				blockID = id
			}
		}
		out := &v1.BlockStreamEvent{
			EventType:     v1.BlockEventType(ev.Type),
			Block:         ev.Block,
			Height:        ev.Height,
			BlockId:       blockID.Bytes(),
			RemovedBlocks: ev.RemovedBlocks,
		}
		if err := stream.Send(out); err != nil {
			return streamErr(err)
		}
	}
	return streamErr(sub.Err())
}

// SubscribePendingTransactions streams pending transactions matching req.
func (s *StreamServiceServer) SubscribePendingTransactions(req *v1.SubscribePendingTxsRequest, stream grpc.ServerStreamingServer[v1.PendingTxStreamEvent]) error {
	var addrs []tron.Address
	for _, raw := range req.GetAddresses() {
		addr, err := parseStreamAddress(raw)
		if err != nil {
			return backend.GRPCError(err)
		}
		addrs = append(addrs, addr)
	}
	filter := eventbus.PendingTxFilter{
		ContractTypes: req.GetContractTypes(),
		Addresses:     addrs,
		Backpressure:  eventbus.BackpressureDisconnectSlow,
	}
	sub, err := s.b.SubscribePendingTxs(stream.Context(), filter)
	if err != nil {
		return streamErr(err)
	}
	defer sub.Close()
	if err := stream.SendHeader(metadata.MD{}); err != nil {
		return streamErr(err)
	}
	for ev := range sub.C() {
		out := &v1.PendingTxStreamEvent{
			Transaction:  ev.Tx,
			TxId:         ev.TxID.Bytes(),
			ReceivedAtMs: ev.ReceivedAtMs,
		}
		if err := stream.Send(out); err != nil {
			return streamErr(err)
		}
	}
	return streamErr(sub.Err())
}

// SubscribeContractLogs streams contract logs matching req.
func (s *StreamServiceServer) SubscribeContractLogs(req *v1.SubscribeLogsRequest, stream grpc.ServerStreamingServer[v1.ContractLogStreamEvent]) error {
	var addrs []tron.Address
	for _, raw := range req.GetContractAddresses() {
		addr, err := parseStreamAddress(raw)
		if err != nil {
			return backend.GRPCError(err)
		}
		addrs = append(addrs, addr)
	}
	var topics [][]tron.Hash
	for i, tf := range req.GetTopics() {
		var pos []tron.Hash
		if tf != nil {
			for _, v := range tf.GetValues() {
				if len(v) != tron.HashLen {
					return backend.GRPCError(backend.Errorf(backend.ErrInvalidArgument, "topic %d value must be %d bytes, got %d", i, tron.HashLen, len(v)))
				}
				h, err := tron.HashFromBytes(v)
				if err != nil {
					return backend.GRPCError(backend.Errorf(backend.ErrInvalidArgument, "topic %d: %v", i, err))
				}
				pos = append(pos, h)
			}
		}
		topics = append(topics, pos)
	}
	filter := eventbus.LogFilter{
		StartBlock:        req.GetStartBlock(),
		ContractAddresses: addrs,
		Topics:            topics,
		Backpressure:      eventbus.BackpressureDisconnectSlow,
	}
	sub, err := s.b.SubscribeLogs(stream.Context(), filter)
	if err != nil {
		return streamErr(err)
	}
	defer sub.Close()
	if err := stream.SendHeader(metadata.MD{}); err != nil {
		return streamErr(err)
	}
	for ev := range sub.C() {
		logMsg := ev.RawLog
		if logMsg == nil {
			topics := make([][]byte, len(ev.Topics))
			for i, t := range ev.Topics {
				h := tron.Hash(t)
				topics[i] = h.Bytes()
			}
			logMsg = &core.TransactionInfo_Log{
				Address: ev.ContractAddress.Bytes(),
				Topics:  topics,
				Data:    ev.Data,
			}
		}
		out := &v1.ContractLogStreamEvent{
			Log:      logMsg,
			BlockId:  ev.BlockID.Bytes(),
			Height:   ev.Height,
			TxId:     ev.TxID.Bytes(),
			LogIndex: ev.LogIndex,
			Removed:  ev.Removed,
		}
		if err := stream.Send(out); err != nil {
			return streamErr(err)
		}
	}
	return streamErr(sub.Err())
}

// BroadcastStream accepts a stream of transactions, broadcasting each and
// acking it. A domain rejection sends a rejected ack and keeps the
// stream open.
func (s *StreamServiceServer) BroadcastStream(stream grpc.BidiStreamingServer[core.Transaction, v1.BroadcastAck]) error {
	for {
		tx, err := stream.Recv()
		if err != nil {
			if err == io.EOF {
				return nil
			}
			return streamErr(err)
		}
		res, berr := s.b.BroadcastTransaction(stream.Context(), tx)
		var ack *v1.BroadcastAck
		switch {
		case berr != nil:
			ack = &v1.BroadcastAck{Accepted: false, ErrorMessage: string(backend.ReturnFromError(berr).Message)}
			if id, terr := tronjson.TxID(tx); terr == nil {
				ack.TxId = id.Bytes()
			}
		case res == nil:
			ack = &v1.BroadcastAck{Accepted: false, ErrorMessage: "internal error: empty broadcast result"}
			if id, terr := tronjson.TxID(tx); terr == nil {
				ack.TxId = id.Bytes()
			}
		default:
			ack = res.Ack()
		}
		if err := stream.Send(ack); err != nil {
			return streamErr(err)
		}
	}
}
