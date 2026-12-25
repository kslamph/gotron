package backend

import (
	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/anypb"
)

// DefaultExpirationMs is java-tron's default transaction lifetime.
const DefaultExpirationMs = 60_000

// BuildTxOpts configures an unsigned transaction.
type BuildTxOpts struct {
	// RefBlockID is the TAPOS reference block.
	RefBlockID tron.BlockID
	// TimestampMs is the creation time.
	TimestampMs int64
	// ExpirationMs is an absolute time; 0 means TimestampMs+DefaultExpirationMs.
	ExpirationMs int64
	FeeLimit     int64
	PermissionID int32
	// Memo is raw_data.data.
	Memo []byte
}

// PackContract wraps msg in an Any with deterministic field and map order,
// so every surface derives the same txID. anypb.New does not guarantee that
// (ProposalCreateContract holds a map). msg must be the message named by t.
func PackContract(t core.Transaction_Contract_ContractType, msg proto.Message) (*anypb.Any, error) {
	if msg == nil || !msg.ProtoReflect().IsValid() {
		return nil, Errorf(ErrInvalidArgument, "nil contract")
	}
	name, ok := core.Transaction_Contract_ContractType_name[int32(t)]
	if !ok || msg.ProtoReflect().Descriptor().FullName() != protoreflect.FullName("protocol."+name) {
		return nil, Errorf(ErrInvalidArgument, "contract %s does not match type %s",
			msg.ProtoReflect().Descriptor().FullName(), t)
	}
	a := new(anypb.Any)
	if err := anypb.MarshalFrom(a, msg, proto.MarshalOptions{Deterministic: true}); err != nil {
		return nil, Errorf(ErrInvalidArgument, "pack contract: %v", err)
	}
	return a, nil
}

// BuildTransaction is a pure builder: it reads no clock or chain state, so
// RefBlockID and TimestampMs are required. It returns the unsigned
// transaction and its ID.
func BuildTransaction(t core.Transaction_Contract_ContractType, msg proto.Message, opts BuildTxOpts) (*core.Transaction, tron.TxID, error) {
	var none tron.TxID
	param, err := PackContract(t, msg)
	if err != nil {
		return nil, none, err
	}
	switch {
	case opts.RefBlockID.IsZero():
		return nil, none, Errorf(ErrInvalidArgument, "reference block is required")
	case opts.TimestampMs <= 0:
		return nil, none, Errorf(ErrInvalidArgument, "timestamp is required")
	case opts.FeeLimit < 0 || opts.PermissionID < 0:
		return nil, none, Errorf(ErrInvalidArgument, "negative fee_limit or permission_id")
	}
	if opts.ExpirationMs == 0 {
		opts.ExpirationMs = opts.TimestampMs + DefaultExpirationMs
	}
	ref := opts.RefBlockID
	tx := &core.Transaction{RawData: &core.TransactionRaw{
		// TransactionCapsule.setReference: height bytes [6:8], hash [8:16].
		RefBlockBytes: append([]byte(nil), ref[6:8]...),
		RefBlockHash:  append([]byte(nil), ref[8:16]...),
		Timestamp:     opts.TimestampMs,
		Expiration:    opts.ExpirationMs,
		FeeLimit:      opts.FeeLimit,
		Data:          append([]byte(nil), opts.Memo...),
		Contract: []*core.Transaction_Contract{{
			Type: t, Parameter: param, PermissionId: opts.PermissionID,
		}},
	}}
	id, err := tronjson.TxID(tx)
	if err != nil {
		return nil, none, Errorf(ErrInvalidArgument, "marshal raw_data: %v", err)
	}
	return tx, id, nil
}
