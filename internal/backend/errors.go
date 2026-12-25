package backend

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/internal/tronjson"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Domain errors. Match with errors.Is; add detail with Errorf.
var (
	ErrNotFound                  = errors.New("not found")
	ErrUnsupportedInFollowerMode = errors.New("this API is not available in follower mode")
	ErrAdminDisabled             = errors.New("admin API is disabled")
	ErrInvalidArgument           = errors.New("invalid argument")
	ErrInvalidTransaction        = errors.New("invalid transaction")
	ErrContractValidate          = errors.New("contract validate error")
	ErrContractExe               = errors.New("contract execute error")
	ErrContractRevert            = errors.New(revertMessage)
	ErrDupTransaction            = errors.New("transaction already exists")
	ErrTapos                     = errors.New("tapos check error")
	ErrExpired                   = errors.New("transaction expired")
	ErrSigFormat                 = errors.New("validate signature error")
	ErrBandwidth                 = errors.New("account resource insufficient")
	ErrTooBig                    = errors.New("transaction too big")
	ErrServerBusy                = errors.New("server busy")
	ErrNoPeers                   = errors.New("no connection")
	ErrUpstream                  = errors.New("upstream request failed")
	ErrRejected                  = errors.New("request rejected") // OTHER_ERROR
)

// Error is a domain error with detail.
type Error struct {
	Kind   error // one of the sentinels
	Detail string
}

// Errorf returns an *Error of the given kind.
func Errorf(kind error, format string, args ...any) error {
	return &Error{Kind: kind, Detail: fmt.Sprintf(format, args...)}
}

func (e *Error) Error() string {
	if e.Detail == "" {
		return e.Kind.Error()
	}
	return e.Kind.Error() + ": " + e.Detail
}

// Unwrap returns the sentinel.
func (e *Error) Unwrap() error { return e.Kind }

// RevertError is a contract REVERT.
type RevertError struct {
	Data   []byte // raw revert payload
	Reason string // decoded Error(string) or Panic(uint256), if any
}

// NewRevertError decodes data.
func NewRevertError(data []byte) *RevertError {
	return &RevertError{Data: data, Reason: revertReason(data)}
}

func (e *RevertError) Error() string {
	if e.Reason == "" {
		return revertMessage
	}
	return revertMessage + ": " + e.Reason
}

// Is matches ErrContractRevert.
func (e *RevertError) Is(target error) bool { return target == ErrContractRevert }

// ExecError is a VM failure other than REVERT (OUT_OF_ENERGY, ...).
type ExecError struct {
	VMResult core.Transaction_ResultContractResult
	Message  string
	Data     []byte
}

func (e *ExecError) Error() string { return e.Message }

// Is matches ErrContractExe.
func (e *ExecError) Is(target error) bool { return target == ErrContractExe }

var (
	errorSelector = []byte{0x08, 0xc3, 0x79, 0xa0} // Error(string)
	panicSelector = []byte{0x4e, 0x48, 0x7b, 0x71} // Panic(uint256)
)

// revertReason decodes hostile contract output, so every offset is checked.
func revertReason(data []byte) string {
	if len(data) < 4 {
		return ""
	}
	body := data[4:]
	switch {
	case bytes.Equal(data[:4], panicSelector) && len(body) == 32:
		return "panic 0x" + new(big.Int).SetBytes(body).Text(16)
	case bytes.Equal(data[:4], errorSelector) && len(body) >= 64:
		word := func(off uint64) (uint64, bool) {
			n := new(big.Int).SetBytes(body[off : off+32])
			return n.Uint64(), n.IsUint64() && n.Uint64() <= uint64(len(body))
		}
		off, ok := word(0)
		if !ok || off+32 > uint64(len(body)) {
			return ""
		}
		n, ok := word(off)
		if !ok || n > uint64(len(body))-off-32 {
			return ""
		}
		if s := body[off+32 : off+32+n]; utf8.Valid(s) {
			return string(s)
		}
	}
	return ""
}

// JSON-RPC error codes.
const (
	RPCExecutionReverted = 3
	RPCServerError       = -32000
	RPCMethodNotFound    = -32601
	RPCInvalidParams     = -32602
	RPCInternalError     = -32603
)

// errorClass is one row of the protocol mapping table.
type errorClass struct {
	kind error
	grpc codes.Code
	ret  api.ReturnResponseCode
	rpc  int
}

// errorTable is scanned in order; the first errors.Is match wins.
var errorTable = []errorClass{
	{context.Canceled, codes.Canceled, api.Return_OTHER_ERROR, RPCServerError},
	{context.DeadlineExceeded, codes.DeadlineExceeded, api.Return_OTHER_ERROR, RPCServerError},
	{ErrNotFound, codes.NotFound, api.Return_OTHER_ERROR, RPCServerError},
	// UNAVAILABLE is what java-tron's LiteFnQueryGrpcInterceptor sends.
	{ErrUnsupportedInFollowerMode, codes.Unavailable, api.Return_OTHER_ERROR, RPCMethodNotFound},
	{ErrAdminDisabled, codes.PermissionDenied, api.Return_OTHER_ERROR, RPCMethodNotFound},
	{ErrInvalidArgument, codes.InvalidArgument, api.Return_OTHER_ERROR, RPCInvalidParams},
	{ErrInvalidTransaction, codes.InvalidArgument, api.Return_CONTRACT_VALIDATE_ERROR, RPCInvalidParams},
	{ErrContractRevert, codes.FailedPrecondition, api.Return_CONTRACT_EXE_ERROR, RPCExecutionReverted},
	{ErrContractValidate, codes.FailedPrecondition, api.Return_CONTRACT_VALIDATE_ERROR, RPCServerError},
	{ErrContractExe, codes.FailedPrecondition, api.Return_CONTRACT_EXE_ERROR, RPCServerError},
	{ErrDupTransaction, codes.AlreadyExists, api.Return_DUP_TRANSACTION_ERROR, RPCServerError},
	{ErrTapos, codes.FailedPrecondition, api.Return_TAPOS_ERROR, RPCServerError},
	{ErrExpired, codes.FailedPrecondition, api.Return_TRANSACTION_EXPIRATION_ERROR, RPCServerError},
	{ErrSigFormat, codes.InvalidArgument, api.Return_SIGERROR, RPCServerError},
	{ErrBandwidth, codes.ResourceExhausted, api.Return_BANDWITH_ERROR, RPCServerError},
	{ErrTooBig, codes.InvalidArgument, api.Return_TOO_BIG_TRANSACTION_ERROR, RPCServerError},
	{ErrServerBusy, codes.ResourceExhausted, api.Return_SERVER_BUSY, RPCServerError},
	{ErrNoPeers, codes.Unavailable, api.Return_NO_CONNECTION, RPCServerError},
	{ErrUpstream, codes.Unavailable, api.Return_OTHER_ERROR, RPCServerError},
	{ErrRejected, codes.Unknown, api.Return_OTHER_ERROR, RPCServerError},
	{eventbus.ErrSlowSubscriber, codes.ResourceExhausted, api.Return_SERVER_BUSY, RPCServerError},
	{eventbus.ErrBusClosed, codes.Unavailable, api.Return_OTHER_ERROR, RPCServerError},
	{eventbus.ErrLogsInterrupted, codes.Unavailable, api.Return_OTHER_ERROR, RPCServerError},
}

// internalMessage hides the text of unclassified errors, which may carry
// paths or other internals.
const internalMessage = "internal error"

// classify returns the table row and the client-visible message.
func classify(err error) (errorClass, string) {
	for _, c := range errorTable {
		if errors.Is(err, c.kind) {
			return c, err.Error()
		}
	}
	return errorClass{nil, codes.Internal, api.Return_OTHER_ERROR, RPCInternalError}, internalMessage
}

// GRPCError converts err to a status error; nil stays nil.
func GRPCError(err error) error {
	if err == nil {
		return nil
	}
	c, msg := classify(err)
	return status.Error(c.grpc, msg)
}

// ReturnFromError builds the in-band api.Return java-tron uses for broadcast,
// builder and trigger RPCs. nil is success.
func ReturnFromError(err error) *api.Return {
	if err == nil {
		return &api.Return{Result: true, Code: api.Return_SUCCESS}
	}
	c, msg := classify(err)
	var detail string
	var de *Error
	if errors.As(err, &de) {
		detail = de.Detail
	}
	// java-tron's fixed texts and prefixes (Wallet.broadcastTransaction).
	switch c.ret {
	case api.Return_DUP_TRANSACTION_ERROR:
		msg = "Dup transaction."
	case api.Return_TAPOS_ERROR:
		msg = "Tapos check error."
	case api.Return_TRANSACTION_EXPIRATION_ERROR:
		msg = "Transaction expired"
	case api.Return_BANDWITH_ERROR:
		msg = "Account resource insufficient error."
	case api.Return_SIGERROR:
		msg = prefixed(sigPrefix, detail, msg)
	case api.Return_CONTRACT_VALIDATE_ERROR:
		msg = prefixed(validatePrefix, detail, msg)
	case api.Return_CONTRACT_EXE_ERROR:
		msg = prefixed(exePrefix, detail, msg)
	}
	return &api.Return{Code: c.ret, Message: []byte(msg)}
}

func prefixed(prefix, detail, fallback string) string {
	if detail == "" {
		detail = fallback
	}
	return prefix + detail
}

// errorFromCode is the inverse of ReturnFromError, for rejections and
// upstream answers.
func errorFromCode(code api.ReturnResponseCode, message string) error {
	var kind error
	switch code {
	case api.Return_SIGERROR:
		kind = ErrSigFormat
	case api.Return_CONTRACT_VALIDATE_ERROR:
		kind = ErrContractValidate
	case api.Return_CONTRACT_EXE_ERROR:
		kind = ErrContractExe
	case api.Return_BANDWITH_ERROR:
		kind = ErrBandwidth
	case api.Return_DUP_TRANSACTION_ERROR:
		kind = ErrDupTransaction
	case api.Return_TAPOS_ERROR:
		kind = ErrTapos
	case api.Return_TOO_BIG_TRANSACTION_ERROR:
		kind = ErrTooBig
	case api.Return_TRANSACTION_EXPIRATION_ERROR:
		kind = ErrExpired
	case api.Return_SERVER_BUSY, api.Return_BLOCK_UNSOLIDIFIED:
		kind = ErrServerBusy
	case api.Return_NO_CONNECTION, api.Return_NOT_ENOUGH_EFFECTIVE_CONNECTION:
		kind = ErrNoPeers
	default:
		kind = ErrRejected
	}
	// ReturnFromError re-adds java-tron's prefix, so strip an existing one.
	for _, p := range []string{sigPrefix, validatePrefix, exePrefix} {
		message = strings.TrimPrefix(message, p)
	}
	return &Error{Kind: kind, Detail: message}
}

// java-tron's message prefixes (Wallet.java).
const (
	sigPrefix      = "Validate signature error: "
	validatePrefix = "Contract validate error : "
	exePrefix      = "Contract execute error : "
)

// HTTPError returns the status and body for /wallet/*. java-tron answers
// domain errors with 200 and {"Error":msg}; only unclassified errors are 500.
// Not-found reads are not errors there: the gateway prints "{}".
func HTTPError(err error) (int, []byte) {
	if err == nil {
		return http.StatusOK, nil
	}
	c, msg := classify(err)
	if c.kind == nil {
		return http.StatusInternalServerError, tronjson.ErrorJSON("")
	}
	return http.StatusOK, tronjson.ErrorJSON(msg)
}

// RPCError is a JSON-RPC 2.0 error object.
type RPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    string `json:"data,omitempty"` // 0x-hex
}

func (e *RPCError) Error() string { return e.Message }

// JSONRPCError converts err; nil stays nil. A revert is code 3 and always
// carries data ("0x" when empty).
func JSONRPCError(err error) *RPCError {
	if err == nil {
		return nil
	}
	c, msg := classify(err)
	out := &RPCError{Code: c.rpc, Message: msg}
	var rev *RevertError
	var exe *ExecError
	switch {
	case errors.As(err, &rev):
		out.Data = "0x" + hex.EncodeToString(rev.Data)
	case errors.As(err, &exe) && len(exe.Data) > 0:
		out.Data = "0x" + hex.EncodeToString(exe.Data)
	case out.Code == RPCExecutionReverted:
		out.Data = "0x"
	}
	return out
}
