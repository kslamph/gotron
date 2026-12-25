package backend

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestErrorMapping(t *testing.T) {
	cases := []struct {
		err  error
		grpc codes.Code
		ret  api.ReturnResponseCode
		rpc  int
	}{
		{context.Canceled, codes.Canceled, api.Return_OTHER_ERROR, -32000},
		{context.DeadlineExceeded, codes.DeadlineExceeded, api.Return_OTHER_ERROR, -32000},
		{ErrNotFound, codes.NotFound, api.Return_OTHER_ERROR, -32000},
		{ErrUnsupportedInFollowerMode, codes.Unavailable, api.Return_OTHER_ERROR, -32601},
		{ErrAdminDisabled, codes.PermissionDenied, api.Return_OTHER_ERROR, -32601},
		{ErrInvalidArgument, codes.InvalidArgument, api.Return_OTHER_ERROR, -32602},
		{ErrInvalidTransaction, codes.InvalidArgument, api.Return_CONTRACT_VALIDATE_ERROR, -32602},
		{ErrContractRevert, codes.FailedPrecondition, api.Return_CONTRACT_EXE_ERROR, 3},
		{ErrContractValidate, codes.FailedPrecondition, api.Return_CONTRACT_VALIDATE_ERROR, -32000},
		{ErrContractExe, codes.FailedPrecondition, api.Return_CONTRACT_EXE_ERROR, -32000},
		{ErrDupTransaction, codes.AlreadyExists, api.Return_DUP_TRANSACTION_ERROR, -32000},
		{ErrTapos, codes.FailedPrecondition, api.Return_TAPOS_ERROR, -32000},
		{ErrExpired, codes.FailedPrecondition, api.Return_TRANSACTION_EXPIRATION_ERROR, -32000},
		{ErrSigFormat, codes.InvalidArgument, api.Return_SIGERROR, -32000},
		{ErrBandwidth, codes.ResourceExhausted, api.Return_BANDWITH_ERROR, -32000},
		{ErrTooBig, codes.InvalidArgument, api.Return_TOO_BIG_TRANSACTION_ERROR, -32000},
		{ErrServerBusy, codes.ResourceExhausted, api.Return_SERVER_BUSY, -32000},
		{ErrNoPeers, codes.Unavailable, api.Return_NO_CONNECTION, -32000},
		{ErrUpstream, codes.Unavailable, api.Return_OTHER_ERROR, -32000},
		{ErrRejected, codes.Unknown, api.Return_OTHER_ERROR, -32000},
		{eventbus.ErrSlowSubscriber, codes.ResourceExhausted, api.Return_SERVER_BUSY, -32000},
		{eventbus.ErrBusClosed, codes.Unavailable, api.Return_OTHER_ERROR, -32000},
		{eventbus.ErrLogsInterrupted, codes.Unavailable, api.Return_OTHER_ERROR, -32000},
	}
	if len(cases) != len(errorTable) {
		t.Fatalf("test covers %d of %d rows", len(cases), len(errorTable))
	}
	for _, c := range cases {
		for _, err := range []error{c.err, fmt.Errorf("wrapped: %w", c.err), Errorf(c.err, "detail")} {
			if got := status.Code(GRPCError(err)); got != c.grpc {
				t.Errorf("%v: grpc %v", err, got)
			}
			ret := ReturnFromError(err)
			if ret.Result || ret.Code != c.ret || len(ret.Message) == 0 {
				t.Errorf("%v: return %v", err, ret)
			}
			code, body := HTTPError(err)
			if code != http.StatusOK || !strings.HasPrefix(string(body), `{"Error":`) {
				t.Errorf("%v: http %d %s", err, code, body)
			}
			if got := JSONRPCError(err); got.Code != c.rpc {
				t.Errorf("%v: rpc %d", err, got.Code)
			}
			// A rejection keeps its code through the broadcast result.
			if got := ReturnFromError(Rejected(tron.TxID{}, err).Err()).Code; got != c.ret {
				t.Errorf("%v: round trip %v", err, got)
			}
		}
	}
}

func TestErrorNilAndInternal(t *testing.T) {
	if GRPCError(nil) != nil || JSONRPCError(nil) != nil {
		t.Fatal("nil must stay nil")
	}
	if r := ReturnFromError(nil); !r.Result || r.Code != api.Return_SUCCESS {
		t.Fatal(r)
	}
	if code, body := HTTPError(nil); code != 200 || body != nil {
		t.Fatal(code, body)
	}
	err := errors.New("open /secret/path: denied")
	code, body := HTTPError(err)
	ret := ReturnFromError(err)
	for _, s := range []string{GRPCError(err).Error(), string(body), string(ret.Message), JSONRPCError(err).Message} {
		if strings.Contains(s, "secret") {
			t.Errorf("leaked: %s", s)
		}
	}
	if code != 500 || status.Code(GRPCError(err)) != codes.Internal || JSONRPCError(err).Code != -32603 {
		t.Fatal("unclassified mapping")
	}
}

func TestJavaTronMessages(t *testing.T) {
	for err, want := range map[error]string{
		Errorf(ErrSigFormat, "bad v"):     "Validate signature error: bad v",
		Errorf(ErrContractValidate, "no"): "Contract validate error : no",
		Errorf(ErrContractExe, "boom"):    "Contract execute error : boom",
		ErrDupTransaction:                 "Dup transaction.",
		ErrTapos:                          "Tapos check error.",
		ErrExpired:                        "Transaction expired",
		ErrBandwidth:                      "Account resource insufficient error.",
	} {
		r := Rejected(tron.TxID{}, err)
		if r.Message != want {
			t.Errorf("%q want %q", r.Message, want)
		}
		// Re-mapping a rejection does not stack prefixes.
		if got := string(ReturnFromError(r.Err()).Message); got != want {
			t.Errorf("remap %q want %q", got, want)
		}
	}
}

// errorData is the ABI encoding of Error("nope").
func errorData(t *testing.T) []byte {
	b, err := hex.DecodeString("08c379a0" +
		"0000000000000000000000000000000000000000000000000000000000000020" +
		"0000000000000000000000000000000000000000000000000000000000000004" +
		"6e6f706500000000000000000000000000000000000000000000000000000000")
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestRevert(t *testing.T) {
	data := errorData(t)
	err := fmt.Errorf("call: %w", NewRevertError(data))
	got := JSONRPCError(err)
	if got.Code != 3 || got.Data != "0x"+hex.EncodeToString(data) || !strings.HasSuffix(got.Message, "REVERT opcode executed: nope") {
		t.Fatalf("%+v", got)
	}
	if empty := JSONRPCError(NewRevertError(nil)); empty.Data != "0x" {
		t.Fatalf("%+v", empty)
	}
	if bare := JSONRPCError(ErrContractRevert); bare.Data != "0x" {
		t.Fatalf("%+v", bare)
	}
	panicData := append([]byte{0x4e, 0x48, 0x7b, 0x71}, make([]byte, 32)...)
	panicData[35] = 0x11
	if r := NewRevertError(panicData).Reason; r != "panic 0x11" {
		t.Fatal(r)
	}
	// Truncations and huge offsets must not panic.
	for i := range data {
		NewRevertError(data[:i])
	}
	for _, at := range []int{4, 36} {
		bad := append([]byte(nil), data...)
		for i := range 32 {
			bad[at+i] = 0xff
		}
		if r := NewRevertError(bad).Reason; r != "" {
			t.Fatal(r)
		}
	}
}

func TestSimResult(t *testing.T) {
	tx := &core.Transaction{RawData: &core.TransactionRaw{Timestamp: 1}}
	ok := NewSimResult(tx, []byte{1}, 10, 2, nil, core.Transaction_Result_SUCCESS, "")
	if ok.Err() != nil || !ok.Extention.Result.Result || ok.Extention.Transaction.Ret[0].Ret != core.Transaction_Result_SUCESS ||
		len(ok.Extention.Txid) != 32 || tx.Ret != nil {
		t.Fatalf("%+v", ok.Extention)
	}
	rev := NewSimResult(tx, errorData(t), 10, 0, nil, core.Transaction_Result_REVERT, "")
	ret := rev.Extention.Transaction.Ret[0]
	// java-tron: result stays true, the failure is in ret and message.
	if !rev.Extention.Result.Result || ret.Ret != core.Transaction_Result_FAILED ||
		ret.ContractRet != core.Transaction_Result_REVERT || string(rev.Extention.Result.Message) != "REVERT opcode executed" ||
		!errors.Is(rev.Err(), ErrContractRevert) {
		t.Fatalf("%+v", rev.Extention)
	}
	oog := NewSimResult(nil, nil, 10, 0, nil, core.Transaction_Result_OUT_OF_ENERGY, "not enough energy")
	if !errors.Is(oog.Err(), ErrContractExe) || JSONRPCError(oog.Err()).Code != -32000 {
		t.Fatal(oog.Err())
	}
	// java-tron rejects a VM exception in-band, with no transaction or output.
	e := oog.Extention
	if e.Result.Result || e.Result.Code != api.Return_CONTRACT_EXE_ERROR || string(e.Result.Message) != "not enough energy" ||
		e.Transaction != nil || e.Txid != nil || e.ConstantResult != nil || oog.EnergyUsed != 10 {
		t.Fatalf("%+v", e)
	}
	for _, c := range []struct {
		r       *SimResult
		ok      bool
		message string
	}{{ok, true, ""}, {rev, false, "REVERT opcode executed"}, {oog, false, "not enough energy"}} {
		m := c.r.EstimateMessage()
		if m.Result.Result != c.ok || string(m.Result.Message) != c.message || (m.EnergyRequired == 10) != c.ok {
			t.Fatalf("%+v", m)
		}
	}
}
