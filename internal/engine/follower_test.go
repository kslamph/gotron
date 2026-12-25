package engine

import (
	"errors"
	"testing"
	"time"

	"github.com/kslamph/gotron/internal/backend"
	"github.com/kslamph/gotron/internal/eventbus"
	"github.com/kslamph/gotron/internal/follower"
	"github.com/kslamph/gotron/internal/p2p"
	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/crypto"
	"github.com/kslamph/gotron/pkg/tron"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

type fakeFollowerTransport struct{ peers int }

func (f *fakeFollowerTransport) BroadcastTransaction(tx *core.Transaction) (int, error) {
	return f.peers, nil
}

func (f *fakeFollowerTransport) Peers() []*p2p.Peer { return nil }

func signedRaw(t *testing.T, exp int64, mutate func(*core.TransactionRaw)) *core.Transaction {
	t.Helper()
	anyMsg, err := anypb.New(&core.TransferContract{
		OwnerAddress: alice.Address().Bytes(), ToAddress: bob.Address().Bytes(), Amount: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	raw := &core.TransactionRaw{
		Timestamp:  time.Now().UnixMilli(),
		Expiration: exp,
		Contract: []*core.Transaction_Contract{
			{Type: core.Transaction_Contract_TransferContract, Parameter: anyMsg},
		},
	}
	if mutate != nil {
		mutate(raw)
	}
	return sign(t, &core.Transaction{RawData: raw}, alice)
}

func followerBackend(t *testing.T, peers int) *FollowerBackend {
	t.Helper()
	eng := follower.NewEngine(follower.Config{}, eventbus.New(eventbus.Config{}), &fakeFollowerTransport{peers: peers})
	t.Cleanup(eng.Stop)
	return NewFollower(eng, tron.BlockID{})
}

// P2-6 (chain time): expiry is judged against the followed head's next
// slot like java-tron checkExpiration — a tx minted for a historical fake
// head (exp=head+60s, wall-clock past) is not expired on that chain, while
// one already past the head slot is.
func TestFollowerBroadcastExpiryUsesHeadSlot(t *testing.T) {
	eng := follower.NewEngine(follower.Config{}, eventbus.New(eventbus.Config{}), &fakeFollowerTransport{peers: 1})
	t.Cleanup(eng.Stop)
	fb := NewFollower(eng, tron.BlockID{})
	root, err := follower.TxTrieRoot(nil)
	if err != nil {
		t.Fatal(err)
	}
	headTs := int64(1_700_000_000_000)
	rawHdr := &core.BlockHeaderRaw{Number: 1, Timestamp: headTs, TxTrieRoot: root[:], WitnessAddress: alice.Address().Bytes(), Version: 1}
	rawBytes, err := proto.Marshal(rawHdr)
	if err != nil {
		t.Fatal(err)
	}
	sig, err := crypto.Sign(crypto.SHA256(rawBytes), alice)
	if err != nil {
		t.Fatal(err)
	}
	blk := &core.Block{BlockHeader: &core.BlockHeader{RawData: rawHdr, WitnessSignature: sig[:]}}
	if err := eng.HandleBlock(blk); err != nil {
		t.Fatalf("add head block: %v", err)
	}
	// exp = head+60s: past wall clock (2023 fake chain) but chain-valid.
	if res, err := fb.BroadcastTransaction(ctx, signedRaw(t, headTs+60_000, nil)); err != nil || !res.Accepted {
		t.Fatalf("chain-valid tx: res=%+v err=%v, want accepted", res, err)
	}
	// exp before head slot: expired.
	res, err := fb.BroadcastTransaction(ctx, signedRaw(t, headTs-1000, nil))
	if err != nil || res.Accepted || res.Code != api.Return_TRANSACTION_EXPIRATION_ERROR {
		t.Fatalf("chain-expired tx: res=%+v err=%v, want expiration rejection", res, err)
	}
}

// P2-6/P2-7: expired, oversize, multi-contract and bad-signature\n// transactions get classified rejections, never SUCCESS or internal errors.
func TestFollowerBroadcastClassification(t *testing.T) {
	now := time.Now().UnixMilli()
	fb := followerBackend(t, 2)

	cases := []struct {
		name string
		tx   *core.Transaction
		code api.ReturnResponseCode
		kind error
	}{
		{"expired", signedRaw(t, now-1000, nil), api.Return_TRANSACTION_EXPIRATION_ERROR, backend.ErrExpired},
		{"oversize", signedRaw(t, now+60000, func(r *core.TransactionRaw) {
			r.Data = make([]byte, 600*1024)
		}), api.Return_TOO_BIG_TRANSACTION_ERROR, backend.ErrTooBig},
		{"multi-contract", signedRaw(t, now+60000, func(r *core.TransactionRaw) {
			r.Contract = append(r.Contract, r.Contract[0])
		}), api.Return_CONTRACT_VALIDATE_ERROR, backend.ErrContractValidate},
		{"no contract", signedRaw(t, now+60000, func(r *core.TransactionRaw) {
			r.Contract = nil
		}), api.Return_CONTRACT_VALIDATE_ERROR, backend.ErrContractValidate},
	}
	for _, tc := range cases {
		res, err := fb.BroadcastTransaction(ctx, tc.tx)
		if err != nil {
			t.Fatalf("%s: err=%v, want in-band rejection", tc.name, err)
		}
		if res.Accepted || res.Code != tc.code || !errors.Is(res.Err(), tc.kind) {
			t.Errorf("%s: res=%+v code=%s err=%v, want code=%s kind=%v", tc.name, res, res.Code, res.Err(), tc.code, tc.kind)
		}
	}

	// Bad signature length (64 bytes) -> SIGERROR.
	short := signedRaw(t, now+60000, nil)
	short.Signature[0] = short.Signature[0][:64]
	// Zeroed signature (unrecoverable) -> SIGERROR.
	zeroed := signedRaw(t, now+60000, nil)
	for i := range zeroed.Signature[0] {
		zeroed.Signature[0][i] = 0
	}
	// No signature -> SIGERROR.
	unsigned := signedRaw(t, now+60000, nil)
	unsigned.Signature = nil
	for name, tx := range map[string]*core.Transaction{"short sig": short, "zeroed sig": zeroed, "unsigned": unsigned} {
		res, err := fb.BroadcastTransaction(ctx, tx)
		if err != nil || res.Accepted || res.Code != api.Return_SIGERROR || !errors.Is(res.Err(), backend.ErrSigFormat) {
			t.Errorf("%s: res=%+v err=%v, want SIGERROR rejection", name, res, err)
		}
	}

	// Valid tx with peers -> accepted; without peers -> NO_CONNECTION.
	if res, err := fb.BroadcastTransaction(ctx, signedRaw(t, now+60000, nil)); err != nil || !res.Accepted {
		t.Fatalf("valid: res=%+v err=%v", res, err)
	}
	fb0 := followerBackend(t, 0)
	res, err := fb0.BroadcastTransaction(ctx, signedRaw(t, now+60000, nil))
	if err != nil || res.Accepted || res.Code != api.Return_NO_CONNECTION {
		t.Fatalf("no peers: res=%+v err=%v, want NO_CONNECTION", res, err)
	}
}
