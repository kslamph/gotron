package tronjson

import (
	"crypto/sha256"
	"encoding/binary"
	"strconv"
	"strings"

	"golang.org/x/crypto/sha3"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/kslamph/gotron/pb/api"
	"github.com/kslamph/gotron/pb/core"
	"github.com/kslamph/gotron/pkg/tron"
)

var deterministic = proto.MarshalOptions{Deterministic: true}

// TxID returns SHA256(raw_data).
func TxID(tx *core.Transaction) (tron.TxID, error) {
	raw, err := deterministic.Marshal(tx.GetRawData())
	if err != nil {
		return tron.TxID{}, err
	}
	return tron.TxID(sha256.Sum256(raw)), nil
}

// BlockID returns SHA256(block_header.raw_data) with the first 8 bytes
// replaced by the big-endian block number.
func BlockID(header *core.BlockHeader) (tron.BlockID, error) {
	raw, err := deterministic.Marshal(header.GetRawData())
	if err != nil {
		return tron.BlockID{}, err
	}
	id := tron.BlockID(sha256.Sum256(raw))
	binary.BigEndian.PutUint64(id[:8], uint64(header.GetRawData().GetNumber()))
	return id, nil
}

// unprintedContracts have no actuator, so java-tron's TransactionFactory does
// not know their message and prints no parameter.value.
var unprintedContracts = map[core.Transaction_Contract_ContractType]bool{
	core.Transaction_Contract_VoteAssetContract: true,
	core.Transaction_Contract_CustomContract:    true,
	core.Transaction_Contract_GetContract:       true,
}

// contractMessage returns a new parameter message for a contract type, or nil.
func contractMessage(t core.Transaction_Contract_ContractType) proto.Message {
	name, ok := core.Transaction_Contract_ContractType_name[int32(t)]
	if !ok || unprintedContracts[t] {
		return nil
	}
	mt, err := protoregistry.GlobalTypes.FindMessageByName(protoreflect.FullName("protocol." + name))
	if err != nil {
		return nil
	}
	return mt.New().Interface()
}

// unpack is Java's Any.unpack: the type_url must name msg's type.
func unpack(a *anypb.Any, msg proto.Message) bool {
	url := a.GetTypeUrl()
	i := strings.LastIndexByte(url, '/')
	if i < 0 || protoreflect.FullName(url[i+1:]) != msg.ProtoReflect().Descriptor().FullName() {
		return false
	}
	return proto.Unmarshal(a.GetValue(), msg) == nil
}

// transactionObject is Util.printTransactionToJSON.
func transactionObject(tx *core.Transaction, o MarshalOptions) (object, error) {
	obj, err := encodeObject(tx.ProtoReflect(), o)
	if err != nil {
		return nil, err
	}
	rawBytes, err := deterministic.Marshal(tx.GetRawData())
	if err != nil {
		return nil, err
	}
	txID := sha256.Sum256(rawBytes)

	raw := object{}
	if tx.GetRawData() != nil {
		if raw, err = encodeObject(tx.GetRawData().ProtoReflect(), o); err != nil {
			return nil, err
		}
	}
	var contracts [][]byte
	for _, c := range tx.GetRawData().GetContract() {
		param := object{}
		if msg := contractMessage(c.GetType()); msg != nil {
			// A parameter that does not unpack drops the whole contract.
			if !unpack(c.GetParameter(), msg) {
				continue
			}
			value, err := MarshalMessage(msg, o)
			if err != nil {
				return nil, err
			}
			param.set("value", value)
			if deploy, ok := msg.(*core.CreateSmartContract); ok {
				// Always hex, even when visible.
				obj.set("contract_address", hexString(deployedAddress(txID[:], deploy.GetOwnerAddress())))
			}
		}
		param.set("type_url", quote(c.GetParameter().GetTypeUrl()))
		typ, ok := core.Transaction_Contract_ContractType_name[int32(c.GetType())]
		if !ok {
			typ = "UNRECOGNIZED"
		}
		jc := object{{"parameter", param.bytes()}, {"type", quote(typ)}}
		if c.GetPermissionId() > 0 {
			jc.set("Permission_id", strconv.AppendInt(nil, int64(c.GetPermissionId()), 10))
		}
		contracts = append(contracts, jc.bytes())
	}
	raw.set("contract", array(contracts))
	obj.set("raw_data", raw.bytes())
	obj.set("raw_data_hex", hexString(rawBytes))
	obj.set("txID", hexString(txID[:]))
	return obj, nil
}

// deployedAddress is Util.generateContractAddress.
func deployedAddress(txID, owner []byte) []byte {
	h := sha3.NewLegacyKeccak256()
	h.Write(txID)
	h.Write(owner)
	return append([]byte{tron.AddressPrefix}, h.Sum(nil)[12:]...)
}

// MarshalTransaction is Util.printTransaction (gettransactionbyid and similar).
func MarshalTransaction(tx *core.Transaction, o MarshalOptions) ([]byte, error) {
	if tx == nil {
		return nil, errNilMessage
	}
	obj, err := transactionObject(tx, o)
	if err != nil {
		return nil, err
	}
	return obj.bytes(), nil
}

// createObject is a transaction object with the trailing "visible" member.
func createObject(tx *core.Transaction, o MarshalOptions) (object, error) {
	obj, err := transactionObject(tx, o)
	if err != nil {
		return nil, err
	}
	if o.Visible {
		obj.set("visible", []byte("true"))
	} else {
		obj.set("visible", []byte("false"))
	}
	return obj, nil
}

// MarshalCreateTransaction is Util.printCreateTransaction (the transaction
// building endpoints such as createtransaction).
func MarshalCreateTransaction(tx *core.Transaction, o MarshalOptions) ([]byte, error) {
	if tx == nil {
		return nil, errNilMessage
	}
	obj, err := createObject(tx, o)
	if err != nil {
		return nil, err
	}
	return obj.bytes(), nil
}

// MarshalTransactionExtention is Util.printTransactionExtention: the nested
// transaction is expanded only when result.result is true.
func MarshalTransactionExtention(ext *api.TransactionExtention, o MarshalOptions) ([]byte, error) {
	if ext == nil {
		return nil, errNilMessage
	}
	obj, err := encodeObject(ext.ProtoReflect(), o)
	if err != nil {
		return nil, err
	}
	if ext.GetResult().GetResult() {
		tx := ext.GetTransaction()
		if tx == nil {
			tx = &core.Transaction{}
		}
		t, err := createObject(tx, o)
		if err != nil {
			return nil, err
		}
		obj.set("transaction", t.bytes())
	}
	return obj.bytes(), nil
}

// MarshalTransactionSignWeight is Util.printTransactionSignWeight.
func MarshalTransactionSignWeight(w *api.TransactionSignWeight, o MarshalOptions) ([]byte, error) {
	if w == nil {
		return nil, errNilMessage
	}
	return nestedExtention(w, w.GetTransaction(), o)
}

// MarshalTransactionApprovedList is Util.printTransactionApprovedList.
func MarshalTransactionApprovedList(l *api.TransactionApprovedList, o MarshalOptions) ([]byte, error) {
	if l == nil {
		return nil, errNilMessage
	}
	return nestedExtention(l, l.GetTransaction(), o)
}

// nestedExtention prints msg, expanding msg.transaction.transaction.
func nestedExtention(msg proto.Message, ext *api.TransactionExtention, o MarshalOptions) ([]byte, error) {
	obj, err := encodeObject(msg.ProtoReflect(), o)
	if err != nil {
		return nil, err
	}
	if _, ok := obj.get("transaction"); ok {
		inner, err := encodeObject(ext.ProtoReflect(), o)
		if err != nil {
			return nil, err
		}
		tx := ext.GetTransaction()
		if tx == nil {
			tx = &core.Transaction{}
		}
		t, err := transactionObject(tx, o)
		if err != nil {
			return nil, err
		}
		inner.set("transaction", t.bytes())
		obj.set("transaction", inner.bytes())
	}
	return obj.bytes(), nil
}

// blockObject is Util.printBlockToJSON.
func blockObject(header *core.BlockHeader, txs []*core.Transaction, o MarshalOptions) (object, error) {
	id, err := BlockID(header)
	if err != nil {
		return nil, err
	}
	head := object{}
	if header != nil {
		if head, err = encodeObject(header.ProtoReflect(), o); err != nil {
			return nil, err
		}
	}
	obj := object{{"blockID", hexString(id[:])}, {"block_header", head.bytes()}}
	if len(txs) > 0 {
		items := make([][]byte, len(txs))
		for i, tx := range txs {
			if items[i], err = MarshalTransaction(tx, o); err != nil {
				return nil, err
			}
		}
		obj.set("transactions", array(items))
	}
	return obj, nil
}

// MarshalBlock is Util.printBlock.
func MarshalBlock(b *core.Block, o MarshalOptions) ([]byte, error) {
	if b == nil {
		return nil, errNilMessage
	}
	obj, err := blockObject(b.GetBlockHeader(), b.GetTransactions(), o)
	if err != nil {
		return nil, err
	}
	return obj.bytes(), nil
}

// MarshalBlockExtention renders a BlockExtention in the Block shape. java-tron
// has no HTTP printer for it; blocks reach HTTP clients as protocol.Block.
func MarshalBlockExtention(b *api.BlockExtention, o MarshalOptions) ([]byte, error) {
	if b == nil {
		return nil, errNilMessage
	}
	txs := make([]*core.Transaction, len(b.GetTransactions()))
	for i, e := range b.GetTransactions() {
		if txs[i] = e.GetTransaction(); txs[i] == nil {
			txs[i] = &core.Transaction{}
		}
	}
	obj, err := blockObject(b.GetBlockHeader(), txs, o)
	if err != nil {
		return nil, err
	}
	return obj.bytes(), nil
}

// MarshalBlockList is Util.printBlockList.
func MarshalBlockList(l *api.BlockList, o MarshalOptions) ([]byte, error) {
	if l == nil {
		return nil, errNilMessage
	}
	items := make([][]byte, len(l.GetBlock()))
	for i, b := range l.GetBlock() {
		var err error
		if items[i], err = MarshalBlock(b, o); err != nil {
			return nil, err
		}
	}
	return object{{"block", array(items)}}.bytes(), nil
}

// MarshalAccount is Util.printAccount: asset_issued_ID is UTF-8 text even when
// visible=false.
func MarshalAccount(a *core.Account, o MarshalOptions) ([]byte, error) {
	if a == nil {
		return []byte("{}"), nil
	}
	obj, err := encodeObject(a.ProtoReflect(), o)
	if err != nil {
		return nil, err
	}
	if !o.Visible && len(a.GetAssetIssued_ID()) > 0 {
		obj.set("asset_issued_ID", quote(strings.ToValidUTF8(string(a.GetAssetIssued_ID()), "\uFFFD")))
	}
	return obj.bytes(), nil
}

// MarshalTransactionInfo is the gettransactioninfobyid printer: when visible,
// 20-byte log addresses gain the TRON prefix so they encode as T-addresses.
func MarshalTransactionInfo(info *core.TransactionInfo, o MarshalOptions) ([]byte, error) {
	if info == nil {
		return nil, errNilMessage
	}
	if o.Visible && len(info.GetLog()) > 0 {
		info = proto.Clone(info).(*core.TransactionInfo)
		for _, log := range info.Log {
			if n := len(log.Address); n > 0 && n <= tron.EVMAddressLen {
				full := make([]byte, tron.AddressLen)
				full[0] = tron.AddressPrefix
				copy(full[tron.AddressLen-n:], log.Address)
				log.Address = full
			}
		}
	}
	return MarshalMessage(info, o)
}

// MarshalTransactionReceipt is Util.printTransactionFee
// (gettransactionreceiptbyid): {"Receipt":...}. Log addresses are not rewritten.
func MarshalTransactionReceipt(info *core.TransactionInfo, o MarshalOptions) ([]byte, error) {
	if info == nil {
		return []byte("{}"), nil
	}
	obj, err := encodeObject(info.ProtoReflect(), o)
	if err != nil {
		return nil, err
	}
	out := object{}
	if receipt, ok := obj.get("receipt"); ok {
		out.set("Receipt", receipt)
	}
	return out.bytes(), nil
}

// MarshalTransactionInfoList is the gettransactioninfobyblocknum printer,
// which emits a bare array.
func MarshalTransactionInfoList(l *api.TransactionInfoList, o MarshalOptions) ([]byte, error) {
	if l == nil {
		return nil, errNilMessage
	}
	items := make([][]byte, len(l.GetTransactionInfo()))
	for i, info := range l.GetTransactionInfo() {
		var err error
		if items[i], err = MarshalTransactionInfo(info, o); err != nil {
			return nil, err
		}
	}
	return array(items), nil
}
