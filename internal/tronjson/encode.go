// Package tronjson reproduces the JSON wire format of java-tron's HTTP API
// (/wallet/* and /walletsolidity/*) for the protobuf messages in pb/core and
// pb/api.
//
// It has two layers:
//
//   - MarshalMessage / UnmarshalMessage port java-tron's JsonFormat: a generic
//     reflection codec in which google.protobuf.Any is an ordinary message
//     ({"type_url":..,"value":"<hex>"}).
//   - MarshalTransaction, MarshalBlock and friends port java-tron's Util and
//     servlet printers, which expand contract parameters and add txID,
//     raw_data_hex, blockID and visible.
//
// HTTP handlers must use the second layer for any message it covers.
package tronjson

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// MarshalOptions controls JSON output.
type MarshalOptions struct {
	// Visible renders address fields as Base58Check and name fields as UTF-8
	// (the HTTP "visible" flag). All other bytes are lowercase hex.
	Visible bool
	// Int64AsString quotes int64/uint64 values (java-tron int64_as_string).
	Int64AsString bool
}

var errNilMessage = errors.New("tronjson: nil message")

// defaultValueMessages print every field, including defaults
// (JsonFormat.MESSAGES).
var defaultValueMessages = map[protoreflect.FullName]bool{
	"protocol.AccountBalanceResponse":            true,
	"protocol.BlockBalanceTrace":                 true,
	"protocol.TransactionBalanceTrace":           true,
	"protocol.TransactionBalanceTrace.Operation": true,
}

// MarshalMessage renders msg as java-tron's JsonFormat.printToString does,
// without insignificant whitespace.
func MarshalMessage(msg proto.Message, o MarshalOptions) ([]byte, error) {
	if msg == nil {
		return nil, errNilMessage
	}
	obj, err := encodeObject(msg.ProtoReflect(), o)
	if err != nil {
		return nil, err
	}
	return obj.bytes(), nil
}

// object is an insertion-ordered JSON object with pre-rendered values.
type object []member

type member struct {
	key string
	val []byte
}

// set replaces key in place, or appends it.
func (o *object) set(key string, val []byte) {
	for i := range *o {
		if (*o)[i].key == key {
			(*o)[i].val = val
			return
		}
	}
	*o = append(*o, member{key, val})
}

func (o object) get(key string) ([]byte, bool) {
	for _, m := range o {
		if m.key == key {
			return m.val, true
		}
	}
	return nil, false
}

func (o object) bytes() []byte {
	var b bytes.Buffer
	b.WriteByte('{')
	for i, m := range o {
		if i > 0 {
			b.WriteByte(',')
		}
		b.Write(quote(m.key))
		b.WriteByte(':')
		b.Write(m.val)
	}
	b.WriteByte('}')
	return b.Bytes()
}

func array(items [][]byte) []byte {
	b := append([]byte{'['}, bytes.Join(items, []byte{','})...)
	return append(b, ']')
}

func encodeObject(m protoreflect.Message, o MarshalOptions) (object, error) {
	md := m.Descriptor()
	all := defaultValueMessages[md.FullName()]
	fds := make([]protoreflect.FieldDescriptor, md.Fields().Len())
	for i := range fds {
		fds[i] = md.Fields().Get(i)
	}
	// JsonFormat orders by field number, not declaration order.
	slices.SortFunc(fds, func(a, b protoreflect.FieldDescriptor) int { return int(a.Number() - b.Number()) })

	obj := object{}
	for _, fd := range fds {
		if !m.Has(fd) {
			repeated := fd.IsList() || fd.IsMap()
			unsettable := !repeated && (fd.Message() != nil || fd.ContainingOneof() != nil)
			if !all || unsettable {
				continue
			}
		}
		val, err := encodeField(fd, m.Get(fd), o)
		if err != nil {
			return nil, err
		}
		obj = append(obj, member{string(fd.Name()), val})
	}
	return obj, nil
}

func encodeField(fd protoreflect.FieldDescriptor, v protoreflect.Value, o MarshalOptions) ([]byte, error) {
	switch {
	case fd.IsMap():
		return encodeMap(fd, v.Map(), o)
	case fd.IsList():
		l := v.List()
		items := make([][]byte, l.Len())
		for i := range items {
			b, err := encodeValue(fd, l.Get(i), o)
			if err != nil {
				return nil, err
			}
			items[i] = b
		}
		return array(items), nil
	}
	return encodeValue(fd, v, o)
}

// encodeMap renders a map as JsonFormat does: an array of {"key","value"}
// entries. Java keeps wire order; entries are sorted here for determinism, in
// the key order of deterministic protobuf encoding.
func encodeMap(fd protoreflect.FieldDescriptor, mp protoreflect.Map, o MarshalOptions) ([]byte, error) {
	keys := make([]protoreflect.MapKey, 0, mp.Len())
	mp.Range(func(k protoreflect.MapKey, _ protoreflect.Value) bool {
		keys = append(keys, k)
		return true
	})
	slices.SortFunc(keys, func(a, b protoreflect.MapKey) int {
		switch fd.MapKey().Kind() {
		case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind,
			protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
			return cmp.Compare(a.Int(), b.Int())
		case protoreflect.Uint32Kind, protoreflect.Fixed32Kind,
			protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
			return cmp.Compare(a.Uint(), b.Uint())
		}
		return strings.Compare(a.String(), b.String())
	})
	items := make([][]byte, len(keys))
	for i, k := range keys {
		kb, err := encodeValue(fd.MapKey(), k.Value(), o)
		if err != nil {
			return nil, err
		}
		vb, err := encodeValue(fd.MapValue(), mp.Get(k), o)
		if err != nil {
			return nil, err
		}
		items[i] = object{{"key", kb}, {"value", vb}}.bytes()
	}
	return array(items), nil
}

func encodeValue(fd protoreflect.FieldDescriptor, v protoreflect.Value, o MarshalOptions) ([]byte, error) {
	switch fd.Kind() {
	case protoreflect.BoolKind:
		return strconv.AppendBool(nil, v.Bool()), nil
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		return strconv.AppendInt(nil, v.Int(), 10), nil
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		return strconv.AppendUint(nil, v.Uint(), 10), nil
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		return int64Text(strconv.FormatInt(v.Int(), 10), o), nil
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return int64Text(strconv.FormatUint(v.Uint(), 10), o), nil
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		f := v.Float()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, fmt.Errorf("tronjson: %s: non-finite number", fd.FullName())
		}
		bits := 64
		if fd.Kind() == protoreflect.FloatKind {
			bits = 32
		}
		return strconv.AppendFloat(nil, f, 'g', -1, bits), nil
	case protoreflect.StringKind:
		return quote(v.String()), nil
	case protoreflect.BytesKind:
		return encodeBytes(fd.FullName(), v.Bytes(), o.Visible), nil
	case protoreflect.EnumKind:
		if ev := fd.Enum().Values().ByNumber(v.Enum()); ev != nil {
			return quote(string(ev.Name())), nil
		}
		return quote(fmt.Sprintf("UNKNOWN_ENUM_VALUE_%s_%d", fd.Enum().Name(), v.Enum())), nil
	case protoreflect.MessageKind, protoreflect.GroupKind:
		obj, err := encodeObject(v.Message(), o)
		if err != nil {
			return nil, err
		}
		return obj.bytes(), nil
	}
	return nil, fmt.Errorf("tronjson: %s: unsupported kind %v", fd.FullName(), fd.Kind())
}

func int64Text(s string, o MarshalOptions) []byte {
	if o.Int64AsString {
		return []byte(`"` + s + `"`)
	}
	return []byte(s)
}

func encodeBytes(field protoreflect.FullName, b []byte, visible bool) []byte {
	if visible {
		if addressFields[field] && len(b) <= maxBase58Bytes {
			return quote(base58Check(b))
		}
		if nameFields[field] && utf8.Valid(b) {
			return quote(string(b))
		}
	}
	return hexString(b)
}

func hexString(b []byte) []byte {
	out := make([]byte, 0, 2*len(b)+2)
	out = append(out, '"')
	out = hex.AppendEncode(out, b)
	return append(out, '"')
}

// quote is JsonFormat.escapeText plus the surrounding quotes. Unlike
// encoding/json it leaves <, >, & and U+2028 alone.
func quote(s string) []byte {
	b := make([]byte, 0, len(s)+2)
	b = append(b, '"')
	for _, r := range s {
		switch r {
		case '\b':
			b = append(b, `\b`...)
		case '\f':
			b = append(b, `\f`...)
		case '\n':
			b = append(b, `\n`...)
		case '\r':
			b = append(b, `\r`...)
		case '\t':
			b = append(b, `\t`...)
		case '\\':
			b = append(b, `\\`...)
		case '"':
			b = append(b, `\"`...)
		default:
			switch {
			case r < 0x20:
				b = fmt.Appendf(b, `\u%04x`, r)
			case r > 0xffff:
				hi, lo := utf16.EncodeRune(r)
				b = fmt.Appendf(b, `\u%04x\u%04x`, hi, lo)
			default:
				b = utf8.AppendRune(b, r)
			}
		}
	}
	return append(b, '"')
}

// maxBase58Bytes is JsonFormat.MAX_BASE58_ADDRESS_SIZE. Genesis witness
// "addresses" are arbitrary text, so lengths other than 21 must encode.
const maxBase58Bytes = 128

const base58Alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"

// base58Check encodes a payload of any length; tron.Address covers only 21.
func base58Check(payload []byte) string {
	first := sha256.Sum256(payload)
	second := sha256.Sum256(first[:])
	data := append(append([]byte{}, payload...), second[:4]...)

	var digits []byte // little-endian base58
	for _, v := range data {
		carry := int(v)
		for i := range digits {
			carry += int(digits[i]) << 8
			digits[i] = byte(carry % 58)
			carry /= 58
		}
		for ; carry > 0; carry /= 58 {
			digits = append(digits, byte(carry%58))
		}
	}
	var out []byte
	for i := 0; i < len(data) && data[i] == 0; i++ {
		out = append(out, '1')
	}
	for i := len(digits) - 1; i >= 0; i-- {
		out = append(out, base58Alphabet[digits[i]])
	}
	return string(out)
}
