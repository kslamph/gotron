package tronjson

import (
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/kslamph/gotron/pkg/tron"
)

// Default input bounds, matching java-tron (Constant.MAX_NESTING_DEPTH,
// MAX_TOKEN_COUNT and the default HTTP message size).
const (
	DefaultMaxBytes  = 4 << 20
	DefaultMaxDepth  = 20
	DefaultMaxTokens = 100_000

	maxIntegerToken = 256
	base58AddrLen   = 34
)

// UnmarshalOptions controls JSON input. Zero limits select the defaults.
type UnmarshalOptions struct {
	// Visible requires Base58Check for address fields and takes name fields
	// as UTF-8 text. All other bytes are hex, with optional 0x prefix.
	Visible   bool
	MaxBytes  int
	MaxDepth  int
	MaxTokens int
}

// ParseError reports malformed input. Line and Column are 1-based.
type ParseError struct {
	Line, Column int
	Msg          string
}

func (e *ParseError) Error() string { return fmt.Sprintf("%d:%d: %s", e.Line, e.Column, e.Msg) }

// UnmarshalMessage parses data into msg (which is reset first) with the rules
// of java-tron's JsonFormat.merge: unknown fields are skipped, null means
// absent, and numbers and booleans must not be quoted.
func UnmarshalMessage(data []byte, msg proto.Message, o UnmarshalOptions) error {
	if msg == nil {
		return errNilMessage
	}
	p, err := newParser(data, o)
	if err != nil {
		return err
	}
	proto.Reset(msg)
	if err := p.object(msg.ProtoReflect()); err != nil {
		return err
	}
	if p.tok != "" {
		return p.errorf("Expecting the end of the stream, but there seems to be more data!")
	}
	return nil
}

// parser is a port of JsonFormat.Tokenizer and its merge functions. tok is the
// current token; "" means end of input.
type parser struct {
	src       string
	pos, at   int
	tok       string
	visible   bool
	depth     int
	maxDepth  int
	tokens    int
	maxTokens int
}

func limit(v, def int) int {
	if v > 0 {
		return v
	}
	return def
}

func newParser(data []byte, o UnmarshalOptions) (*parser, error) {
	if n := limit(o.MaxBytes, DefaultMaxBytes); len(data) > n {
		return nil, fmt.Errorf("body size is too big, the limit is %d", n)
	}
	if !utf8.Valid(data) {
		return nil, errors.New("invalid UTF-8 in input")
	}
	p := &parser{
		src:       string(data),
		visible:   o.Visible,
		maxDepth:  limit(o.MaxDepth, DefaultMaxDepth),
		maxTokens: limit(o.MaxTokens, DefaultMaxTokens),
	}
	return p, p.next()
}

func (p *parser) errorf(format string, args ...any) error {
	before := p.src[:p.at]
	return &ParseError{
		Line:   strings.Count(before, "\n") + 1,
		Column: p.at - strings.LastIndexByte(before, '\n'),
		Msg:    fmt.Sprintf(format, args...),
	}
}

func isLetter(c byte) bool { return c == '_' || c|0x20 >= 'a' && c|0x20 <= 'z' }
func isDigit(c byte) bool  { return c >= '0' && c <= '9' }

// scanWhile returns the end of the run starting at i whose bytes satisfy ok.
func (p *parser) scanWhile(i int, ok func(byte) bool) int {
	for i < len(p.src) && ok(p.src[i]) {
		i++
	}
	return i
}

func (p *parser) next() error {
	for p.pos < len(p.src) {
		if c := p.src[p.pos]; c == '#' {
			p.pos = p.scanWhile(p.pos, func(c byte) bool { return c != '\n' && c != '\r' })
		} else if strings.IndexByte(" \t\n\v\f\r", c) >= 0 {
			p.pos++
		} else {
			break
		}
	}
	p.at = p.pos
	if p.pos >= len(p.src) {
		p.tok = ""
		return nil
	}
	start, end := p.pos, p.pos+1
	c := p.src[start]
	switch {
	case isLetter(c):
		end = p.scanWhile(end, func(c byte) bool { return isLetter(c) || isDigit(c) || c == '+' || c == '-' })
	case isDigit(c) || c == '+' || c == '-' ||
		c == '.' && end < len(p.src) && (isDigit(p.src[end]) || p.src[end] == '+' || p.src[end] == '-'):
		end = p.scanWhile(end, func(c byte) bool { return isLetter(c) || isDigit(c) || c == '.' || c == '+' || c == '-' })
	case c == '"' || c == '\'':
		for end < len(p.src) && p.src[end] != c && p.src[end] != '\n' {
			if p.src[end] == '\\' && end+1 < len(p.src) && p.src[end+1] != '\n' && p.src[end+1] != '\r' {
				end++
			}
			end++
		}
		if end < len(p.src) && p.src[end] == c {
			end++
		}
	default:
		_, n := utf8.DecodeRuneInString(p.src[start:])
		end = start + n
	}
	p.tok, p.pos = p.src[start:end], end
	if p.tok != "," && p.tok != ":" {
		if p.tokens++; p.tokens > p.maxTokens {
			return p.errorf("Token count exceeds the maximum allowed (%d).", p.maxTokens)
		}
	}
	return nil
}

func (p *parser) tryConsume(t string) (bool, error) {
	if p.tok != t {
		return false, nil
	}
	return true, p.next()
}

func (p *parser) consume(t string) error {
	if p.tok != t {
		return p.errorf("Expected %q.", t)
	}
	return p.next()
}

func (p *parser) enter() error {
	if p.depth >= p.maxDepth {
		return p.errorf("Hit recursion limit.")
	}
	p.depth++
	return nil
}

// identifier consumes a bare or double-quoted field or enum name.
func (p *parser) identifier() (string, error) {
	if p.tok == "" {
		return "", p.errorf("Expected identifier.")
	}
	for i := 0; i < len(p.tok); i++ {
		if c := p.tok[i]; !isLetter(c) && !isDigit(c) && c != '.' && c != '"' {
			return "", p.errorf("Expected identifier.")
		}
	}
	name := strings.ReplaceAll(p.tok, `"`, "")
	return name, p.next()
}

// members parses "{ name: ..., ... }", calling field after each name.
func (p *parser) members(field func(name string) error) error {
	if err := p.consume("{"); err != nil {
		return err
	}
	for {
		if done, err := p.tryConsume("}"); done || err != nil {
			return err
		}
		if p.tok == "" {
			return p.errorf(`Expected "}".`)
		}
		name, err := p.identifier()
		if err != nil {
			return err
		}
		if err := field(name); err != nil {
			return err
		}
		if _, err := p.tryConsume(","); err != nil {
			return err
		}
	}
}

func (p *parser) object(m protoreflect.Message) error {
	return p.members(func(name string) error {
		fd := m.Descriptor().Fields().ByName(protoreflect.Name(name))
		if fd == nil {
			return p.skip()
		}
		return p.values(func() error { return p.fieldValue(m, fd) })
	})
}

// values parses ": v" or ": [v, ...]", calling one for each value. As in Java,
// either form is accepted whether or not the field is repeated.
func (p *parser) values(one func() error) error {
	if err := p.consume(":"); err != nil {
		return err
	}
	if null, err := p.tryConsume("null"); null || err != nil {
		return err
	}
	isArray, err := p.tryConsume("[")
	if err != nil {
		return err
	}
	if !isArray {
		return one()
	}
	for {
		if done, err := p.tryConsume("]"); done || err != nil {
			return err
		}
		if err := one(); err != nil {
			return err
		}
		if _, err := p.tryConsume(","); err != nil {
			return err
		}
	}
}

func (p *parser) fieldValue(m protoreflect.Message, fd protoreflect.FieldDescriptor) error {
	switch {
	case fd.IsMap():
		return p.mapEntry(m.Mutable(fd).Map(), fd)
	case fd.IsList():
		l := m.Mutable(fd).List()
		if fd.Message() != nil {
			e := l.NewElement()
			if err := p.message(e.Message()); err != nil {
				return err
			}
			l.Append(e)
			return nil
		}
		v, ok, err := p.scalar(fd)
		if ok {
			l.Append(v)
		}
		return err
	case fd.Message() != nil:
		// A repeated singular message replaces the previous one.
		v := m.NewField(fd)
		if err := p.message(v.Message()); err != nil {
			return err
		}
		m.Set(fd, v)
		return nil
	}
	v, ok, err := p.scalar(fd)
	if ok {
		m.Set(fd, v)
	}
	return err
}

func (p *parser) message(m protoreflect.Message) error {
	if err := p.enter(); err != nil {
		return err
	}
	defer func() { p.depth-- }()
	return p.object(m)
}

func (p *parser) mapEntry(mp protoreflect.Map, fd protoreflect.FieldDescriptor) error {
	if err := p.enter(); err != nil {
		return err
	}
	defer func() { p.depth-- }()
	kd, vd := fd.MapKey(), fd.MapValue()
	key, val := kd.Default(), protoreflect.Value{}
	if vd.Message() != nil {
		val = mp.NewValue()
	} else {
		val = vd.Default()
	}
	err := p.members(func(name string) error {
		switch name {
		case "key":
			return p.values(func() error {
				v, ok, err := p.scalar(kd)
				if ok {
					key = v
				}
				return err
			})
		case "value":
			return p.values(func() error {
				if vd.Message() != nil {
					return p.message(val.Message())
				}
				v, ok, err := p.scalar(vd)
				if ok {
					val = v
				}
				return err
			})
		}
		return p.skip()
	})
	if err != nil {
		return err
	}
	mp.Set(key.MapKey(), val)
	return nil
}

// skip discards the ": value" of an unknown field.
func (p *parser) skip() error {
	if _, err := p.tryConsume(":"); err != nil {
		return err
	}
	return p.skipValue()
}

func (p *parser) skipValue() error {
	switch p.tok {
	case "{", "[":
		closing := "}"
		if p.tok == "[" {
			closing = "]"
		}
		if err := p.next(); err != nil {
			return err
		}
		if err := p.enter(); err != nil {
			return err
		}
		defer func() { p.depth-- }()
		for {
			if done, err := p.tryConsume(closing); done || err != nil {
				return err
			}
			if closing == "}" {
				if _, err := p.identifier(); err != nil {
					return err
				}
				if err := p.skip(); err != nil {
					return err
				}
			} else if err := p.skipValue(); err != nil {
				return err
			}
			if _, err := p.tryConsume(","); err != nil {
				return err
			}
		}
	case "null", "true", "false":
		return p.next()
	}
	if p.tok != "" && (isDigit(p.tok[0]) || p.tok[0] == '-' || p.tok[0] == '+') {
		return p.next()
	}
	_, err := p.quoted()
	if err != nil {
		return err
	}
	return p.next()
}

// quoted returns the raw contents of the current string token, unconsumed.
func (p *parser) quoted() (string, error) {
	t := p.tok
	if t == "" || t[0] != '"' && t[0] != '\'' {
		return "", p.errorf("Expected string.")
	}
	if len(t) < 2 || t[len(t)-1] != t[0] {
		return "", p.errorf("String missing ending quote.")
	}
	return t[1 : len(t)-1], nil
}

// scalar consumes one non-message value. ok is false for null.
func (p *parser) scalar(fd protoreflect.FieldDescriptor) (v protoreflect.Value, ok bool, err error) {
	if null, err := p.tryConsume("null"); null || err != nil {
		return v, false, err
	}
	switch fd.Kind() {
	case protoreflect.BoolKind:
		if p.tok != "true" && p.tok != "false" {
			return v, false, p.errorf(`Expected "true" or "false".`)
		}
		v = protoreflect.ValueOfBool(p.tok == "true")
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		var n *big.Int
		if n, err = p.integer(true, 32); err == nil {
			v = protoreflect.ValueOfInt32(int32(n.Int64()))
		}
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		var n *big.Int
		if n, err = p.integer(true, 64); err == nil {
			v = protoreflect.ValueOfInt64(n.Int64())
		}
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		var n *big.Int
		if n, err = p.integer(false, 32); err == nil {
			v = protoreflect.ValueOfUint32(uint32(n.Uint64()))
		}
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		var n *big.Int
		if n, err = p.integer(false, 64); err == nil {
			v = protoreflect.ValueOfUint64(n.Uint64())
		}
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		f, ferr := strconv.ParseFloat(p.tok, 64)
		if ferr != nil {
			return v, false, p.errorf("Couldn't parse number: token length %d", len(p.tok))
		}
		if fd.Kind() == protoreflect.FloatKind {
			v = protoreflect.ValueOfFloat32(float32(f))
		} else {
			v = protoreflect.ValueOfFloat64(f)
		}
	case protoreflect.StringKind:
		var raw, s string
		var lone bool
		if raw, err = p.quoted(); err != nil {
			return v, false, err
		}
		if s, lone, err = unescape(raw); err != nil {
			return v, false, p.errorf("%v", err)
		}
		if lone {
			return v, false, p.errorf("String field %s contains an unpaired surrogate", fd.FullName())
		}
		v = protoreflect.ValueOfString(s)
	case protoreflect.BytesKind:
		var b []byte
		if b, err = p.bytesValue(fd.FullName()); err == nil {
			v = protoreflect.ValueOfBytes(b)
		}
	case protoreflect.EnumKind:
		return p.enum(fd.Enum())
	default:
		return v, false, p.errorf("unsupported kind %v", fd.Kind())
	}
	if err != nil {
		return v, false, err
	}
	return v, true, p.next()
}

// integer parses the current token like JsonFormat.parseInteger: decimal, 0x
// hex or leading-zero octal.
func (p *parser) integer(signed bool, bits int) (*big.Int, error) {
	t := p.tok
	if len(t) > maxIntegerToken {
		return nil, p.errorf("Couldn't parse integer: Integer token is too long: length %d, max %d", len(t), maxIntegerToken)
	}
	neg := strings.HasPrefix(t, "-")
	if neg {
		if !signed {
			return nil, p.errorf("Couldn't parse integer: Number must be positive.")
		}
		t = t[1:]
	}
	radix := 10
	if strings.HasPrefix(t, "0x") {
		t, radix = t[2:], 16
	} else if strings.HasPrefix(t, "0") {
		radix = 8
	}
	n, ok := new(big.Int).SetString(t, radix)
	if !ok || neg && (t[0] == '-' || t[0] == '+') || !signed && n.Sign() < 0 {
		return nil, p.errorf("Couldn't parse integer: invalid number")
	}
	if neg {
		n.Neg(n)
	}
	lo, hi := new(big.Int), new(big.Int).Lsh(big.NewInt(1), uint(bits))
	if signed {
		hi.Rsh(hi, 1)
		lo.Neg(hi)
	}
	if n.Cmp(lo) < 0 || n.Cmp(hi) >= 0 {
		return nil, p.errorf("Couldn't parse integer: Number out of range for %d-bit integer.", bits)
	}
	return n, nil
}

func (p *parser) enum(ed protoreflect.EnumDescriptor) (v protoreflect.Value, ok bool, err error) {
	var ev protoreflect.EnumValueDescriptor
	if p.tok != "" && (isDigit(p.tok[0]) || p.tok[0] == '-' || p.tok[0] == '+') {
		n, err := p.integer(true, 32)
		if err != nil {
			return v, false, err
		}
		if ev = ed.Values().ByNumber(protoreflect.EnumNumber(n.Int64())); ev == nil {
			return v, false, p.errorf("Enum type %q has no value with number %d.", ed.FullName(), n)
		}
		return protoreflect.ValueOfEnum(ev.Number()), true, p.next()
	}
	if len(p.tok) > maxIntegerToken {
		return v, false, p.errorf("Enum token is too long: length %d, max %d", len(p.tok), maxIntegerToken)
	}
	id, err := p.identifier()
	if err != nil {
		return v, false, err
	}
	if id != "" && strings.Trim(id, "abcdefghijklmnopqrstuvwxyz") == "" {
		id = strings.ToUpper(id[:1]) + id[1:]
	}
	if ev = ed.Values().ByName(protoreflect.Name(id)); ev == nil {
		return v, false, p.errorf("Enum type %q has no value named %.64q.", ed.FullName(), id)
	}
	return protoreflect.ValueOfEnum(ev.Number()), true, nil
}

func (p *parser) bytesValue(field protoreflect.FullName) ([]byte, error) {
	raw, err := p.quoted()
	if err != nil {
		return nil, err
	}
	switch {
	case p.visible && addressFields[field]:
		if len(raw) == base58AddrLen {
			if a, err := tron.ParseBase58(raw); err == nil {
				return a.Bytes(), nil
			}
		}
		return nil, p.errorf("invalid address for field: %s", field)
	case p.visible && nameFields[field]:
		s, _, err := unescape(raw)
		if err != nil {
			return nil, p.errorf("%v", err)
		}
		return []byte(s), nil
	}
	b, err := decodeHex(raw)
	if err != nil {
		return nil, p.errorf("INVALID hex String")
	}
	return b, nil
}

// decodeHex is ByteArray.fromHexString: optional 0x, odd length padded.
func decodeHex(s string) ([]byte, error) {
	s = strings.TrimPrefix(s, "0x")
	if len(s)%2 != 0 {
		s = "0" + s
	}
	return hex.DecodeString(s)
}

// unescape is JsonFormat.unescapeText. lone reports an unpaired surrogate,
// which is replaced by '?' as Java's UTF-8 encoder does.
func unescape(s string) (out string, lone bool, err error) {
	if !strings.Contains(s, `\`) {
		return s, false, nil
	}
	var b strings.Builder
	var high rune // pending high surrogate
	flush := func() {
		if high != 0 {
			b.WriteByte('?')
			high, lone = 0, true
		}
	}
	for i := 0; i < len(s); {
		r, n := utf8.DecodeRuneInString(s[i:])
		i += n
		if r == '\\' {
			if i >= len(s) {
				return "", false, errors.New(`invalid escape sequence: '\' at end of string`)
			}
			c := s[i]
			i++
			switch c {
			case 'b':
				r = '\b'
			case 'f':
				r = '\f'
			case 'n':
				r = '\n'
			case 'r':
				r = '\r'
			case 't':
				r = '\t'
			case '\\', '/', '"', '\'':
				r = rune(c)
			case 'u':
				if i+4 > len(s) {
					return "", false, errors.New(`invalid escape sequence: '\u' at end of string`)
				}
				code, perr := strconv.ParseUint(s[i:i+4], 16, 16)
				if perr != nil {
					return "", false, errors.New(`invalid escape sequence: '\u' must be followed by 4 hex digits`)
				}
				i += 4
				r = rune(code)
			default:
				return "", false, fmt.Errorf(`invalid escape sequence: '\%c'`, c)
			}
		}
		switch {
		case r >= 0xd800 && r < 0xdc00:
			flush()
			high = r
		case r >= 0xdc00 && r < 0xe000:
			if high == 0 {
				b.WriteByte('?')
				lone = true
			} else {
				b.WriteRune(utf16.DecodeRune(high, r))
				high = 0
			}
		default:
			flush()
			b.WriteRune(r)
		}
	}
	flush()
	return b.String(), lone, nil
}
