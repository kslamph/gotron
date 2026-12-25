package tron

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// SUN is an amount in sun, the smallest TRON unit. 1 TRX = 1_000_000 SUN.
// State-money arithmetic must use this exact integer type, never floats.
type SUN int64

// SUNPerTRX is the number of SUN in one TRX.
const SUNPerTRX SUN = 1_000_000

// SunPerTRX is an untyped alias of SUNPerTRX.
const SunPerTRX = 1_000_000

var ErrInvalidSUN = errors.New("tron: invalid SUN amount")

// TRX converts a whole-TRX amount to SUN. This multiplication is unchecked:
// |n| must be < 2^63/1_000_000 or the result wraps. Use MulInt64 from
// SUN(1) for a checked conversion.
func TRX(n int64) SUN { return SUN(n) * SUNPerTRX }

// IsZero reports whether s == 0.
func (s SUN) IsZero() bool { return s == 0 }

// String returns the canonical decimal TRX form, e.g. "1.5", "-0.000001".
func (s SUN) String() string {
	if s == 0 {
		return "0"
	}
	neg := s < 0
	var mag uint64
	if neg {
		mag = uint64(-(int64(s) + 1)) + 1 // |s|, safe for MinInt64
	} else {
		mag = uint64(s)
	}
	whole := mag / SunPerTRX
	frac := mag % SunPerTRX
	out := strconv.FormatUint(whole, 10)
	if frac != 0 {
		f := fmt.Sprintf("%06d", frac)
		out += "." + strings.TrimRight(f, "0")
	}
	if neg {
		return "-" + out
	}
	return out
}

// ParseTRXDecimal parses an exact decimal TRX string into SUN without using
// any floating point. Accepted: optional sign, integer digits, optional
// fraction of at most 6 digits (more precision than 1 SUN is rejected).
// Examples: "1", "1.5", "-0.000001", ".5".
func ParseTRXDecimal(s string) (SUN, error) {
	if s == "" {
		return 0, fmt.Errorf("%w: empty string", ErrInvalidSUN)
	}
	orig := s
	neg := false
	if s[0] == '-' || s[0] == '+' {
		neg = s[0] == '-'
		s = s[1:]
	}
	if s == "" {
		return 0, fmt.Errorf("%w: %q", ErrInvalidSUN, orig)
	}
	intPart, fracPart := s, ""
	hasDot := false
	if i := strings.IndexByte(s, '.'); i >= 0 {
		hasDot = true
		intPart, fracPart = s[:i], s[i+1:]
		if strings.IndexByte(fracPart, '.') >= 0 {
			return 0, fmt.Errorf("%w: %q has multiple decimal points", ErrInvalidSUN, orig)
		}
	}
	if hasDot && fracPart == "" {
		return 0, fmt.Errorf("%w: %q has no digits after '.'", ErrInvalidSUN, orig)
	}
	if intPart == "" && fracPart == "" {
		return 0, fmt.Errorf("%w: %q has no digits", ErrInvalidSUN, orig)
	}
	if len(fracPart) > 6 {
		return 0, fmt.Errorf("%w: %q has more than 6 fractional digits (below 1 SUN)", ErrInvalidSUN, orig)
	}
	for _, c := range intPart + fracPart {
		if c < '0' || c > '9' {
			return 0, fmt.Errorf("%w: %q contains non-digit %q", ErrInvalidSUN, orig, c)
		}
	}
	limit := uint64(math.MaxInt64)
	if neg {
		limit++
	}
	// Integer part, then fraction scaled to 6 digits, both checked.
	var mag uint64
	for i := 0; i < len(intPart); i++ {
		d := uint64(intPart[i] - '0')
		if mag > (limit-d)/10 {
			return 0, fmt.Errorf("%w: %q overflows int64 SUN", ErrInvalidSUN, orig)
		}
		mag = mag*10 + d
	}
	// Scale by 1e6 checking overflow per digit.
	for i := 0; i < 6; i++ {
		var d uint64
		if i < len(fracPart) {
			d = uint64(fracPart[i] - '0')
		}
		if mag > (limit-d)/10 {
			return 0, fmt.Errorf("%w: %q overflows int64 SUN", ErrInvalidSUN, orig)
		}
		mag = mag*10 + d
	}
	if neg {
		if mag == uint64(math.MaxInt64)+1 {
			return SUN(math.MinInt64), nil
		}
		return -SUN(mag), nil
	}
	return SUN(mag), nil
}

// Add returns s+o and whether it fits in int64.
func (s SUN) Add(o SUN) (SUN, bool) {
	r := s + o
	if (o > 0 && r < s) || (o < 0 && r > s) {
		return 0, false
	}
	return r, true
}

// Sub returns s-o and whether it fits in int64.
func (s SUN) Sub(o SUN) (SUN, bool) {
	r := s - o
	if (o < 0 && r < s) || (o > 0 && r > s) {
		return 0, false
	}
	return r, true
}

// MulInt64 returns s*m and whether it fits in int64.
func (s SUN) MulInt64(m int64) (SUN, bool) {
	a, b := int64(s), m
	if a == 0 || b == 0 {
		return 0, true
	}
	if (a == math.MinInt64 && b == -1) || (b == math.MinInt64 && a == -1) {
		return 0, false
	}
	r := a * b
	if r/b != a {
		return 0, false
	}
	return SUN(r), true
}
