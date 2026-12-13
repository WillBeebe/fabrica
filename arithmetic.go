package fabrica

import (
	"math"
	"math/bits"
	"time"
)

const ppmScale uint64 = 1_000_000

// checkedAddInt64 returns a + b or ErrOverflow if the sum overflows int64.
func checkedAddInt64(a, b int64) (int64, error) {
	if b > 0 && a > math.MaxInt64-b {
		return 0, ErrOverflow
	}
	if b < 0 && a < math.MinInt64-b {
		return 0, ErrOverflow
	}
	return a + b, nil
}

// checkedSubInt64 returns a - b or ErrOverflow if the difference overflows int64.
func checkedSubInt64(a, b int64) (int64, error) {
	if b < 0 && a > math.MaxInt64+b {
		return 0, ErrOverflow
	}
	if b > 0 && a < math.MinInt64+b {
		return 0, ErrOverflow
	}
	return a - b, nil
}

// checkedMulNonNegInt64 returns a * b for non-negative int64 operands, or
// ErrOverflow if the product exceeds math.MaxInt64.
func checkedMulNonNegInt64(a, b int64) (int64, error) {
	if a < 0 || b < 0 {
		return 0, ErrInvalidRequest
	}
	if a == 0 || b == 0 {
		return 0, nil
	}
	hi, lo := bits.Mul64(uint64(a), uint64(b))
	if hi != 0 || lo > math.MaxInt64 {
		return 0, ErrOverflow
	}
	return int64(lo), nil
}

// checkedCeilDivMulNonNeg computes ceil((a * b) / denom) for non-negative int64
// operands a, b and positive denom, returning ErrOverflow if the result exceeds
// math.MaxInt64. Uses 128-bit intermediate arithmetic so intermediate products
// do not spuriously overflow when the quotient fits in int64.
func checkedCeilDivMulNonNeg(a, b, denom int64) (int64, error) {
	if a < 0 || b < 0 || denom <= 0 {
		return 0, ErrInvalidRequest
	}
	if a == 0 || b == 0 {
		return 0, nil
	}
	hi, lo := bits.Mul64(uint64(a), uint64(b))
	d := uint64(denom)
	// Add (d - 1) to 128-bit (hi, lo) for ceiling division.
	loSum, carry := bits.Add64(lo, d-1, 0)
	hiSum, carry2 := bits.Add64(hi, 0, carry)
	if carry2 != 0 || hiSum >= d {
		return 0, ErrOverflow
	}
	quo, _ := bits.Div64(hiSum, loSum, d)
	if quo > math.MaxInt64 {
		return 0, ErrOverflow
	}
	return int64(quo), nil
}

// ratioPPM computes floor((part * 1_000_000) / total) for 0 <= part <= total
// using exact 128-bit multiplication so large int64 capacities never overflow.
// Returns 0 when total <= 0.
func ratioPPM(part, total int64) uint64 {
	if total <= 0 || part <= 0 {
		return 0
	}
	if part >= total {
		return ppmScale
	}
	hi, lo := bits.Mul64(uint64(part), ppmScale)
	quo, _ := bits.Div64(hi, lo, uint64(total))
	return quo
}

// durationFromSeconds converts a positive number of seconds into time.Duration
// with strict overflow checking.
func durationFromSeconds(sec int64) (time.Duration, error) {
	if sec <= 0 {
		return 0, ErrInvalidRequest
	}
	const maxDurationSec = math.MaxInt64 / int64(time.Second)
	if sec > maxDurationSec {
		return 0, ErrOverflow
	}
	return time.Duration(sec) * time.Second, nil
}

// ceilSeconds returns the ceiling number of whole seconds in d, or an error
// if d <= 0.
func ceilSeconds(d time.Duration) (int64, error) {
	if d <= 0 {
		return 0, ErrInvalidRequest
	}
	sec := int64(d / time.Second)
	if d%time.Second != 0 {
		var err error
		sec, err = checkedAddInt64(sec, 1)
		if err != nil {
			return 0, err
		}
	}
	return sec, nil
}

// maxReservationTTL bounds time-bounded reservations to prevent extreme future
// timestamps from overflowing time.Time or Unix nanosecond arithmetic.
const maxReservationTTL = 100 * 365 * 24 * time.Hour

// checkedAddTime adds ttl to base and verifies the timestamp advances without
// overflow/wraparound.
func checkedAddTime(base time.Time, ttl time.Duration) (time.Time, error) {
	if ttl <= 0 {
		return time.Time{}, ErrInvalidRequest
	}
	if ttl > maxReservationTTL {
		return time.Time{}, ErrOverflow
	}
	exp := base.Add(ttl)
	if !exp.After(base) {
		return time.Time{}, ErrOverflow
	}
	return exp, nil
}
