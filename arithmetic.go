package fabrica

import (
	"time"

	"github.com/WillBeebe/fabrica/internal/fariarith"
)

func int64Outcome(out fariarith.Int64Outcome, err error) (int64, error) {
	if err != nil {
		return 0, ErrInvalidRequest
	}
	if out.Ok {
		return out.Value, nil
	}
	if out.ErrCode == "overflow" {
		return 0, ErrOverflow
	}
	return 0, ErrInvalidRequest
}

func checkedAddInt64(a, b int64) (int64, error) {
	return int64Outcome(fariarith.TryCheckedAddI64(a, b))
}

func checkedSubInt64(a, b int64) (int64, error) {
	return int64Outcome(fariarith.TryCheckedSubI64(a, b))
}

func checkedMulNonNegInt64(a, b int64) (int64, error) {
	return int64Outcome(fariarith.TryCheckedMulNonnegI64(a, b))
}

func checkedCeilDivMulNonNeg(a, b, denom int64) (int64, error) {
	return int64Outcome(fariarith.TryCheckedCeilDivMulNonneg(a, b, denom))
}

func ratioPPM(part, total int64) uint64 {
	return fariarith.RatioPpm(part, total)
}

func durationFromSeconds(sec int64) (time.Duration, error) {
	ns, err := int64Outcome(fariarith.TryDurationNsFromSeconds(sec))
	return time.Duration(ns), err
}

func ceilSeconds(d time.Duration) (int64, error) {
	return int64Outcome(fariarith.TryCeilSecondsFromNs(int64(d)))
}

const maxReservationTTL = 100 * 365 * 24 * time.Hour

func checkedAddTime(base time.Time, ttl time.Duration) (time.Time, error) {
	if _, err := int64Outcome(fariarith.TryValidateTtlNs(int64(ttl))); err != nil {
		return time.Time{}, err
	}
	exp := base.Add(ttl)
	if !exp.After(base) {
		return time.Time{}, ErrOverflow
	}
	return exp, nil
}
