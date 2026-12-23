package fabrica

import (
	"errors"
	"fmt"

	"github.com/WillBeebe/fabrica/internal/farigrants"
)

// ErrModelNotGranted denies calls on ordinary capacity reservations, empty
// model grants and unknown or substituted model IDs.
var ErrModelNotGranted = errors.New("fabrica: model not granted")

// ModelUsage includes all billed tokens and the USD cost rounded up to micros.
type ModelUsage struct {
	Tokens      int64 `json:"tokens"`
	SpendMicros int64 `json:"spend_micros"`
}

// ModelCall keeps an upper-bound hold until the provider settles the actual
// usage. An interrupted or ambiguous call remains charged at its full bound.
type ModelCall struct {
	Model   string     `json:"model"`
	Upper   ModelUsage `json:"upper"`
	Settled bool       `json:"settled"`
	Actual  ModelUsage `json:"actual"`
}

func (u ModelUsage) fits(bound ModelUsage) bool {
	return farigrants.ModelUsageFits(u.Tokens, u.SpendMicros, bound.Tokens, bound.SpendMicros)
}

func mapModelGateError(code, msg string) error {
	switch code {
	case "model_not_granted":
		return ErrModelNotGranted
	case "budget_exceeded":
		return ErrBudgetExceeded
	case "overflow":
		return ErrOverflow
	case "request_conflict":
		return ErrRequestConflict
	default:
		return fmt.Errorf("%w: %s", ErrInvalidRequest, msg)
	}
}

func (r *Reservation) charge(callID string, call ModelCall) error {
	var models []farigrants.ModelLimitRec
	hasGrants := r.Grants != nil
	if hasGrants {
		models = toFariModelLimits(r.Grants.Models)
	}
	used := r.charged[call.Model]
	out, err := farigrants.TryValidateAndChargeModelCall(
		hasGrants, models, callID, call.Model,
		call.Upper.Tokens, call.Upper.SpendMicros,
		call.Settled, call.Actual.Tokens, call.Actual.SpendMicros,
		used.Tokens, used.SpendMicros,
	)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if !out.Ok {
		return mapModelGateError(out.ErrCode, out.Message)
	}
	if r.charged == nil {
		r.charged = make(map[string]ModelUsage)
	}
	r.charged[call.Model] = ModelUsage{Tokens: out.NewUsedTokens, SpendMicros: out.NewUsedSpendMicros}
	return nil
}

// ReserveModelCall must succeed before issuing exactly one model call. Use
// a unique ID per invocation. Even identical repeats return ErrRequestConflict
// so concurrent attempts cannot spend the same authorization twice.
func (s *Scheduler) ReserveModelCall(reservationID string, fence uint64, callID, model string, upper ModelUsage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireLocked(s.clock.Now().UTC())
	r := s.byID[reservationID]
	if r == nil {
		return ErrNotFound
	}
	if fence == 0 || r.FenceToken != fence {
		return ErrFenced
	}
	if r.Status != StatusActive {
		return inactiveStatusError(r)
	}
	if _, exists := r.ModelCalls[callID]; exists {
		return ErrRequestConflict
	}
	call := ModelCall{Model: model, Upper: upper}
	if err := r.charge(callID, call); err != nil {
		return err
	}
	if r.ModelCalls == nil {
		r.ModelCalls = make(map[string]ModelCall)
	}
	r.ModelCalls[callID] = call
	return nil
}

// SettleModelCall replaces an existing hold with trusted usage. Late replies
// can settle a closed reservation but cannot authorize further calls. A
// refused settlement leaves the hold intact.
func (s *Scheduler) SettleModelCall(reservationID string, fence uint64, callID string, actual ModelUsage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.byID[reservationID]
	if r == nil {
		return ErrNotFound
	}
	if fence == 0 || r.FenceToken != fence {
		return ErrFenced
	}
	call, ok := r.ModelCalls[callID]
	if !ok {
		return ErrNotFound
	}
	used := r.charged[call.Model]
	out, err := farigrants.TryComputeSettleModelCall(
		call.Settled, call.Actual.Tokens, call.Actual.SpendMicros,
		call.Upper.Tokens, call.Upper.SpendMicros,
		actual.Tokens, actual.SpendMicros,
		used.Tokens, used.SpendMicros,
	)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if !out.Ok {
		return mapModelGateError(out.ErrCode, out.Message)
	}
	if out.ErrCode == "noop" {
		return nil
	}
	r.charged[call.Model] = ModelUsage{Tokens: out.NewUsedTokens, SpendMicros: out.NewUsedSpendMicros}
	call.Settled, call.Actual = true, actual
	r.ModelCalls[callID] = call
	return nil
}

// ReserveModelCall persists the hold before returning success to a provider.
func (st *Store) ReserveModelCall(id string, fence uint64, callID, model string, upper ModelUsage) error {
	return st.Update(func(s *Scheduler) error { return s.ReserveModelCall(id, fence, callID, model, upper) })
}

// SettleModelCall durably records the provider's final usage.
func (st *Store) SettleModelCall(id string, fence uint64, callID string, actual ModelUsage) error {
	return st.Update(func(s *Scheduler) error { return s.SettleModelCall(id, fence, callID, actual) })
}
