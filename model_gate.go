package fabrica

import (
	"errors"
	"fmt"
	"slices"
	"strings"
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
	return u.Tokens >= 0 && u.SpendMicros >= 0 && u.Tokens <= bound.Tokens && u.SpendMicros <= bound.SpendMicros
}

// charge accounts for both pending upper bounds and finalized charges.
// Restore uses the same checked arithmetic as admission.
func (r *Reservation) charge(callID string, call ModelCall) error {
	if !validGrantID(callID) {
		return fmt.Errorf("%w: invalid call ID", ErrInvalidRequest)
	}
	if r.Grants == nil {
		return ErrModelNotGranted
	}
	i, ok := slices.BinarySearchFunc(r.Grants.Models, call.Model, func(m ModelLimit, key string) int { return strings.Compare(m.Model, key) })
	if !ok {
		return ErrModelNotGranted
	}
	limit := r.Grants.Models[i]
	if call.Upper.Tokens < 0 || call.Upper.SpendMicros < 0 || (limit.MaxTokens > 0 && call.Upper.Tokens == 0) ||
		(limit.MaxSpendMicros > 0 && call.Upper.SpendMicros == 0) {
		return fmt.Errorf("%w: positive pre-call bound required for each capped dimension", ErrInvalidRequest)
	}
	if !call.Actual.fits(call.Upper) || (!call.Settled && call.Actual != (ModelUsage{})) {
		return fmt.Errorf("%w: invalid settlement", ErrInvalidRequest)
	}
	if (limit.MaxTokens > 0 && call.Upper.Tokens > limit.MaxTokens) ||
		(limit.MaxSpendMicros > 0 && call.Upper.SpendMicros > limit.MaxSpendMicros) {
		return ErrBudgetExceeded
	}
	amount := call.Upper
	if call.Settled {
		amount = call.Actual
	}
	used := r.charged[call.Model]
	tokens, err := checkedAddInt64(used.Tokens, amount.Tokens)
	if err != nil {
		return err
	}
	spend, err := checkedAddInt64(used.SpendMicros, amount.SpendMicros)
	if err != nil {
		return err
	}
	if (limit.MaxTokens > 0 && tokens > limit.MaxTokens) || (limit.MaxSpendMicros > 0 && spend > limit.MaxSpendMicros) {
		return ErrBudgetExceeded
	}
	if r.charged == nil {
		r.charged = make(map[string]ModelUsage)
	}
	r.charged[call.Model] = ModelUsage{Tokens: tokens, SpendMicros: spend}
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
	if call.Settled {
		if call.Actual != actual {
			return ErrRequestConflict
		}
		return nil
	}
	if !actual.fits(call.Upper) {
		return fmt.Errorf("%w: usage outside pre-call bound", ErrInvalidRequest)
	}
	used := r.charged[call.Model]
	used.Tokens -= call.Upper.Tokens - actual.Tokens
	used.SpendMicros -= call.Upper.SpendMicros - actual.SpendMicros
	r.charged[call.Model] = used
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
