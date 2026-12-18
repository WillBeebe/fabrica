package fabrica

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
)

// SetGrantsJSON lets consumers negotiate strict grants through an optional
// interface while building against a capacity-only release. Input is the
// grants object, not a complete request. Errors leave the request untouched.
func (r *ReserveRequest) SetGrantsJSON(raw []byte) error {
	if r == nil {
		return fmt.Errorf("%w: missing request", ErrInvalidRequest)
	}
	var grants Grants
	if err := decodeStrictJSON(bytes.NewReader(raw), &grants); err != nil {
		return fmt.Errorf("%w: grants: %v", ErrInvalidRequest, err)
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if err := checkGrantJSON(d, true); err != nil {
		return err
	}
	g, err := NormalizeGrants(&grants)
	if err != nil {
		return err
	}
	r.Grants = g
	return nil
}

func canonicalGrantsJSON(g *Grants) ([]byte, error) {
	if g == nil {
		return nil, nil
	}
	normalized, err := NormalizeGrants(g)
	if err != nil {
		return nil, err
	}
	return json.Marshal(normalized)
}

// GrantsJSON returns canonical grant bytes or nil for a capacity-only request.
func (r ReserveRequest) GrantsJSON() ([]byte, error) {
	return canonicalGrantsJSON(r.Grants)
}

// GrantsJSON returns canonical granted bytes or nil for a capacity-only lease.
func (r Reservation) GrantsJSON() ([]byte, error) {
	return canonicalGrantsJSON(r.Grants)
}

// Clone returns a machine snapshot with independent policy, label, cost and
// accelerator storage.
func (m Machine) Clone() Machine {
	m.Controls = cloneControls(m.Controls)
	m.Labels = maps.Clone(m.Labels)
	m.Accelerators = slices.Clone(m.Accelerators)
	m.Cost.AccelPerUnitPerSec = maps.Clone(m.Cost.AccelPerUnitPerSec)
	return m
}

// Clone returns a request with independent grants and placement constraints.
func (r ReserveRequest) Clone() ReserveRequest {
	r.Grants = cloneGrants(r.Grants)
	r.Accelerators = slices.Clone(r.Accelerators)
	r.RequiredLabels = maps.Clone(r.RequiredLabels)
	r.ForbiddenLabels = maps.Clone(r.ForbiddenLabels)
	r.AllowedMachines = slices.Clone(r.AllowedMachines)
	r.ExcludedMachines = slices.Clone(r.ExcludedMachines)
	return r
}
