package fabrica

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/fabrica/internal/farigrants"
)

// Grants is an opt-in strict execution contract. Omitted models and scopes
// grant no access. A nil *Grants retains the original capacity-only behavior.
type Grants struct {
	Models    []ModelLimit     `json:"models,omitempty"`
	Workspace []WorkspaceScope `json:"workspace,omitzero"`
}

// UnmarshalJSON distinguishes an omitted contract from an explicitly null one.
// Reject duplicate grant fields so a later value cannot silently relax a cap.
func (r *ReserveRequest) UnmarshalJSON(data []byte) error {
	type plain ReserveRequest
	var req plain
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		return err
	}
	check := json.NewDecoder(bytes.NewReader(data))
	check.UseNumber()
	if err := checkGrantJSON(check, false); err != nil {
		return err
	}
	*r = ReserveRequest(req)
	return nil
}

func checkGrantJSON(d *json.Decoder, strict bool) error {
	v, err := d.Token()
	if err != nil {
		return err
	}
	if v == nil && strict {
		return fmt.Errorf("%w: use a grants object with explicit limits instead of null", ErrInvalidRequest)
	}
	if v != json.Delim('{') && v != json.Delim('[') {
		return nil
	}
	seen := make(map[string]bool)
	for d.More() {
		inGrant := strict
		if v == json.Delim('{') {
			key, err := d.Token()
			if err != nil {
				return err
			}
			name := strings.ToLower(key.(string))
			inGrant = inGrant || name == "grants"
			if inGrant && seen[name] {
				return fmt.Errorf("%w: duplicate grant field %q", ErrInvalidRequest, name)
			}
			seen[name] = true
		}
		if err := checkGrantJSON(d, inGrant); err != nil {
			return err
		}
	}
	_, err = d.Token()
	return err
}

// ModelLimit identifies an exact provider model. At least one limit is
// positive. Zero omits that dimension. Spend is in millionths of a US dollar,
// separate from Fabrica's compute credits.
type ModelLimit struct {
	Model          string `json:"model"`
	MaxTokens      int64  `json:"max_tokens,omitempty"`
	MaxSpendMicros int64  `json:"max_spend_micros,omitempty"`
}

// WorkspaceScope identifies one provider-local absolute POSIX mount. Kind is
// file, directory or repo. Access is read or read_write.
type WorkspaceScope struct {
	Kind   string `json:"kind"`
	Path   string `json:"path"`
	Access string `json:"access"`
}

// Controls is the provider's positive declaration of enforceable isolation
// and per-reservation ceilings. It is not a sandbox or a host attestation.
type Controls struct {
	CPU                bool             `json:"cpu,omitempty"`
	Memory             bool             `json:"memory,omitempty"`
	ModelGate          bool             `json:"model_gate,omitempty"`
	WorkspaceIsolation bool             `json:"workspace_isolation,omitempty"`
	Models             []ModelLimit     `json:"models,omitempty"`
	Workspace          []WorkspaceScope `json:"workspace,omitempty"`
}

func validGrantID(v string) bool {
	ok, err := farigrants.TryValidGrantId(v)
	return err == nil && ok
}

func cloneGrants(g *Grants) *Grants {
	if g == nil {
		return nil
	}
	return &Grants{Models: slices.Clone(g.Models), Workspace: slices.Clone(g.Workspace)}
}

func cloneControls(c *Controls) *Controls {
	if c == nil {
		return nil
	}
	cp := *c
	cp.Models = slices.Clone(c.Models)
	cp.Workspace = slices.Clone(c.Workspace)
	return &cp
}

func toFariModelLimits(in []ModelLimit) []farigrants.ModelLimitRec {
	if len(in) == 0 {
		return nil
	}
	out := make([]farigrants.ModelLimitRec, len(in))
	for i, m := range in {
		out[i] = farigrants.ModelLimitRec{Model: m.Model, MaxTokens: m.MaxTokens, MaxSpendMicros: m.MaxSpendMicros}
	}
	return out
}

func toFariWorkspaceScopes(in []WorkspaceScope) []farigrants.WorkspaceScopeRec {
	if len(in) == 0 {
		return nil
	}
	out := make([]farigrants.WorkspaceScopeRec, len(in))
	for i, s := range in {
		out[i] = farigrants.WorkspaceScopeRec{Kind: s.Kind, Path: s.Path, Access: s.Access}
	}
	return out
}

func toFariControls(c *Controls) (bool, farigrants.ControlsRec) {
	if c == nil {
		return false, farigrants.ControlsRec{}
	}
	return true, farigrants.ControlsRec{
		Cpu:                c.CPU,
		Memory:             c.Memory,
		ModelGate:          c.ModelGate,
		WorkspaceIsolation: c.WorkspaceIsolation,
		Models:             toFariModelLimits(c.Models),
		Workspace:          toFariWorkspaceScopes(c.Workspace),
	}
}

// NormalizeGrants validates without reading the filesystem. It returns an
// independent copy in canonical order suitable for signing and comparison.
func NormalizeGrants(g *Grants) (*Grants, error) {
	if g == nil {
		return nil, nil
	}
	res, err := farigrants.TryNormalizeGrants(toFariModelLimits(g.Models), toFariWorkspaceScopes(g.Workspace))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if !res.Ok {
		return nil, fmt.Errorf("%w: %s", ErrInvalidRequest, res.Message)
	}
	var models []ModelLimit
	if len(res.Models) > 0 {
		models = make([]ModelLimit, len(res.Models))
		for i, m := range res.Models {
			models[i] = ModelLimit{Model: m.Model, MaxTokens: m.MaxTokens, MaxSpendMicros: m.MaxSpendMicros}
		}
	} else if g.Models != nil {
		models = []ModelLimit{}
	}
	var scopes []WorkspaceScope
	if len(res.Workspace) > 0 {
		scopes = make([]WorkspaceScope, len(res.Workspace))
		for i, s := range res.Workspace {
			scopes[i] = WorkspaceScope{Kind: s.Kind, Path: s.Path, Access: s.Access}
		}
	} else if g.Workspace != nil {
		scopes = []WorkspaceScope{}
	}
	return &Grants{Models: models, Workspace: scopes}, nil
}

func validateControls(c *Controls) error {
	hasC, cr := toFariControls(c)
	out, err := farigrants.TryValidateControls(hasC, cr)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidInventory, err)
	}
	if !out.Ok {
		return fmt.Errorf("%w: controls: %s", ErrInvalidInventory, out.Message)
	}
	return nil
}

func controlsMatch(c *Controls, g *Grants, cpu, mem int64) bool {
	if g == nil {
		return true
	}
	hasC, cr := toFariControls(c)
	ok, err := farigrants.TryControlsMatch(hasC, cr, true, toFariModelLimits(g.Models), toFariWorkspaceScopes(g.Workspace), cpu, mem)
	return err == nil && ok
}

// Keep old request fingerprints byte-for-byte and bind the canonical grant
// separately, so restore can detect a missing or changed grant.
func grantFingerprint(g *Grants) string {
	if g == nil {
		return ""
	}
	b, _ := json.Marshal(g)
	sum := sha256.Sum256(b)
	return "." + hex.EncodeToString(sum[:])
}
