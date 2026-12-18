package fabrica

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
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
	// The regular decoder accepts null as a nil pointer and merges duplicate
	// objects. Read the grant subtree independently for those ambiguities.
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
	return v != "" && utf8.ValidString(v) && !strings.ContainsAny(v, "*?[]") &&
		strings.IndexFunc(v, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) < 0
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

// NormalizeGrants validates without reading the filesystem. It returns an
// independent copy in canonical order suitable for signing and comparison.
func NormalizeGrants(g *Grants) (*Grants, error) {
	if g == nil {
		return nil, nil
	}
	cp := cloneGrants(g)
	slices.SortFunc(cp.Models, func(a, b ModelLimit) int { return cmp.Compare(a.Model, b.Model) })
	for i, m := range cp.Models {
		if !validGrantID(m.Model) || m.MaxTokens < 0 || m.MaxSpendMicros < 0 || m.MaxTokens == 0 && m.MaxSpendMicros == 0 {
			return nil, fmt.Errorf("%w: model %q needs an exact ID and positive token or spend limit", ErrInvalidRequest, m.Model)
		}
		if i > 0 && cp.Models[i-1].Model == m.Model {
			return nil, fmt.Errorf("%w: duplicate model %q", ErrInvalidRequest, m.Model)
		}
	}
	slices.SortFunc(cp.Workspace, func(a, b WorkspaceScope) int { return cmp.Compare(a.Path, b.Path) })
	paths := make(map[string]bool, len(cp.Workspace))
	for _, scope := range cp.Workspace {
		p := scope.Path
		if !path.IsAbs(p) || p == "/" || path.Clean(p) != p || strings.TrimSpace(p) != p || !utf8.ValidString(p) ||
			strings.ContainsAny(p, "*?[]\\") || strings.IndexFunc(p, unicode.IsControl) >= 0 {
			return nil, fmt.Errorf("%w: invalid workspace path %q", ErrInvalidRequest, p)
		}
		if (scope.Kind != "file" && scope.Kind != "directory" && scope.Kind != "repo") || (scope.Access != "read" && scope.Access != "read_write") {
			return nil, fmt.Errorf("%w: invalid workspace kind or access for %q", ErrInvalidRequest, p)
		}
		// Parents precede children in lexical order, but need not be adjacent.
		for name := p; name != "/"; name = path.Dir(name) {
			if paths[name] {
				return nil, fmt.Errorf("%w: overlapping workspace path %q", ErrInvalidRequest, p)
			}
		}
		paths[p] = true
	}
	return cp, nil
}

func validateControls(c *Controls) error {
	if c == nil {
		return nil
	}
	if len(c.Models) > 0 && !c.ModelGate || len(c.Workspace) > 0 && !c.WorkspaceIsolation {
		return fmt.Errorf("%w: declared scopes require matching enforcement controls", ErrInvalidInventory)
	}
	if _, err := NormalizeGrants(&Grants{Models: c.Models, Workspace: c.Workspace}); err != nil {
		return fmt.Errorf("%w: controls: %v", ErrInvalidInventory, err)
	}
	return nil
}

func controlsMatch(c *Controls, g *Grants, cpu, mem int64) bool {
	if g == nil {
		return true
	}
	if c == nil || !c.ModelGate || !c.WorkspaceIsolation || (cpu > 0 && !c.CPU) || (mem > 0 && !c.Memory) {
		return false
	}
	for _, want := range g.Models {
		if !slices.ContainsFunc(c.Models, func(have ModelLimit) bool {
			return have.Model == want.Model && have.MaxTokens >= want.MaxTokens && have.MaxSpendMicros >= want.MaxSpendMicros
		}) {
			return false
		}
	}
	for _, want := range g.Workspace {
		if !slices.ContainsFunc(c.Workspace, func(have WorkspaceScope) bool {
			if have.Access != "read_write" && want.Access == "read_write" {
				return false
			}
			if have.Path == want.Path {
				return have.Kind == want.Kind
			}
			// A repo is a specific directory with its own .git metadata.
			return want.Kind != "repo" && have.Kind != "file" && strings.HasPrefix(want.Path, have.Path+"/")
		}) {
			return false
		}
	}
	return true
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
