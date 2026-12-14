package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/pactum"
	"github.com/WillBeebe/speculum"
)

// Only the requester supplies a nonce and a start time. Each endpoint derives
// the entire job independently from the same fixed profile and its peer pins.
type pin struct {
	Party    pactum.PublicKeyDoc    `json:"party"`
	Builder  speculum.PublicKeyFile `json:"builder"`
	Platform string                 `json:"platform"`
	Go       string                 `json:"go"`
}

type pair [2]pin // in transport order, even when the second host requests work

var nameRE = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)

func (p pair) validate() error {
	seen := map[string]bool{}
	for _, v := range p {
		if v.Party.Schema != pactum.PublicKeySchema || v.Builder.Schema != speculum.PublicKeyFileSchema {
			return errors.New("invalid key schema")
		}
		raw, err := base64.StdEncoding.Strict().DecodeString(v.Party.PublicKey)
		if err != nil || len(raw) != ed25519.PublicKeySize || v.Party.PublicKey != base64.StdEncoding.EncodeToString(raw) {
			return errors.New("invalid Pactum pin")
		}
		for _, signing := range [][]byte{raw, v.Builder.Public.Signing} {
			if seen[string(signing)] {
				return errors.New("signing key reused")
			}
			seen[string(signing)] = true
		}
		if !nameRE.MatchString(v.Party.PartyID) || v.Builder.Label != v.Party.PartyID || v.Go == "" || v.Platform == "" {
			return errors.New("invalid peer identity")
		}
		if err := speculum.ValidatePublicKey(v.Builder.Public); err != nil {
			return err
		}
		if v.Builder.PublicID != v.Builder.Public.ID() || v.Builder.Ed25519SHA256 != speculum.Ed25519Fingerprint(v.Builder.Public.Signing) {
			return errors.New("inconsistent builder pin")
		}
	}
	if p[0].Party.PartyID == p[1].Party.PartyID || p[0].Go != p[1].Go {
		return errors.New("need distinct parties and signing keys, with matching Go versions")
	}
	return nil
}

func (p pair) trusted() map[string]string {
	return map[string]string{p[0].Party.PartyID: p[0].Party.PublicKey, p[1].Party.PartyID: p[1].Party.PublicKey}
}

func encode(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	} // concrete protocol types contain only encodable fields
	return b
}
func hash(b []byte) string { return fmt.Sprintf("%x", sha256.Sum256(b)) }

const seconds = 120

type offer struct {
	Nonce string `json:"nonce"`
	Start int64  `json:"start"`
}

func fresh() offer {
	var b [16]byte
	rand.Read(b[:])
	return offer{hex.EncodeToString(b[:]), time.Now().Unix()}
}

type job struct {
	Offer   offer                  `json:"offer"`
	Pins    string                 `json:"pins_sha256"`
	Source  string                 `json:"source"`
	Recipe  string                 `json:"recipe_sha256"`
	Profile string                 `json:"profile"`
	Request fabrica.ReserveRequest `json:"request"`
}

func (p pair) job(o offer, i int) job {
	return job{o, hash(encode(p)), source, hash([]byte(recipe(p[0].Go))), "cooperative-go-build/v1",
		fabrica.ReserveRequest{RequestID: o.Nonce, Owner: p[i].Party.PartyID, AllowedMachines: []string{p[1-i].Party.PartyID},
			CPUMilli: 1000, MemoryMiB: 1024, DurationSeconds: seconds}}
}

func (j job) earliest() time.Time { return time.Unix(j.Offer.Start-10, 0).UTC() }
func (j job) latest() time.Time   { return time.Unix(j.Offer.Start+seconds+30, 0).UTC() }
func (j job) validAt(t time.Time) bool {
	return j.Offer.Start > 0 && j.Offer.Start < 1<<35 && !t.Before(j.earliest()) && !t.Add(seconds*time.Second).After(j.latest())
}

// Pactum intersects the requester's 180s ceiling with the provider's 120s
// ceiling. The required capability commits to the exact requested resources.
func (j job) policy(provider bool) pactum.Policy {
	id, maxSec := j.Request.Owner, int64(180)
	if provider {
		id, maxSec = j.Request.AllowedMachines[0], seconds
	}
	capability := "fabrica.reserve/sha256/" + hash(encode(j))
	zero, one, usd, no, n := int64(0), int64(1), "USD", false, 0
	start, end := j.earliest().Format(time.RFC3339), j.latest().Format(time.RFC3339)
	return pactum.Policy{Schema: pactum.PolicySchema, PartyID: id,
		Tools:       &pactum.ToolPolicy{Allowed: []string{capability}, Required: []string{capability}},
		DataRegions: []string{"paired-hosts"}, Budget: &pactum.BudgetPolicy{Currency: &usd, MinCents: &zero, MaxCents: &zero},
		CompletionWindow: &pactum.CompletionWindowPolicy{Earliest: &start, Latest: &end, MinDurationSeconds: &one, MaxDurationSeconds: &maxSec},
		Review:           &pactum.ReviewPolicy{MinReviewers: &n, MaxReviewers: &n, RequireIndependentWitness: &no, RequireHumanApproval: &no, AllowedModes: []string{"repro_check"}, RequiredModes: []string{}},
	}
}
func (j job) proposal() (pactum.Proposal, error) {
	if b, err := hex.DecodeString(j.Offer.Nonce); err != nil || len(b) != 16 {
		return pactum.Proposal{}, errors.New("invalid offer nonce")
	}
	n, err := pactum.Negotiate(j.policy(false), j.policy(true))
	if err != nil {
		return pactum.Proposal{}, err
	}
	if !n.Feasible || n.Proposal.Terms.CompletionWindow.MaxDurationSeconds != j.Request.DurationSeconds {
		return pactum.Proposal{}, fmt.Errorf("no acceptable terms: %v", n.Conflicts)
	}
	return *n.Proposal, nil
}

func (p pair) authorize(j job, a pactum.Agreement, t time.Time) error {
	if !j.validAt(t) {
		return errors.New("outside admission window")
	}
	expected, err := j.proposal()
	if err != nil {
		return err
	}
	if a.ProposalDigest != expected.ProposalDigest {
		return errors.New("agreement does not cover this request")
	}
	return pactum.VerifyAgreement(a, p.trusted(), pactum.VerifyOptions{})
}
