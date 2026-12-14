package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/pactum"
	"github.com/WillBeebe/speculum"
)

// Reconstruct the authorized job and replay the provider's signed accounting
// at the recorded times. This does not claim a second physical execution.
func verify(p pair, i int, j job, a pactum.Agreement, d delivery) error {
	expected := p.job(j.Offer, i)
	if !bytes.Equal(encode(expected), encode(j)) {
		return errors.New("unexpected resource, role or recipe")
	}
	r := d.Proof.Receipt
	l := r.Lease
	if err := p.authorize(expected, a, l.CreatedAt); err != nil {
		return err
	}
	if l.ReleasedAt == nil || l.ReleasedAt.Before(l.CreatedAt) || !l.ReleasedAt.Before(l.ExpiresAt) || l.Status != fabrica.StatusReleased {
		return errors.New("not released within the lease")
	}
	provider := p[1-i]
	check := func(env speculum.AttestationEnvelope, name, digest string, file []byte) error {
		att, _, err := speculum.VerifyAttestation(&env, provider.Builder.Public)
		if err != nil {
			return err
		}
		if att.SourceRevision != source || att.BuilderLabel != provider.Party.PartyID || att.RecipeDigest != digest || att.ArtifactName != name || att.ArtifactSHA256 != hash(file) || att.ArtifactSize != int64(len(file)) {
			return fmt.Errorf("unexpected %s attestation", name)
		}
		return nil
	}
	if err := check(d.Proof.Release, "release.json", hash(encode(a)), encode(r)); err != nil {
		return err
	}
	if err := check(d.Proof.Build, "fabrica", j.Recipe, d.Artifact); err != nil {
		return err
	}
	clock := fabrica.NewManualClock(l.CreatedAt)
	s, err := scheduler(expected.Request, clock)
	if err != nil {
		return err
	}
	replay, err := execute(s, expected.Request, func(time.Time) error { clock.Set(*l.ReleasedAt); return nil })
	if err != nil {
		return err
	}
	replay.Agreement = a.AgreementDigest
	replay.Artifact = hash(d.Artifact)
	if !bytes.Equal(encode(r), encode(replay)) {
		return errors.New("release does not match agreement, build or scheduler accounting")
	}
	return nil
}

func save(i int, j job, a pactum.Agreement, d delivery) error {
	dir := round(i)
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	for name, data := range map[string][]byte{
		"job.json": encode(j), "agreement.json": encode(a), "release.json": encode(d.Proof.Receipt),
		"release.sig.json": encode(d.Proof.Release), "build.sig.json": encode(d.Proof.Build), "fabrica": d.Artifact,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
			return err
		}
	}
	return nil
}
func round(i int) string { return fmt.Sprintf("round-%d", i+1) }

func read(name string, out any) error {
	b, err := os.ReadFile(name)
	if err != nil {
		return err
	}
	if err := decode(b, out); err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	return nil
}

// The pin digest comes from the authenticated session and is retained
// separately. Neither the signatures nor the proof directory supply trust.
func audit(pinHash string) (speculum.ComparisonReport, error) {
	var p pair
	var rep speculum.ComparisonReport
	if err := read("pins.json", &p); err != nil {
		return rep, err
	}
	if pinHash != hash(encode(p)) {
		return rep, errors.New("untrusted session pins")
	}
	if err := p.validate(); err != nil {
		return rep, err
	}
	var builds [2]speculum.AttestationEnvelope
	var paths [2]string
	for i := range 2 {
		var j job
		var a pactum.Agreement
		var d delivery
		for name, dst := range map[string]any{
			"job.json": &j, "agreement.json": &a, "release.json": &d.Proof.Receipt, "release.sig.json": &d.Proof.Release, "build.sig.json": &d.Proof.Build,
		} {
			if err := read(filepath.Join(round(i), name), dst); err != nil {
				return rep, err
			}
		}
		paths[i] = filepath.Join(round(i), "fabrica")
		var err error
		d.Artifact, err = os.ReadFile(paths[i])
		if err != nil {
			return rep, err
		}
		if err := verify(p, i, j, a, d); err != nil {
			return rep, fmt.Errorf("round %d: %w", i+1, err)
		}
		builds[i] = d.Proof.Build
	}
	rep = speculum.Compare(speculum.CompareOptions{AttestationA: &builds[0], AttestationB: &builds[1],
		KeyA: p[1].Builder.Public, KeyB: p[0].Builder.Public, ArtifactPathA: paths[0], ArtifactPathB: paths[1], RequireFiles: true,
		ExpectedSourceRevision: source, ExpectedRecipeDigest: hash([]byte(recipe(p[0].Go)))})
	if rep.Verdict != speculum.VerdictReproduced || !rep.FilesCompared {
		return rep, fmt.Errorf("Speculum: %s", rep.Summary)
	}
	return rep, nil
}
