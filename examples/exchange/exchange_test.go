package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/pactum"
	"github.com/WillBeebe/speculum"
)

func agreement(t *testing.T) (pair, job, pactum.Agreement, speculum.PrivateKeyFile) {
	t.Helper()
	var p pair
	var provider speculum.PrivateKeyFile
	var keys [2]pactum.Keypair
	for i, name := range []string{"a", "b"} {
		var err error
		keys[i], err = pactum.GenerateKeypair(name)
		if err != nil {
			t.Fatal(err)
		}
		priv, pub, err := speculum.GenerateKeyPair(name, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		if i == 1 {
			provider = priv
		}
		p[i] = pin{keys[i].PublicDoc(), pub, "testing", "go1.26.0"}
	}
	if err := p.validate(); err != nil {
		t.Fatal(err)
	}
	j := p.job(fresh(), 0)
	proposal, err := j.proposal()
	if err != nil {
		t.Fatal(err)
	}
	var approvals []pactum.Approval
	for _, k := range keys {
		a, err := pactum.ApproveProposal(proposal, k, "")
		if err != nil {
			t.Fatal(err)
		}
		approvals = append(approvals, a)
	}
	a, err := pactum.BindApprovals(proposal, approvals, p.trusted(), nil)
	if err != nil {
		t.Fatal(err)
	}
	return p, j, a, provider
}

func TestAgreementScope(t *testing.T) {
	p, j, a, _ := agreement(t)
	now := time.Now()
	if err := p.authorize(j, a, now); err != nil {
		t.Fatal(err)
	}
	if err := p.authorize(j, a, now.Add(time.Minute)); err == nil {
		t.Fatal("stale offer")
	}
	if err := p.authorize(p.job(j.Offer, 1), a, now); err == nil {
		t.Fatal("reversed roles")
	}
	for _, edit := range []func(*job){
		func(x *job) { x.Request.CPUMilli++ },
		func(x *job) { x.Request.MemoryMiB++ },
		func(x *job) { x.Request.RequestID += "x" },
		func(x *job) { x.Recipe = "different" },
	} {
		x := j
		edit(&x)
		if err := p.authorize(x, a, now); err == nil {
			t.Fatal("changed job")
		}
	}
	a.Approvals[0].Signature = a.Approvals[1].Signature
	if err := p.authorize(j, a, now); err == nil {
		t.Fatal("invalid signature")
	}
}

func TestExecution(t *testing.T) {
	_, j, _, _ := agreement(t)
	for _, scenario := range []string{"ok", "failure", "expired"} {
		t.Run(scenario, func(t *testing.T) {
			clock := fabrica.NewManualClock(time.Now())
			s, err := scheduler(j.Request, clock)
			if err != nil {
				t.Fatal(err)
			}
			failed := errors.New("build failed")
			called := 0
			work := func(end time.Time) error {
				called++
				if scenario == "failure" {
					return failed
				}
				if scenario == "expired" {
					clock.Set(end)
				}
				return nil
			}
			r, err := execute(s, j.Request, work)
			if scenario == "ok" && err != nil {
				t.Fatal(err)
			}
			if scenario == "failure" && !errors.Is(err, failed) {
				t.Fatal("lost build error")
			}
			if scenario == "expired" && !errors.Is(err, fabrica.ErrAlreadyExpired) {
				t.Fatal("accepted expired work")
			}
			if r.During.ActiveReservations != 1 || r.After.ActiveReservations != 0 || r.After.CPUMilliFree != 1000 || r.After.MemoryMiBFree != 1024 {
				t.Fatal("bad accounting", r)
			}
			if _, err := execute(s, j.Request, work); err == nil || called != 1 {
				t.Fatal("replayed job")
			}
		})
	}
}

func TestReceipt(t *testing.T) {
	p, j, a, key := agreement(t)
	s, err := scheduler(j.Request, fabrica.RealClock{})
	if err != nil {
		t.Fatal(err)
	}
	r, err := execute(s, j.Request, func(time.Time) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	sign := func(name, recipe string, b []byte) speculum.AttestationEnvelope {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, b, 0600); err != nil {
			t.Fatal(err)
		}
		att, err := speculum.AttestFile(speculum.AttestOptions{Identity: key.Identity, ArtifactName: name, ArtifactPath: path, RecipeDigest: recipe, SourceRevision: source, BuilderLabel: p[1].Party.PartyID})
		if err != nil {
			t.Fatal(err)
		}
		return att
	}
	d := delivery{Artifact: []byte("test build")}
	r.Agreement = a.AgreementDigest
	r.Artifact = hash(d.Artifact)
	d.Proof.Receipt = r
	d.Proof.Release = sign("release.json", hash(encode(a)), encode(r))
	d.Proof.Build = sign("fabrica", j.Recipe, d.Artifact)
	if err := verify(p, 0, j, a, d); err != nil {
		t.Fatal(err)
	}
	tampered := d
	tampered.Artifact = []byte("changed")
	if err := verify(p, 0, j, a, tampered); err == nil {
		t.Fatal("accepted changed bytes")
	}
	d.Proof.Receipt.After.MemoryMiBFree++
	if err := verify(p, 0, j, a, d); err == nil {
		t.Fatal("accepted changed receipt")
	}
	d.Proof.Release = sign("release.json", hash(encode(a)), encode(d.Proof.Receipt))
	if err := verify(p, 0, j, a, d); err == nil {
		t.Fatal("accepted signed but incorrect ledger")
	}
}

func TestIdentityChecks(t *testing.T) {
	p, _, _, _ := agreement(t)
	alt := p
	alt[0].Party.PublicKey = p[1].Party.PublicKey + "\n"
	if err := alt.validate(); err == nil {
		t.Fatal("accepted noncanonical pin")
	}
	p[0].Party.PublicKey = p[1].Party.PublicKey
	if err := p.validate(); err == nil {
		t.Fatal("accepted repeated pin")
	}
}
