package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/fabrica/examples/exchange/internal/policy"
	"github.com/WillBeebe/speculum"
)

func TestExchangePolicy(t *testing.T) {
	if ok, err := policy.ValidFrameSize(0); err != nil || ok {
		t.Fatalf("expected 0 frame size rejected, got ok=%v err=%v", ok, err)
	}
	if ok, err := policy.ValidFrameSize(33554432); err != nil || ok {
		t.Fatalf("expected 32 MiB frame size rejected, got ok=%v err=%v", ok, err)
	}
	if ok, err := policy.ValidFrameSize(1024); err != nil || !ok {
		t.Fatalf("expected 1024 frame size allowed, got ok=%v err=%v", ok, err)
	}
	if ok, err := policy.ValidPeers(false, true, true); err != nil || ok {
		t.Fatalf("expected identical peers rejected")
	}
	if ok, err := policy.ValidSshTarget(true, true, false); err != nil || ok {
		t.Fatalf("expected bad ssh alias rejected")
	}
	if ok, err := policy.ValidSshTarget(true, false, false); err != nil || !ok {
		t.Fatalf("expected empty ssh alias allowed")
	}
}

// TestExchangeBootstrapRoundTrip exercises both peer processes and the real
// POSIX sh + Go framed bootstrap locally, without SSH or Python.
func TestExchangeBootstrapRoundTrip(t *testing.T) {
	tmp := t.TempDir()
	outDir := filepath.Join(tmp, "evidence")
	if err := os.Mkdir(outDir, 0700); err != nil {
		t.Fatal(err)
	}

	env := append(os.Environ(), "GOWORK=off", "GOTOOLCHAIN=local", "CGO_ENABLED=0")
	binary := filepath.Join(tmp, "native")
	if err := buildPeerBinary(".", binary, env); err != nil {
		t.Fatalf("build peer binary: %v", err)
	}
	srcDir, err := resolveFabricaSourceDir(".", env)
	if err != nil {
		t.Fatalf("resolve source dir: %v", err)
	}
	if err := os.Symlink(srcDir, filepath.Join(outDir, "src")); err != nil {
		t.Fatal(err)
	}

	peerBytes, err := os.ReadFile(binary)
	if err != nil {
		t.Fatal(err)
	}
	peerDigest := hash(peerBytes)

	// Tampered peer digest must fail bootstrap before executing the binary.
	badCmd := localPeerCommand(len(peerBytes), strings.Repeat("0", 64), "beta", "alpha")
	if err := transfer(badCmd, binary, binary, "alpha", "beta", outDir, srcDir); err == nil {
		t.Fatalf("expected tampered peer digest to fail bootstrap")
	}

	// Genuine local round-trip across both directions.
	cmd := localPeerCommand(len(peerBytes), peerDigest, "beta", "alpha")
	if err := transfer(cmd, binary, binary, "alpha", "beta", outDir, srcDir); err != nil {
		t.Fatalf("local exchange round trip failed: %v", err)
	}

	pinsRaw, err := os.ReadFile(filepath.Join(outDir, "pins.json"))
	if err != nil {
		t.Fatal(err)
	}
	pin := hash(pinsRaw)

	verifyCmd := exec.Command(binary, "verify", pin)
	verifyCmd.Dir = outDir
	out, err := verifyCmd.Output()
	if err != nil {
		t.Fatalf("exchange verify failed: %v", err)
	}
	var rep speculum.ComparisonReport
	if err := json.Unmarshal(out, &rep); err != nil {
		t.Fatalf("decode comparison report: %v", err)
	}
	if rep.Verdict != "reproduced" || !rep.FilesCompared {
		t.Fatalf("unexpected verdict=%q files_compared=%v", rep.Verdict, rep.FilesCompared)
	}

	badPinCmd := exec.Command(binary, "verify", strings.Repeat("0", 64))
	badPinCmd.Dir = outDir
	if err := badPinCmd.Run(); err == nil {
		t.Fatalf("expected verify with wrong pin to fail")
	}

	if err := os.WriteFile(filepath.Join(outDir, "round-1", "fabrica"), []byte("altered"), 0600); err != nil {
		t.Fatal(err)
	}
	tamperedCmd := exec.Command(binary, "verify", pin)
	tamperedCmd.Dir = outDir
	if err := tamperedCmd.Run(); err == nil {
		t.Fatalf("expected verify after altering binary to fail")
	}
}
