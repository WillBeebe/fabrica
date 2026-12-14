package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/pactum"
	"github.com/WillBeebe/speculum"
)

const source = "git:634aada07f805293cba35065c16746b4182f5b26"
const manifest = "bfc6841610bd3f3036b196aac27bc95ca76d36a70dd27fbff659b295b6d6177a"

var inputs = []string{"arithmetic.go", "cmd/fabrica/main.go", "doc.go", "go.mod", "report.go", "scheduler.go", "trace.go", "types.go"}
var settings = []string{"GOENV=off", "GOWORK=off", "GOTOOLCHAIN=local", "GOPROXY=off", "GOOS=linux", "GOARCH=amd64", "GOAMD64=v1", "CGO_ENABLED=0", "GOMAXPROCS=1", "GOMEMLIMIT=512MiB"}
var args = []string{"build", "-p=1", "-trimpath", "-buildvcs=false", "-ldflags=-buildid=", "-o", "fabrica", "./cmd/fabrica"}

func recipe(version string) string {
	return fmt.Sprintf("%s\nsource-manifest-sha256 %s\n%s go %s\n", version, manifest, strings.Join(settings, " "), strings.Join(args, " "))
}

// Copy only pinned inputs into an otherwise empty, private build directory.
// No peer-supplied command, source tree, executable path or build flag is used.
func prepare(dir string) error {
	if err := os.MkdirAll(filepath.Join(dir, "cmd/fabrica"), 0700); err != nil {
		return err
	}
	var lines strings.Builder
	for _, name := range inputs {
		data, err := os.ReadFile(filepath.Join("src", name))
		if err != nil {
			return err
		}
		fmt.Fprintf(&lines, "%s  %s\n", hash(data), name)
		if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
			return err
		}
	}
	if hash([]byte(lines.String())) != manifest {
		return errors.New("unexpected source manifest")
	}
	return nil
}

func build(dir string, deadline time.Time) error {
	ctx, cancel := context.WithDeadline(context.Background(), deadline.Add(-2*time.Second))
	defer cancel()
	tool, err := exec.LookPath("go")
	if err != nil {
		return err
	}
	if !filepath.IsAbs(tool) {
		return errors.New("need an absolute path to Go")
	}
	check := exec.CommandContext(ctx, tool, "env", "GOVERSION")
	check.Dir = dir
	check.Env = []string{"GOENV=off", "GOWORK=off", "GOTOOLCHAIN=local", "HOME=" + dir}
	version, err := check.Output()
	if err != nil || strings.TrimSpace(string(version)) != runtime.Version() {
		return fmt.Errorf("need local Go %s, found %q: %v", runtime.Version(), version, err)
	}
	cmd := exec.CommandContext(ctx, tool, args...)
	// Stop compiler and linker descendants too if the lease runs out.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
	cmd.Dir = dir
	// Go deliberately ignores go.mod at the root of TMPDIR.
	tmp := filepath.Join(dir, "tmp")
	if err := os.Mkdir(tmp, 0700); err != nil {
		return err
	}
	cmd.Env = append([]string{"HOME=" + dir, "GOCACHE=" + filepath.Join(dir, "cache"), "TMPDIR=" + tmp}, settings...)
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

type receipt struct {
	Agreement string                `json:"agreement_digest"`
	Artifact  string                `json:"artifact_sha256"`
	Lease     fabrica.Reservation   `json:"lease"`
	Before    fabrica.MachineStatus `json:"before"`
	During    fabrica.MachineStatus `json:"during"`
	After     fabrica.MachineStatus `json:"after"`
}

func scheduler(req fabrica.ReserveRequest, clock fabrica.Clock) (*fabrica.Scheduler, error) {
	return fabrica.NewScheduler(fabrica.Inventory{Machines: []fabrica.Machine{{ID: req.AllowedMachines[0], CPUMilli: req.CPUMilli, MemoryMiB: req.MemoryMiB}}}, fabrica.WithClock(clock))
}

// Release even when the build fails. An expired or replayed lease never
// yields a successful receipt. A second job must be denied while we build.
func execute(s *fabrica.Scheduler, req fabrica.ReserveRequest, work func(time.Time) error) (r receipt, err error) {
	r.Before = s.Snapshot().Machines[0]
	l, err := s.Reserve(req)
	if err != nil {
		return r, err
	}
	if l.Replayed || l.Status != fabrica.StatusActive {
		return r, errors.New("lease is not fresh")
	}
	defer func() {
		var releaseErr error
		r.Lease, releaseErr = s.Release(l.ID)
		r.After = s.Snapshot().Machines[0]
		err = errors.Join(err, releaseErr)
	}()
	r.During = s.Snapshot().Machines[0]
	competing := req
	competing.RequestID += "-contender"
	if _, err = s.Plan(competing); !errors.Is(err, fabrica.ErrInsufficientCapacity) {
		return r, fmt.Errorf("unexpected competing placement: %v", err)
	}
	return r, work(l.ExpiresAt)
}

type proof struct {
	Receipt receipt                      `json:"receipt"`
	Release speculum.AttestationEnvelope `json:"release"`
	Build   speculum.AttestationEnvelope `json:"build"`
}
type delivery struct {
	Proof    proof  `json:"proof"`
	Artifact []byte `json:"artifact"`
}

func provide(p pair, j job, a pactum.Agreement, k speculum.PrivateKeyFile) (delivery, error) {
	var d delivery
	dir, err := os.MkdirTemp("", "exchange-build-")
	if err != nil {
		return d, err
	}
	defer os.RemoveAll(dir)
	if err = prepare(dir); err != nil {
		return d, err
	}
	s, err := scheduler(j.Request, fabrica.RealClock{})
	if err != nil {
		return d, err
	}
	if err = p.authorize(j, a, time.Now()); err != nil {
		return d, err
	}
	r, err := execute(s, j.Request, func(end time.Time) error { return build(dir, end) })
	if err != nil {
		return d, fmt.Errorf("build failed (lease %s, %d active): %w", r.Lease.Status, r.After.ActiveReservations, err)
	}
	file := filepath.Join(dir, "fabrica")
	if d.Artifact, err = os.ReadFile(file); err != nil {
		return d, err
	}
	r.Agreement = a.AgreementDigest
	r.Artifact = hash(d.Artifact)
	d.Proof.Receipt = r
	sign := func(name, digest string) (speculum.AttestationEnvelope, error) {
		return speculum.AttestFile(speculum.AttestOptions{Identity: k.Identity, ArtifactPath: filepath.Join(dir, name), ArtifactName: name,
			SourceRevision: source, RecipeDigest: digest, BuilderLabel: j.Request.AllowedMachines[0]})
	}
	if err = os.WriteFile(filepath.Join(dir, "release.json"), encode(r), 0600); err != nil {
		return d, err
	}
	if d.Proof.Release, err = sign("release.json", hash(encode(a))); err != nil {
		return d, err
	}
	d.Proof.Build, err = sign("fabrica", j.Recipe)
	return d, err
}
