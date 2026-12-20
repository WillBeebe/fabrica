package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/WillBeebe/fabrica/examples/exchange/internal/policy"
)

var (
	peerNameRe = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)
	sshHostRe  = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9_.@-]*$`)
	sshAliasRe = regexp.MustCompile(`^[a-zA-Z0-9_.-]+$`)
)

// POSIX sh bootstrap: receives only the compiled Go peer binary, verifies its
// exact SHA-256 digest, marks it executable, and delegates source framing and
// protocol execution to the Go binary itself. Requires zero Python on either host.
const shBootstrap = `set -eu
umask 077
tmp=$(mktemp -d "${TMPDIR:-/tmp}/exchange-XXXXXX")
trap 'rm -rf "$tmp"' EXIT
head -c "$1" > "$tmp/peer"
if command -v sha256sum >/dev/null 2>&1; then
  got=$(sha256sum "$tmp/peer" | awk '{print $1}')
else
  got=$(shasum -a 256 "$tmp/peer" | awk '{print $1}')
fi
[ "$got" = "$2" ] || exit 1
chmod 700 "$tmp/peer"
cd "$tmp"
./peer receive "$3" "$4"`

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func readLineUnbuffered(r io.Reader, limit int) (string, error) {
	buf := make([]byte, 0, limit)
	var b [1]byte
	for len(buf) < limit {
		n, err := r.Read(b[:])
		if n == 1 {
			buf = append(buf, b[0])
			if b[0] == '\n' {
				return string(buf), nil
			}
		}
		if err != nil {
			return string(buf), err
		}
	}
	return "", errors.New("handshake line exceeded limit")
}

// receiveFramed runs inside the remote (or local second-peer) temp directory:
// announces PEER_READY, reads and SHA-256-verifies each pinned source file into
// src/, announces READY, and executes the second-peer protocol on the same stream.
func receiveFramed(r io.Reader, w io.Writer, remote, local string) error {
	if _, err := io.WriteString(w, "PEER_READY\n"); err != nil {
		return err
	}
	br := bufio.NewReaderSize(r, 64*1024)
	for _, name := range inputs {
		line, err := br.ReadString('\n')
		if err != nil {
			return fmt.Errorf("read frame header for %s: %w", name, err)
		}
		if len(line) > 128 {
			return errors.New("oversized frame header")
		}
		fields := strings.Fields(line)
		if len(fields) != 2 {
			return errors.New("invalid frame header")
		}
		size, err := strconv.ParseUint(fields[0], 10, 64)
		if err != nil {
			return errors.New("invalid frame size")
		}
		ok, err := policy.ValidFrameSize(size)
		if err != nil || !ok {
			return errors.New("frame size outside policy bounds")
		}
		data := make([]byte, size)
		if _, err := io.ReadFull(br, data); err != nil {
			return fmt.Errorf("read payload for %s: %w", name, err)
		}
		if hash(data) != fields[1] {
			return fmt.Errorf("digest mismatch for %s", name)
		}
		dst := filepath.Join("src", filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(dst), 0700); err != nil {
			return err
		}
		if err := os.WriteFile(dst, data, 0600); err != nil {
			return err
		}
	}
	if _, err := io.WriteString(w, "READY\n"); err != nil {
		return err
	}
	in := bufio.NewScanner(br)
	in.Buffer(nil, 16<<20)
	return run(channel{in, w}, 1, remote, local)
}

func transfer(peerCmd []string, nativeBin, peerBin, local, remote, outDir, srcDir string) error {
	peerData, err := os.ReadFile(peerBin)
	if err != nil {
		return err
	}
	ok, err := policy.ValidFrameSize(uint64(len(peerData)))
	if err != nil || !ok {
		return errors.New("peer binary size outside policy bounds")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 360*time.Second)
	defer cancel()

	peer := exec.CommandContext(ctx, peerCmd[0], peerCmd[1:]...)
	peer.Stderr = os.Stderr
	peerIn, err := peer.StdinPipe()
	if err != nil {
		return err
	}
	peerOut, err := peer.StdoutPipe()
	if err != nil {
		return err
	}
	if err := peer.Start(); err != nil {
		return err
	}

	setupTimer := time.AfterFunc(45*time.Second, func() {
		if peer.Process != nil {
			_ = peer.Process.Kill()
		}
	})
	defer func() {
		setupTimer.Stop()
		_ = peerIn.Close()
		_ = peerOut.Close()
		if peer.ProcessState == nil && peer.Process != nil {
			_ = peer.Process.Kill()
			_ = peer.Wait()
		}
	}()

	if _, err := peerIn.Write(peerData); err != nil {
		return fmt.Errorf("send peer binary: %w", err)
	}
	line, err := readLineUnbuffered(peerOut, 128)
	if err != nil || line != "PEER_READY\n" {
		return fmt.Errorf("remote binary setup failed: got %q (%v)", line, err)
	}

	for _, name := range inputs {
		data, err := os.ReadFile(filepath.Join(srcDir, filepath.FromSlash(name)))
		if err != nil {
			return err
		}
		header := fmt.Sprintf("%d %s\n", len(data), hash(data))
		if _, err := io.WriteString(peerIn, header); err != nil {
			return err
		}
		if _, err := peerIn.Write(data); err != nil {
			return err
		}
	}
	line, err = readLineUnbuffered(peerOut, 128)
	if err != nil || line != "READY\n" {
		return fmt.Errorf("remote source setup failed: got %q (%v)", line, err)
	}
	setupTimer.Stop()

	firstCtx, firstCancel := context.WithTimeout(ctx, 300*time.Second)
	defer firstCancel()
	first := exec.CommandContext(firstCtx, nativeBin, "first", local, remote)
	first.Dir = outDir
	first.Stdin = peerOut
	first.Stdout = peerIn
	first.Stderr = os.Stderr
	if err := first.Run(); err != nil {
		return fmt.Errorf("first peer failed: %w", err)
	}
	if err := peerIn.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
		return err
	}

	waitDone := make(chan error, 1)
	go func() { waitDone <- peer.Wait() }()
	select {
	case err := <-waitDone:
		if err != nil {
			return fmt.Errorf("remote verification failed: %w", err)
		}
	case <-time.After(30 * time.Second):
		_ = peer.Process.Kill()
		<-waitDone
		return errors.New("remote verification timed out")
	}
	return nil
}

func resolveFabricaSourceDir(moduleDir string, env []string) (string, error) {
	cmd := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "github.com/WillBeebe/fabrica")
	cmd.Dir = moduleDir
	cmd.Env = env
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("resolve fabrica source dir: %w", err)
	}
	return strings.TrimSpace(string(out)), nil
}

func buildPeerBinary(moduleDir, dst string, env []string) error {
	cmd := exec.Command("go", "build", "-mod=readonly", "-trimpath", "-o", dst, ".")
	cmd.Dir = moduleDir
	cmd.Env = env
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func sshPeerCommand(host, hostKeyAlias string, peerSize int, peerDigest, remote, local string) []string {
	cmd := []string{
		"ssh", "-T",
		"-o", "BatchMode=yes",
		"-o", "StrictHostKeyChecking=yes",
		"-o", "ConnectTimeout=10",
		"-o", "ServerAliveInterval=15",
		"-o", "ServerAliveCountMax=2",
		"-o", "ForwardAgent=no",
	}
	if hostKeyAlias != "" {
		cmd = append(cmd, "-o", "HostKeyAlias="+hostKeyAlias)
	}
	remoteCmd := strings.Join([]string{
		"sh", "-c", shellQuote(shBootstrap), "_",
		strconv.Itoa(peerSize), shellQuote(peerDigest),
		shellQuote(remote), shellQuote(local),
	}, " ")
	cmd = append(cmd, "--", host, remoteCmd)
	return cmd
}

func localPeerCommand(peerSize int, peerDigest, remote, local string) []string {
	return []string{"sh", "-c", shBootstrap, "_", strconv.Itoa(peerSize), peerDigest, remote, local}
}

func runExchangeCLI(mode string, cliArgs []string) error {
	fs := flag.NewFlagSet("exchange "+mode, flag.ContinueOnError)
	hostKeyAlias := fs.String("host-key-alias", "", "SSH HostKeyAlias override")
	localName := fs.String("local", "first", "local peer name")
	remoteName := fs.String("remote", "second", "remote peer name")
	moduleDir := fs.String("module-dir", ".", "path to examples/exchange module directory")
	if err := fs.Parse(cliArgs); err != nil {
		return err
	}

	var host, outArg string
	if mode == "run" {
		if fs.NArg() != 2 {
			return errors.New("usage: exchange run [--local NAME] [--remote NAME] [--host-key-alias ALIAS] HOST OUTPUT")
		}
		host = fs.Arg(0)
		outArg = fs.Arg(1)
		sshOK, err := policy.ValidSshTarget(sshHostRe.MatchString(host), *hostKeyAlias != "", sshAliasRe.MatchString(*hostKeyAlias))
		if err != nil || !sshOK {
			return errors.New("invalid SSH host or host key alias")
		}
	} else {
		if fs.NArg() != 1 {
			return errors.New("usage: exchange local [--local NAME] [--remote NAME] OUTPUT")
		}
		outArg = fs.Arg(0)
	}

	peersOK, err := policy.ValidPeers(*localName != *remoteName, peerNameRe.MatchString(*localName), peerNameRe.MatchString(*remoteName))
	if err != nil || !peersOK {
		return errors.New("use distinct lowercase peer names")
	}

	syscall.Umask(0o077)
	outDir, err := filepath.Abs(outArg)
	if err != nil {
		return err
	}
	if err := os.Mkdir(outDir, 0700); err != nil {
		return err
	}

	baseEnv := append(os.Environ(), "GOWORK=off", "GOTOOLCHAIN=local", "CGO_ENABLED=0")
	tmpDir, err := os.MkdirTemp("", "exchange-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmpDir)

	nativeBin := filepath.Join(tmpDir, "native")
	if err := buildPeerBinary(*moduleDir, nativeBin, baseEnv); err != nil {
		return err
	}

	peerBin := nativeBin
	if mode == "run" {
		peerBin = filepath.Join(tmpDir, "linux")
		linuxEnv := append(append([]string{}, baseEnv...), "GOOS=linux", "GOARCH=amd64", "GOAMD64=v1")
		if err := buildPeerBinary(*moduleDir, peerBin, linuxEnv); err != nil {
			return err
		}
	}

	srcDir, err := resolveFabricaSourceDir(*moduleDir, baseEnv)
	if err != nil {
		return err
	}
	srcLink := filepath.Join(outDir, "src")
	if err := os.Symlink(srcDir, srcLink); err != nil {
		return err
	}
	defer os.Remove(srcLink)

	peerData, err := os.ReadFile(peerBin)
	if err != nil {
		return err
	}
	peerDigest := hash(peerData)

	var peerCmd []string
	if mode == "run" {
		peerCmd = sshPeerCommand(host, *hostKeyAlias, len(peerData), peerDigest, *remoteName, *localName)
	} else {
		peerCmd = localPeerCommand(len(peerData), peerDigest, *remoteName, *localName)
	}
	if err := transfer(peerCmd, nativeBin, peerBin, *localName, *remoteName, outDir, srcDir); err != nil {
		return err
	}
	fmt.Println("Verified both directions. Retain the session pin digest separately.")
	return nil
}
