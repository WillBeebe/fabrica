"""Run two fixed build requests over an existing, pinned SSH connection."""

import argparse
import hashlib
import os
from pathlib import Path
import re
import shlex
import subprocess
import tempfile
import threading

HERE = Path(__file__).resolve().parent
INPUTS = ("arithmetic.go", "cmd/fabrica/main.go", "doc.go", "go.mod",
          "report.go", "scheduler.go", "trace.go", "types.go")

# No shell extraction, peer-selected file names, persistent service or keys.
# Wait for READY before connecting the protocol so stdin cannot read ahead.
BOOTSTRAP = """
import hashlib, os, pathlib, subprocess, sys, tempfile
with tempfile.TemporaryDirectory(prefix="exchange-") as tmp:
    root = pathlib.Path(tmp)
    for name in %r:
        n, digest = sys.stdin.buffer.readline(128).split()
        if not 0 < int(n) < 32*1024**2:
            raise ValueError("input size")
        data = sys.stdin.buffer.read(int(n))
        if hashlib.sha256(data).hexdigest().encode() != digest:
            raise ValueError("input digest")
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    (root / "peer").chmod(0o700)
    print("READY", flush=True)
    subprocess.run(["./peer", "second", *sys.argv[1:]], cwd=root, check=True, timeout=300)
""" % (("peer", *("src/" + name for name in INPUTS)),)


def pair(args, root, out, src):
    command = ["ssh", "-T", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
               "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=15",
               "-o", "ServerAliveCountMax=2", "-o", "ForwardAgent=no"]
    if args.host_key_alias:
        command += ["-o", "HostKeyAlias=" + args.host_key_alias]
    command += ["--", args.host,
                shlex.join(["python3", "-c", BOOTSTRAP, args.remote, args.local])]
    transfer(command, args, root, out, src)


def transfer(command, args, root, out, src):
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as peer:
        setup = threading.Timer(45, peer.kill)
        setup.start()
        try:
            for path in [root / "linux", *(src / name for name in INPUTS)]:
                data = path.read_bytes()
                peer.stdin.write(f"{len(data)} {hashlib.sha256(data).hexdigest()}\n".encode())
                peer.stdin.write(data)
            peer.stdin.flush()
            if peer.stdout.readline(128) != b"READY\n":
                raise RuntimeError("remote setup failed")
            setup.cancel()
            subprocess.run([root / "native", "first", args.local, args.remote],
                           cwd=out, stdin=peer.stdout, stdout=peer.stdin,
                           timeout=300, check=True)
            peer.stdin.close()
            if peer.wait(timeout=30):
                raise RuntimeError("remote verification failed")
        finally:
            setup.cancel()
            if peer.poll() is None:
                peer.stdin.close()
                peer.stdout.close()
                try:
                    peer.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    peer.kill()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host", help="known SSH host with linux/amd64, Python 3 and Go")
    parser.add_argument("output", type=Path, help="new private evidence directory")
    parser.add_argument("--host-key-alias")
    parser.add_argument("--local", default="first")
    parser.add_argument("--remote", default="second")
    args = parser.parse_args()
    if args.local == args.remote or not all(re.fullmatch("[a-z][a-z0-9_-]{0,31}", x)
                                           for x in (args.local, args.remote)):
        parser.error("use distinct lowercase peer names")
    if not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.@-]*", args.host):
        parser.error("use an SSH alias or user@hostname")
    if args.host_key_alias and not re.fullmatch(r"[a-zA-Z0-9_.-]+", args.host_key_alias):
        parser.error("invalid host key alias")
    os.umask(0o077)
    os.environ.update(GOWORK="off", GOTOOLCHAIN="local", CGO_ENABLED="0")
    out = args.output.resolve()
    out.mkdir(mode=0o700)
    with tempfile.TemporaryDirectory(prefix="exchange-") as tmp:
        root = Path(tmp)
        for name, env in [("native", {}), ("linux", {"GOOS": "linux", "GOARCH": "amd64", "GOAMD64": "v1"})]:
            subprocess.run(["go", "build", "-mod=readonly", "-trimpath", "-o", root / name, "."],
                           cwd=HERE, env=dict(os.environ, **env), check=True)
        src = Path(subprocess.check_output(["go", "list", "-m", "-f", "{{.Dir}}",
                    "github.com/WillBeebe/fabrica"], cwd=HERE, text=True).strip())
        (out / "src").symlink_to(src, target_is_directory=True)
        try:
            pair(args, root, out, src)
        finally:
            (out / "src").unlink()
    print("Verified both directions. Retain the session pin digest separately.")


if __name__ == "__main__":
    main()
